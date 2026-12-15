package com.chronomq.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public final class LogSegment implements AutoCloseable {
    public static final int INDEX_ENTRY_BYTES = Integer.BYTES + Integer.BYTES; // relativeOffset + physicalPos
    public static final int DEFAULT_INDEX_INTERVAL_BYTES = 4096;
    private static final int RECOVERY_CHUNK_BYTES = 64 * 1024;
    private static final int MAX_ZERO_PROGRESS_ATTEMPTS = 100;

    private final long baseOffset;
    private final long maxBytes;
    private final int indexIntervalBytes;
    private final Path logPath;
    private final Path indexPath;
    private final FileChannel logChannel;
    private final FileChannel indexChannel;

    private final List<IndexEntry> indexEntries = new ArrayList<>();
    private long nextOffset;
    private long sizeBytes;
    private long lastIndexedBytes;

    public LogSegment(Path dir, long baseOffset, long maxBytes) throws IOException {
        this(dir, baseOffset, maxBytes, DEFAULT_INDEX_INTERVAL_BYTES);
    }

    public LogSegment(Path dir, long baseOffset, long maxBytes, int indexIntervalBytes) throws IOException {
        Objects.requireNonNull(dir, "dir must not be null");
        if (baseOffset < 0) {
            throw new IllegalArgumentException("baseOffset must be >= 0");
        }
        if (maxBytes <= 0 || maxBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("maxBytes must be in (0, " + Integer.MAX_VALUE + "]");
        }
        if (indexIntervalBytes <= 0) {
            throw new IllegalArgumentException("indexIntervalBytes must be > 0");
        }

        this.baseOffset = baseOffset;
        this.maxBytes = maxBytes;
        this.indexIntervalBytes = indexIntervalBytes;
        this.nextOffset = baseOffset;

        Files.createDirectories(dir);

        String prefix = String.format("%020d", baseOffset);
        this.logPath = dir.resolve(prefix + ".log");
        this.indexPath = dir.resolve(prefix + ".index");

        this.logChannel = FileChannel.open(
                logPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        this.indexChannel = FileChannel.open(
                indexPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );

        recover();
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long nextOffset() {
        return nextOffset;
    }

    public long sizeBytes() {
        return sizeBytes;
    }

    public Path logPath() {
        return logPath;
    }

    public Path indexPath() {
        return indexPath;
    }

    public synchronized boolean canAppend(int recordBytes) {
        if (recordBytes <= 0 || recordBytes > Integer.MAX_VALUE) {
            return false;
        }
        if (sizeBytes == 0) {
            return recordBytes <= maxBytes;
        }
        long projectedSize = sizeBytes + recordBytes;
        return projectedSize <= maxBytes && projectedSize <= Integer.MAX_VALUE;
    }

    public synchronized long append(long timestampMs, byte[] key, byte[] value) throws IOException {
        int encodedLen = RecordCodec.encodedSize(key, value);
        if (!canAppend(encodedLen)) {
            throw new IllegalStateException("Segment full or record too large: " + encodedLen + " bytes");
        }

        long relOffsetLong = nextOffset - baseOffset;
        if (relOffsetLong < 0 || relOffsetLong > Integer.MAX_VALUE || sizeBytes > Integer.MAX_VALUE) {
            throw new IllegalStateException("Segment index 32-bit bound exceeded");
        }

        long offset = nextOffset;
        long physicalPos = sizeBytes;
        LogRecord record = new LogRecord(offset, timestampMs, key, value);
        byte[] encoded = RecordCodec.encode(record);

        // 1. Log is authoritative: write record bytes first
        logChannel.position(physicalPos);
        writeFully(logChannel, ByteBuffer.wrap(encoded));

        long newSize = physicalPos + encoded.length;
        long newNextOffset = offset + 1;

        // 2. Update sparse index only after log write succeeds
        boolean shouldIndex = indexEntries.isEmpty() || (physicalPos - lastIndexedBytes >= indexIntervalBytes);
        if (shouldIndex) {
            int relOffset = (int) relOffsetLong;
            int physPosInt = (int) physicalPos;
            writeIndexEntry(relOffset, physPosInt);
            indexEntries.add(new IndexEntry(relOffset, physPosInt));
            lastIndexedBytes = physicalPos;
        }

        this.sizeBytes = newSize;
        this.nextOffset = newNextOffset;
        logChannel.position(this.sizeBytes);
        return offset;
    }

    public synchronized LogRecord readAtOffset(long targetOffset) throws IOException {
        if (targetOffset < baseOffset || targetOffset >= nextOffset) {
            return null;
        }

        long relTargetLong = targetOffset - baseOffset;
        if (relTargetLong < 0 || relTargetLong > Integer.MAX_VALUE) {
            return null;
        }

        int startPos = floorIndexPosition((int) relTargetLong);
        long fileSize = logChannel.size();
        if (startPos < 0 || startPos >= fileSize) {
            return null;
        }

        long pos = startPos;
        ByteBuffer carry = ByteBuffer.allocate(0);
        ByteBuffer chunk = ByteBuffer.allocate(RECOVERY_CHUNK_BYTES);

        while (pos < fileSize || carry.hasRemaining()) {
            chunk.clear();
            int bytesToRead = (int) Math.min(chunk.capacity(), Math.max(0L, fileSize - pos));
            int readNow = 0;
            if (bytesToRead > 0) {
                chunk.limit(bytesToRead);
                readNow = readAtPosition(logChannel, chunk, pos);
                chunk.flip();
                pos += Math.max(0, readNow);
            }

            ByteBuffer combined = mergeBuffers(carry, chunk);
            while (combined.hasRemaining()) {
                int recordStart = combined.position();
                LogRecord record;
                try {
                    record = RecordCodec.decode(combined);
                } catch (RecordCodec.CorruptRecordException ex) {
                    return null;
                }

                if (record == null) {
                    // Partial record at end of current combined buffer
                    if (readNow <= 0 && pos >= fileSize) {
                        return null;
                    }
                    break;
                }

                if (record.offset() == targetOffset) {
                    return record;
                }
                if (record.offset() > targetOffset || combined.position() == recordStart) {
                    return null;
                }
            }

            carry = remainingSlice(combined);
            if (readNow <= 0 && pos >= fileSize) {
                break;
            }
        }
        return null;
    }

    /**
     * Scans .log in chunks from byte 0, verifies CRC32 and sequential offsets,
     * truncates any corrupt/incomplete tail at the end of the file, rebuilds .index,
     * and positions logChannel at validPos for subsequent appends.
     */
    private void recover() throws IOException {
        indexEntries.clear();
        indexChannel.truncate(0);
        lastIndexedBytes = 0;

        long fileSize = logChannel.size();
        long scanPos = 0;
        long validPos = 0;
        long currentOffset = baseOffset;
        boolean hitCorruption = false;

        ByteBuffer carry = ByteBuffer.allocate(0);
        ByteBuffer chunk = ByteBuffer.allocate(RECOVERY_CHUNK_BYTES);

        while (scanPos < fileSize) {
            chunk.clear();
            int toRead = (int) Math.min(chunk.capacity(), fileSize - scanPos);
            chunk.limit(toRead);
            int bytesRead = readAtPosition(logChannel, chunk, scanPos);
            chunk.flip();
            scanPos += bytesRead;

            ByteBuffer combined = mergeBuffers(carry, chunk);
            while (combined.hasRemaining()) {
                int recordStart = combined.position();
                LogRecord record;
                try {
                    record = RecordCodec.decode(combined);
                } catch (RecordCodec.CorruptRecordException ex) {
                    hitCorruption = true;
                    break;
                }

                if (record == null) {
                    // Incomplete record; if we reached EOF, truncate trailing partial bytes
                    if (scanPos >= fileSize) {
                        hitCorruption = true;
                    }
                    break;
                }

                if (record.offset() != currentOffset) {
                    hitCorruption = true;
                    break;
                }

                int recordBytes = combined.position() - recordStart;
                long relOffsetLong = record.offset() - baseOffset;
                if (relOffsetLong < 0 || relOffsetLong > Integer.MAX_VALUE || validPos > Integer.MAX_VALUE) {
                    hitCorruption = true;
                    break;
                }

                if (indexEntries.isEmpty() || (validPos - lastIndexedBytes >= indexIntervalBytes)) {
                    int relOffset = (int) relOffsetLong;
                    int physPosInt = (int) validPos;
                    writeIndexEntry(relOffset, physPosInt);
                    indexEntries.add(new IndexEntry(relOffset, physPosInt));
                    lastIndexedBytes = validPos;
                }

                validPos += recordBytes;
                currentOffset++;
            }

            if (hitCorruption) {
                break;
            }
            carry = remainingSlice(combined);
        }

        if (validPos < fileSize) {
            logChannel.truncate(validPos);
        }

        this.sizeBytes = validPos;
        this.nextOffset = currentOffset;
        logChannel.position(validPos);
    }

    private int floorIndexPosition(int targetRelOffset) {
        int lo = 0;
        int hi = indexEntries.size() - 1;
        int bestPos = 0;

        while (lo <= hi) {
            int mid = lo + ((hi - lo) >>> 1);
            IndexEntry entry = indexEntries.get(mid);
            if (entry.relativeOffset() <= targetRelOffset) {
                bestPos = entry.physicalPosition();
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return bestPos;
    }

    private void writeIndexEntry(int relativeOffset, int physicalPosition) throws IOException {
        ByteBuffer entryBuf = ByteBuffer.allocate(INDEX_ENTRY_BYTES);
        entryBuf.putInt(relativeOffset);
        entryBuf.putInt(physicalPosition);
        entryBuf.flip();
        writeFully(indexChannel, entryBuf);
    }

    private static ByteBuffer mergeBuffers(ByteBuffer carry, ByteBuffer incoming) {
        int total = carry.remaining() + incoming.remaining();
        ByteBuffer out = ByteBuffer.allocate(total);
        out.put(carry);
        out.put(incoming);
        out.flip();
        return out;
    }

    private static ByteBuffer remainingSlice(ByteBuffer buf) {
        if (!buf.hasRemaining()) {
            return ByteBuffer.allocate(0);
        }
        ByteBuffer copy = ByteBuffer.allocate(buf.remaining());
        copy.put(buf);
        copy.flip();
        return copy;
    }

    private static void writeFully(FileChannel channel, ByteBuffer src) throws IOException {
        int zeroAttempts = 0;
        while (src.hasRemaining()) {
            int written = channel.write(src);
            if (written == 0) {
                zeroAttempts++;
                if (zeroAttempts >= MAX_ZERO_PROGRESS_ATTEMPTS) {
                    throw new IOException("FileChannel write made zero progress after " + zeroAttempts + " attempts");
                }
                Thread.onSpinWait();
            } else {
                zeroAttempts = 0;
            }
        }
    }

    private static int readAtPosition(FileChannel channel, ByteBuffer dst, long position) throws IOException {
        int zeroAttempts = 0;
        int totalRead = 0;
        long pos = position;

        while (dst.hasRemaining()) {
            int n = channel.read(dst, pos);
            if (n < 0) {
                break;
            }
            if (n == 0) {
                zeroAttempts++;
                if (zeroAttempts >= MAX_ZERO_PROGRESS_ATTEMPTS) {
                    throw new IOException("FileChannel read made zero progress after " + zeroAttempts + " attempts");
                }
                Thread.onSpinWait();
            } else {
                zeroAttempts = 0;
                totalRead += n;
                pos += n;
            }
        }
        return totalRead;
    }

    public synchronized void flush(boolean flushMetadata) throws IOException {
        logChannel.force(flushMetadata);
        indexChannel.force(flushMetadata);
    }

    @Override
    public synchronized void close() throws IOException {
        IOException firstError = null;
        try {
            logChannel.close();
        } catch (IOException e) {
            firstError = e;
        }
        try {
            indexChannel.close();
        } catch (IOException e) {
            if (firstError == null) {
                firstError = e;
            } else {
                firstError.addSuppressed(e);
            }
        }
        if (firstError != null) {
            throw firstError;
        }
    }

    private record IndexEntry(int relativeOffset, int physicalPosition) {
    }
}