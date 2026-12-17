package com.chronomq.storage;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class SegmentedLog implements AutoCloseable {
    private static final Pattern SEGMENT_LOG_PATTERN = Pattern.compile("^(\\d{20})\\.log$");

    private final Path dir;
    private final long maxSegmentBytes;
    private final int indexIntervalBytes;
    private final ConcurrentSkipListMap<Long, LogSegment> segments = new ConcurrentSkipListMap<>();

    private volatile LogSegment activeSegment;

    public SegmentedLog(Path dir, long maxSegmentBytes) throws IOException {
        this(dir, maxSegmentBytes, LogSegment.DEFAULT_INDEX_INTERVAL_BYTES);
    }

    public SegmentedLog(Path dir, long maxSegmentBytes, int indexIntervalBytes) throws IOException {
        Objects.requireNonNull(dir, "dir must not be null");
        if (maxSegmentBytes <= 0 || maxSegmentBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("maxSegmentBytes must be in (0, " + Integer.MAX_VALUE + "]");
        }
        if (indexIntervalBytes <= 0) {
            throw new IllegalArgumentException("indexIntervalBytes must be > 0");
        }

        this.dir = dir;
        this.maxSegmentBytes = maxSegmentBytes;
        this.indexIntervalBytes = indexIntervalBytes;

        Files.createDirectories(dir);
        recoverSegments();
    }

    public synchronized long append(long timestampMs, byte[] key, byte[] value) throws IOException {
        int encodedLen = RecordCodec.encodedSize(key, value);
        if (encodedLen > maxSegmentBytes) {
            throw new IllegalArgumentException(
                    "Record size (" + encodedLen + " bytes) exceeds maxSegmentBytes (" + maxSegmentBytes + ")"
            );
        }

        LogSegment current = activeSegment;
        if (!current.canAppend(encodedLen)) {
            long nextBaseOffset = current.nextOffset();
            LogSegment rolled = new LogSegment(dir, nextBaseOffset, maxSegmentBytes, indexIntervalBytes);
            segments.put(nextBaseOffset, rolled);
            activeSegment = rolled;
            current = rolled;
        }

        return current.append(timestampMs, key, value);
    }

    public LogRecord read(long targetOffset) throws IOException {
        if (targetOffset < 0) {
            return null;
        }
        Map.Entry<Long, LogSegment> entry = segments.floorEntry(targetOffset);
        if (entry == null) {
            return null;
        }
        return entry.getValue().readAtOffset(targetOffset);
    }

    public long nextOffset() {
        LogSegment current = activeSegment;
        return current == null ? 0L : current.nextOffset();
    }

    public int segmentCount() {
        return segments.size();
    }

    public synchronized void flush(boolean flushMetadata) throws IOException {
        for (LogSegment segment : segments.values()) {
            segment.flush(flushMetadata);
        }
    }

    private void recoverSegments() throws IOException {
        List<Long> baseOffsets = discoverSegmentBaseOffsets(dir);
        if (baseOffsets.isEmpty()) {
            LogSegment initial = new LogSegment(dir, 0L, maxSegmentBytes, indexIntervalBytes);
            segments.put(0L, initial);
            activeSegment = initial;
            return;
        }

        baseOffsets.sort(Comparator.naturalOrder());
        LogSegment previous = null;
        for (Long baseOffset : baseOffsets) {
            if (previous != null && baseOffset < previous.nextOffset()) {
                throw new IllegalStateException(
                        "Overlapping segment baseOffset " + baseOffset + " with previous nextOffset " + previous.nextOffset()
                );
            }
            LogSegment segment = new LogSegment(dir, baseOffset, maxSegmentBytes, indexIntervalBytes);
            segments.put(baseOffset, segment);
            previous = segment;
        }
        activeSegment = previous;
    }

    private static List<Long> discoverSegmentBaseOffsets(Path directory) throws IOException {
        List<Long> offsets = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, "*.log")) {
            for (Path entry : stream) {
                String fileName = entry.getFileName().toString();
                Matcher matcher = SEGMENT_LOG_PATTERN.matcher(fileName);
                if (matcher.matches()) {
                    offsets.add(Long.parseLong(matcher.group(1)));
                }
            }
        }
        return offsets;
    }

    @Override
    public synchronized void close() throws IOException {
        IOException firstError = null;
        for (LogSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                if (firstError == null) {
                    firstError = e;
                } else {
                    firstError.addSuppressed(e);
                }
            }
        }
        segments.clear();
        activeSegment = null;
        if (firstError != null) {
            throw firstError;
        }
    }
    public long earliestOffset() {
        Map.Entry<Long, LogSegment> first = segments.firstEntry();
        return first == null ? 0L : first.getValue().baseOffset();
    }

    public long logEndOffset() {
        return nextOffset();
    }

    public boolean isEmpty() {
        return logEndOffset() <= earliestOffset();
    }
    
    public List<LogRecord> readRange(long startOffset, int maxBytes) throws IOException {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be > 0");
        }
        long endOffset = logEndOffset();
        if (startOffset < 0 || startOffset >= endOffset) {
            return List.of();
        }

        List<LogRecord> result = new ArrayList<>();
        int totalBytes = 0;

        Map.Entry<Long, LogSegment> entry = segments.floorEntry(startOffset);
        if (entry == null) {
            entry = segments.firstEntry();
        }

        long cursor = startOffset;
        while (entry != null && cursor < endOffset) {
            LogSegment seg = entry.getValue();
            if (cursor < seg.baseOffset()) {
                cursor = seg.baseOffset();
            }

            while (cursor < seg.nextOffset() && cursor < endOffset) {
                LogRecord record = seg.readAtOffset(cursor);
                if (record == null) {
                    break;
                }
                int recSize = RecordCodec.encodedSize(record.key(), record.value());
                if (!result.isEmpty() && totalBytes + recSize > maxBytes) {
                    return result;
                }
                result.add(record);
                totalBytes += recSize;
                cursor++;
            }

            entry = segments.higherEntry(entry.getKey());
        }

        return result;
    }
}