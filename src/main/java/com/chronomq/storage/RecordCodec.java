package com.chronomq.storage;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

public final class RecordCodec {
    public static final int HEADER_BYTES = Long.BYTES + Long.BYTES + Integer.BYTES; // offset + timestamp + keyLen
    public static final int CRC_BYTES = Integer.BYTES;
    public static final int MAX_RECORD_BYTES = 16 * 1024 * 1024; // 16 MB guard against corrupt lengths

    private RecordCodec() {
    }

    public static int encodedSize(byte[] key, byte[] value) {
        int keyLen = key == null ? 0 : key.length;
        return HEADER_BYTES + keyLen + Integer.BYTES + value.length + CRC_BYTES;
    }

    public static byte[] encode(LogRecord record) {
        int keyLen = record.key() == null ? -1 : record.key().length;
        int actualKeyBytes = Math.max(0, keyLen);
        int valLen = record.value().length;
        int totalSize = HEADER_BYTES + actualKeyBytes + Integer.BYTES + valLen + CRC_BYTES;

        ByteBuffer buf = ByteBuffer.allocate(totalSize);
        buf.putLong(record.offset());
        buf.putLong(record.timestampMs());
        buf.putInt(keyLen);
        if (keyLen > 0) {
            buf.put(record.key());
        }
        buf.putInt(valLen);
        buf.put(record.value());

        CRC32 crc = new CRC32();
        crc.update(buf.array(), 0, totalSize - CRC_BYTES);
        buf.putInt((int) crc.getValue());
        return buf.array();
    }

    public static LogRecord decode(ByteBuffer buf) {
        int startPos = buf.position();
        int remaining = buf.remaining();
        if (remaining < HEADER_BYTES + Integer.BYTES + CRC_BYTES) {
            return null;
        }
        if (remaining > MAX_RECORD_BYTES) {
            throw new CorruptRecordException("Frame exceeds max allowed record size: " + remaining);
        }

        long offset = buf.getLong();
        long timestampMs = buf.getLong();
        int keyLen = buf.getInt();

        if (keyLen < -1 || keyLen > MAX_RECORD_BYTES) {
            buf.position(startPos);
            throw new CorruptRecordException("Invalid key length: " + keyLen);
        }
        int actualKeyBytes = Math.max(0, keyLen);

        if (buf.remaining() < actualKeyBytes + Integer.BYTES + CRC_BYTES) {
            buf.position(startPos);
            return null;
        }

        byte[] key = null;
        if (keyLen >= 0) {
            key = new byte[keyLen];
            buf.get(key);
        }

        int valLen = buf.getInt();
        if (valLen < 0 || valLen > MAX_RECORD_BYTES) {
            buf.position(startPos);
            throw new CorruptRecordException("Invalid value length: " + valLen);
        }

        if (buf.remaining() < valLen + CRC_BYTES) {
            buf.position(startPos);
            return null;
        }

        byte[] value = new byte[valLen];
        buf.get(value);

        int expectedCrc = buf.getInt();
        int endPos = buf.position();
        int payloadLen = (endPos - startPos) - CRC_BYTES;

        CRC32 crc = new CRC32();
        crc.update(buf.array(), buf.arrayOffset() + startPos, payloadLen);
        int actualCrc = (int) crc.getValue();

        if (actualCrc != expectedCrc) {
            buf.position(startPos);
            throw new CorruptRecordException(
                    "CRC32 mismatch at offset " + offset + ": expected " + expectedCrc + ", got " + actualCrc
            );
        }

        return new LogRecord(offset, timestampMs, key, value);
    }

    public static final class CorruptRecordException extends RuntimeException {
        public CorruptRecordException(String message) {
            super(message);
        }
    }
}