package com.chronomq.storage;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.junit.jupiter.api.Test;

class RecordCodecTest {

    @Test
    void roundTripsKeyAndValueWithCrc() {
        byte[] key = "order-42".getBytes(StandardCharsets.UTF_8);
        byte[] val = "{\"status\":\"CREATED\"}".getBytes(StandardCharsets.UTF_8);
        LogRecord original = new LogRecord(100L, 1_734_200_000_000L, key, val);

        byte[] encoded = RecordCodec.encode(original);
        LogRecord decoded = RecordCodec.decode(ByteBuffer.wrap(encoded));

        assertNotNull(decoded);
        assertEquals(original.offset(), decoded.offset());
        assertEquals(original.timestampMs(), decoded.timestampMs());
        assertArrayEquals(key, decoded.key());
        assertArrayEquals(val, decoded.value());
    }

    @Test
    void roundTripsNullKey() {
        byte[] val = "payload".getBytes(StandardCharsets.UTF_8);
        LogRecord original = new LogRecord(0L, 123L, null, val);

        byte[] encoded = RecordCodec.encode(original);
        LogRecord decoded = RecordCodec.decode(ByteBuffer.wrap(encoded));

        assertNotNull(decoded);
        assertNull(decoded.key());
        assertArrayEquals(val, decoded.value());
    }

    @Test
    void returnsNullForTruncatedBufferWithoutAdvancingPosition() {
        byte[] encoded = RecordCodec.encode(new LogRecord(5L, 999L, "k".getBytes(), "v".getBytes()));
        ByteBuffer partial = ByteBuffer.wrap(encoded, 0, encoded.length - 2);

        LogRecord decoded = RecordCodec.decode(partial);

        assertNull(decoded);
        assertEquals(0, partial.position());
    }

    @Test
    void throwsOnCorruptedPayloadCrc() {
        byte[] encoded = RecordCodec.encode(new LogRecord(7L, 500L, "key".getBytes(), "value".getBytes()));
        encoded[encoded.length - 5] ^= 0x01; // flip bit inside value

        assertThrows(
                RecordCodec.CorruptRecordException.class,
                () -> RecordCodec.decode(ByteBuffer.wrap(encoded))
        );
    }
}