package com.chronomq.storage;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LogSegmentTest {

    @TempDir
    Path tempDir;

    @Test
    void createsNestedDirectoryAppendsAfterRestartWithoutOverwriting() throws Exception {
        Path nestedDir = tempDir.resolve("orders/partition-0");

        try (LogSegment seg = new LogSegment(nestedDir, 0L, 1024 * 1024, 128)) {
            assertEquals(0L, seg.append(100L, "k0".getBytes(StandardCharsets.UTF_8), "v0".getBytes(StandardCharsets.UTF_8)));
            assertEquals(1L, seg.append(101L, "k1".getBytes(StandardCharsets.UTF_8), "v1".getBytes(StandardCharsets.UTF_8)));
        }

        // Re-open cleanly: new append must go to offset 2, NOT overwrite offset 0
        try (LogSegment reopened = new LogSegment(nestedDir, 0L, 1024 * 1024, 128)) {
            assertEquals(2L, reopened.nextOffset());
            assertEquals(2L, reopened.append(102L, "k2".getBytes(StandardCharsets.UTF_8), "v2".getBytes(StandardCharsets.UTF_8)));

            assertEquals("v0", new String(reopened.readAtOffset(0L).value(), StandardCharsets.UTF_8));
            assertEquals("v1", new String(reopened.readAtOffset(1L).value(), StandardCharsets.UTF_8));
            assertEquals("v2", new String(reopened.readAtOffset(2L).value(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void recoversAcrossMultiChunkLogWithoutTruncatingValidData() throws Exception {
        // Create > 150 KB of records (exceeds 64 KB recovery chunk size)
        byte[] largeValue = new byte[512];
        for (int i = 0; i < largeValue.length; i++) {
            largeValue[i] = (byte) ('a' + (i % 26));
        }

        int count = 350;
        try (LogSegment seg = new LogSegment(tempDir, 0L, 2 * 1024 * 1024, 4096)) {
            for (int i = 0; i < count; i++) {
                assertEquals(i, seg.append(2000L + i, ("k-" + i).getBytes(StandardCharsets.UTF_8), largeValue));
            }
            assertTrue(seg.sizeBytes() > 150_000);
        }

        // Append trailing garbage to simulate torn write at end of file
        Path logFile = tempDir.resolve("00000000000000000000.log");
        Files.write(logFile, new byte[]{0x09, 0x08, 0x07}, StandardOpenOption.APPEND);

        try (LogSegment recovered = new LogSegment(tempDir, 0L, 2 * 1024 * 1024, 4096)) {
            assertEquals(count, recovered.nextOffset());
            LogRecord first = recovered.readAtOffset(0L);
            LogRecord late = recovered.readAtOffset(320L);
            LogRecord last = recovered.readAtOffset(count - 1L);

            assertNotNull(first);
            assertNotNull(late);
            assertNotNull(last);
            assertEquals("k-320", new String(late.key(), StandardCharsets.UTF_8));
            assertArrayEquals(largeValue, last.value());
        }
    }

    @Test
    void rejectsMaxBytesExceedingIntMaxValue() {
        long tooLarge = (long) Integer.MAX_VALUE + 1L;
        assertThrows(IllegalArgumentException.class, () -> new LogSegment(tempDir, 0L, tooLarge));
    }
}