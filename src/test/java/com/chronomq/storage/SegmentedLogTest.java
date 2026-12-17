package com.chronomq.storage;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SegmentedLogTest {

    @TempDir
    Path tempDir;

    @Test
    void rollsOverSegmentsReadsAcrossBoundariesAndRecoversOnRestart() throws Exception {
        byte[] payload = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8); // 32 bytes
        long smallSegmentMax = 260L; // forces multiple segment rollovers

        long totalWritten;
        try (SegmentedLog log = new SegmentedLog(tempDir, smallSegmentMax, 64)) {
            for (long i = 0; i < 30; i++) {
                long assigned = log.append(10_000L + i, ("k-" + i).getBytes(StandardCharsets.UTF_8), payload);
                assertEquals(i, assigned);
            }
            totalWritten = log.nextOffset();
            assertEquals(30L, totalWritten);
            assertTrue(log.segmentCount() > 1, "Expected multiple segments after rollover");

            LogRecord early = log.read(2L);
            LogRecord late = log.read(27L);
            assertNotNull(early);
            assertNotNull(late);
            assertEquals("k-2", new String(early.key(), StandardCharsets.UTF_8));
            assertEquals("k-27", new String(late.key(), StandardCharsets.UTF_8));
        }

        try (SegmentedLog reopened = new SegmentedLog(tempDir, smallSegmentMax, 64)) {
            assertEquals(totalWritten, reopened.nextOffset());
            assertTrue(reopened.segmentCount() > 1);
            assertEquals(totalWritten, reopened.append(20_000L, "k-after".getBytes(StandardCharsets.UTF_8), payload));
            assertEquals("k-after", new String(reopened.read(totalWritten).key(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void readsAcrossMultipleSegmentsBoundedByMaxBytes() throws Exception {
        byte[] payload = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8); // 32 bytes
        long smallSegmentMax = 240L;

        try (SegmentedLog log = new SegmentedLog(tempDir, smallSegmentMax, 64)) {
            assertTrue(log.isEmpty());
            assertEquals(0L, log.earliestOffset());

            for (long i = 0; i < 25; i++) {
                log.append(5_000L + i, ("k-" + i).getBytes(StandardCharsets.UTF_8), payload);
            }

            assertFalse(log.isEmpty());
            assertEquals(25L, log.logEndOffset());
            assertTrue(log.segmentCount() >= 3);

            List<LogRecord> batch = log.readRange(4L, 130);
            assertEquals(2, batch.size());
            assertEquals(4L, batch.get(0).offset());
            assertEquals(5L, batch.get(1).offset());

            List<LogRecord> tail = log.readRange(20L, 10_000);
            assertEquals(5, tail.size());
            assertEquals(24L, tail.get(4).offset());
        }
    }

    @Test
    void handlesEmptyLogAndOutOfRangeReadsCleanly() throws Exception {
        try (SegmentedLog log = new SegmentedLog(tempDir, 1024, 64)) {
            assertTrue(log.isEmpty());
            assertEquals(0L, log.earliestOffset());
            assertEquals(0L, log.logEndOffset());
            assertTrue(log.readRange(0L, 512).isEmpty());

            log.append(1_000L, "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
            assertFalse(log.isEmpty());
            assertEquals(1L, log.logEndOffset());
            assertTrue(log.readRange(1L, 512).isEmpty());
            assertTrue(log.readRange(-1L, 512).isEmpty());
        }
    }
}