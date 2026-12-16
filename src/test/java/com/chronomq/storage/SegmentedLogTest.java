package com.chronomq.storage;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}