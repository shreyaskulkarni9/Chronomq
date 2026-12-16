# ChronoMQ

A partitioned commit-log message broker built from scratch in Java 21 using NIO `FileChannel` segmented storage, sparse offset indexing, CRC32 crash recovery, and zero-copy network transfers.

> **Status:** Active Development (`Dec 2026 – Present`) — Currently completing Block 1 (Storage Engine).

---

## Architecture Overview

```text
Producer / Consumer (TCP Binary Frames)
                │
                ▼
         Broker / Partitions
                │
                ▼
          SegmentedLog
       ┌────────┴────────┐
       ▼                 ▼
00000000000000000000.log   00000000000000000000.index
(Append-Only Records +     (Sparse Offset -> Physical
 Per-Record CRC32)          Byte Position Index)