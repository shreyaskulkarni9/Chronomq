# ADR 0001: Binary Record Format, Sparse Index, and LogSegment Recovery

* **Date:** 2026-12-15
* **Status:** Accepted
* **Context:** Block 1 — Storage Engine (`RecordCodec`, `LogSegment`)

## Context

ChronoMQ needs an append-only storage engine capable of sequential disk writes, fast offset-based reads, and deterministic recovery after abrupt process termination without corrupting historical records.

## Decisions

1. **Length-Prefixed Binary Record Format with CRC32 (`RecordCodec`):**
   * Records are serialized in big-endian binary format: `[8B offset][8B timestampMs][4B keyLen][key][4B valueLen][value][4B crc32]`.
   * Storing the exact wire/disk record layout avoids text-parsing overhead and prepares the storage format for zero-copy `FileChannel.transferTo()` reads later.
   * Per-record `CRC32` detects bit flips and torn or partial tail writes. Length bounds (`MAX_RECORD_BYTES = 16 MB`) prevent corrupt headers from triggering excessive memory allocations.

2. **Log-Authoritative Append & Derived Sparse Index (`LogSegment`):**
   * Each segment consists of `<20-digit baseOffset>.log` and `<20-digit baseOffset>.index`.
   * On `append()`, record bytes are written to `.log` first before recording a sparse index entry (`[4B relativeOffset][4B physicalPosition]`) every `4096` bytes.
   * Segment size and relative offsets are explicitly bounded by `Integer.MAX_VALUE` in `v1` so 32-bit index entries remain safe without overflow.

3. **Chunked Startup Recovery & Tail Truncation:**
   * On segment open, `recover()` scans `.log` in bounded `64 KB` chunks (preserving partial record bytes across chunk boundaries), verifies sequential offsets and `CRC32` checksums, truncates `.log` at the last valid record boundary, rebuilds `.index` from scratch, and sets `logChannel.position(validPos)` so subsequent appends do not overwrite existing data.

## Consequences

* **Positive:** Fast sequential writes, `O(log N)` sparse index lookup followed by bounded sequential scan, and deterministic recovery from torn tail writes.
* **Trade-off:** Single segment size is capped at `2 GiB` (`Integer.MAX_VALUE`) in `v1`; multi-gigabyte partitions are handled via segment rollover in `SegmentedLog`.