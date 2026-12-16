# ADR 0002: SegmentedLog Rollover and Multi-Segment Recovery

* **Date:** 2026-12-16
* **Status:** Accepted
* **Context:** Block 1 — Storage Engine (`SegmentedLog`)

## Context

Individual `LogSegment` instances bound file size and sparse index offsets within a single segment. ChronoMQ needs `SegmentedLog` to coordinate multiple segments across a partition's lifetime, roll over cleanly when a segment reaches capacity, and reconstruct segment ordering after a restart.

## Decisions

1. **Offset-Ordered Segment Map (`ConcurrentSkipListMap<Long, LogSegment>`):**
   * Segments are keyed by their 20-digit `baseOffset`.
   * `floorEntry(targetOffset)` routes reads to the segment whose `baseOffset` is the largest value `<= targetOffset`.

2. **Pre-Append Segment Rollover:**
   * Before appending a record of `encodedSize` bytes, if `!activeSegment.canAppend(encodedSize)`, a new `LogSegment` is created at `baseOffset = activeSegment.nextOffset()` and registered as the active segment.
   * Records are never split across segment boundaries.

3. **Ordered Multi-Segment Startup Recovery:**
   * On startup, `SegmentedLog` scans existing `*.log` files, extracts `baseOffset` prefixes, sorts them ascending, and opens each `LogSegment` so each segment truncates any corrupt tail and rebuilds its sparse index independently.

## Consequences

* **Positive:** Bounds individual file sizes, keeps index lookups fast as logs grow, and makes segment-level retention/cleanup straightforward in later phases.
* **Trade-off:** Cross-segment offset gaps or out-of-order segment files are rejected or require clean segment naming (`%020d.log`).