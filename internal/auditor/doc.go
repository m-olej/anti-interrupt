// Package auditor holds the correctness checks of the lab (PROJECT.md §6.7, §10.3, §10.4;
// IMPLEMENTATION.md US-050, US-051, US-061, US-063, US-064, US-065).
//
// It is pure domain logic: it has no HTTP or cobra imports, and every Cassandra read goes
// through a small interface, so every check is testable with in-memory fixtures.
//
// Contents:
//
//   - Scan: a token-range paginator over audio_telemetry with a seen-set that strips
//     page-boundary duplicates, row/time/memory budgets, cancellation and resumable
//     checkpoints (A6, US-050, US-065).
//   - BuildReport: compares generated, acked and stored frames per room/bucket and states
//     the exactness envelope (US-051).
//   - CheckWinners: the A2 oracle, exactly one winner (index 0) per contested turn.
//   - CheckNaiveState / CheckCorrectedState / CompareTornRows: the A4 oracle, torn rows in
//     the naive table and none in the JSON-cell table.
//   - CheckDrift: the A5 oracle, best-effort counters against the exact turn ledger.
//
// # Paging model and why duplicates appear
//
// The ring (-2^63, 2^63-1] is split into a fixed number of contiguous ranges. Each range is
// read with manual token paging:
//
//	SELECT ... WHERE token(pk) >= :from AND token(pk) <= :to LIMIT :page_size
//
// and the next page resumes at the token of the last row read, inclusive. A partition cut in
// half by the page limit is therefore read again from its start, which is the boundary
// duplication A6 talks about. Resuming exclusively (token > last) would instead silently lose
// the rest of that partition, which is worse. The seen-set strips the re-read rows.
//
// Because rows arrive in ascending token order, a row can only be re-read while its token is
// the current one. The seen-set therefore holds only the keys of the current partition and
// is cleared when the token advances: memory is bounded by the largest partition
// (users_per_room x freq x 60 rows for one minute bucket), not by the table.
//
// When a page is full and holds only the current token (a partition larger than the page
// size), resuming at that token would loop forever. The paginator then drains that one
// partition with the driver's paging state and continues at token+1.
//
// # Bounds (exactness envelope, PROJECT.md §10.4)
//
//   - Time: O(rows) reads, ceil(rows/page_size) + partitions-cut-by-a-page extra pages.
//   - Memory: O(largest partition) keys in the seen-set, plus one counter per
//     (room_id, minute_bucket) seen. Options.MaxSeenKeys caps the seen-set.
//   - Budgets: Options.MaxRows and Options.MaxDuration stop the scan cleanly; the result is
//     then labeled partial and carries a Checkpoint to resume from.
//   - Checkpoints commit counts per token, so a resumed scan re-reads only the partition it
//     stopped in and the total stays exact.
//   - Rows expire after 600 s; the report marks whether the scan finished inside the TTL of
//     the oldest frame. Beyond the envelope the report falls back to ingestion counters and
//     labels the result approximate.
package auditor
