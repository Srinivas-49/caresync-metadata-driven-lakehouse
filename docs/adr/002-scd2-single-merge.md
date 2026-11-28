# ADR-002: SCD Type 2 with a single "staged updates" MERGE

**Status:** accepted

**Context.** Two-step SCD2 (update expired rows, then insert new versions) leaves a window
where a key has zero or two current rows, and a failure between the steps corrupts history.

**Decision.** Stage each changed row twice: once with the merge keys set (it matches the current
row, which is expired) and once with NULL merge keys (it never matches, so the new version is
inserted). New keys appear once and are inserted. One atomic Delta MERGE does all of it.
Changes are detected with `_row_hash`, which excludes `updated_at`, so a touched but unchanged
row creates no version.

**Consequences.** Atomic, idempotent (a replay is a no-op), with exactly one `is_current` row per
key (asserted in tests). Out-of-order late versions inside one batch collapse to the latest. True
bitemporal late-arrival handling is out of scope.
