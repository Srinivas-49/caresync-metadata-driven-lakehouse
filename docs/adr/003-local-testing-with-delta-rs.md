# ADR-003: Local and CI testing with delta-rs behind a storage interface

**Status:** accepted

**Context.** Spark needs the Delta Lake JARs from Maven to write Delta tables, and a Databricks
workspace costs money and is slow as a feedback loop. Mocking MERGE would test the mock.

**Decision.** All load logic produces Spark DataFrames plus a declarative `MergeSpec`
(SQL predicate, update/insert expressions). A `TableStore` interface executes it:
`DeltaSparkStore` (Delta Lake on Databricks / Unity Catalog) and `DeltaRsStore` (delta-rs, which
writes real Delta tables on local disk). Expressions use unquoted identifiers so that they parse
in both Spark SQL and DataFusion SQL.

**Consequences.** The full medallion flow, including real Delta MERGE semantics, SCD2 and
`replaceWhere` idempotency, is tested on every PR in about 2 minutes with no cloud resources.
`DeltaSparkStore` itself is thin and is exercised by `bundle deploy` + a dev run.
That is the remaining gap between local and cloud, and it is stated rather than hidden.
