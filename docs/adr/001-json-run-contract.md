# ADR-001: ADF passes a JSON run contract; Databricks never reads the control DB

**Status:** accepted

**Context.** In v1, notebooks received 4–5 loose widgets, and ADF built SQL strings for every
audit/watermark update. Each new behaviour meant another widget and more ADF expressions,
and notebooks couldn't be tested without ADF.

**Decision.** `ctrl.usp_start_table_run` returns one JSON document containing everything
about the table (load type, keys, watermark window, schema hints, DQ rules, landing folder).
The notebook parses it into a validated `TableConfig` and returns a JSON result, which
`ctrl.usp_end_table_run` parses with `OPENJSON`.

**Consequences.** New capabilities need no ADF change. Notebooks run identically from ADF, from
a Databricks job, or from pytest. The control DB stays private to ADF (no JDBC secrets on
clusters). The trade-off is that contract changes must be made in step on both sides; this is
covered by `test_config.py` and the integration test.
