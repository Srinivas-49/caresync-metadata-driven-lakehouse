# Data quality

Rules live in `metadata/dq_rules.yml` and are evaluated by `caresync.quality`.

## Rule types

| Type | Level | Params | Fails when |
|---|---|---|---|
| `NOT_NULL` | row | – | value is NULL |
| `ACCEPTED_VALUES` | row | `values` | value not NULL and not in list |
| `RANGE` | row | `min`, `max` | value outside inclusive bounds |
| `REGEX` | row | `pattern` | value not NULL and doesn't match |
| `EXPRESSION` | row | `expr` (Spark SQL boolean) | expression is FALSE **or NULL** |
| `UNIQUE` | table | columns (comma separated) | any key appears more than once |
| `ROW_COUNT_MIN` | table | `min` | table has fewer rows |
| `type_cast` (implicit) | row | from `schema_hints` | a non-NULL value can't be cast to the declared type |

## Actions

| Action | Effect |
|---|---|
| `QUARANTINE` | row is written to `<catalog>.quarantine.<table>` as raw JSON with `_dq_failures`, and the rest of the batch loads |
| `WARN` | row loads; the failure count is recorded in `ctrl.dq_result` |
| `FAIL` | if failing rows exceed `threshold_pct`, the whole table load fails before anything is written to silver (circuit breaker), and dependent gold tables are skipped |

Row-level rules are evaluated in **one pass**: one boolean column per rule and a single
aggregation for all counts. They run *before* deduplication, so every delivered row is
judged and counted.

Gold tables use table-level rules as **publish contracts**: the new version is checked
in memory and written only if every `FAIL` rule passes (write-audit-publish).

## Working with quarantine

```sql
-- What was rejected in the last week, and why?
SELECT _table_name, explode(_dq_failures) AS reason, count(*) AS rows
FROM adb_caresync.quarantine.lab_results
WHERE _quarantined_at >= current_date() - INTERVAL 7 DAYS
GROUP BY ALL ORDER BY rows DESC;

-- Raw rows to send back to the partner
SELECT _raw, _dq_failures, _source_file FROM adb_caresync.quarantine.lab_results WHERE _batch_id = '<run id>';
```
