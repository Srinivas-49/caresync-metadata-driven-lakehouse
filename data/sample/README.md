# Sample source data

| Folder | Feed | What it exercises |
|---|---|---|
| `initial/` | First partner drop (8,228 lab results, 25 insurers) | Initial load |
| `incremental/` | Second drop (20 new lab results; insurer file with 4 changed + 5 new providers) | Incremental MERGE, FULL snapshot replace |
| `incremental_round_2/` | **Intentionally messy** third lab drop | Dedupe and data quality (see below) |

Rows in `incremental_round_2/lab_results_2026_09_15_0900.csv`:

| lab_result_id | Problem | Expected outcome |
|---|---|---|
| 8240 | Partner re-sends an earlier result with a corrected value | silver row **updated** (MERGE), not duplicated |
| 8250 (x2) | Same id twice in one file | latest `reported_at` wins (dedupe) |
| 8251 | `patient_id` missing | quarantined (`patient_id_not_null`) |
| 8252 | `result_status = Pending` | quarantined (`result_status_valid`) |
| 8253 | `result_value = N/A` | quarantined (`type_cast:result_value`) |
| 8254 | `test_date` in 2099 | quarantined (`test_date_not_in_future`) |
| 8255 | reported before the test date | loaded, counted as WARN (`reported_after_test`) |
| 8256 | negative result | quarantined (`result_value_non_negative`) |
| 8257 | value padded with spaces | trimmed and loaded |

All data is synthetic. Emails use the reserved `.example` domain. Contains no real patient information.
