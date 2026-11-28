import json

import pytest

from caresync.config import ConfigError, TableConfig
from conftest import make_cfg


def test_parses_contract_from_control_db_json():
    payload = json.dumps({
        "table_id": 4, "table_name": "lab_results", "stage": "SOURCE_TO_SILVER", "load_type": "MERGE",
        "run_id": "abc", "landing_folder": "adls_csv/lab_results/run_id=abc", "merge_keys": "lab_result_id",
        "schema_hints": {"lab_result_id": "bigint"}, "allow_schema_evolution": True,
        "dq_rules": [{"rule_name": "r", "rule_type": "not_null", "column_name": "a", "action": "quarantine",
                      "rule_params": None, "threshold_pct": 0}],
    })
    cfg = TableConfig.from_json(payload)
    assert cfg.merge_keys == ["lab_result_id"]
    assert cfg.schema_hints == {"lab_result_id": "bigint"}
    assert cfg.dq_rules[0].rule_type == "NOT_NULL" and cfg.dq_rules[0].action == "QUARANTINE"


@pytest.mark.parametrize("overrides, message", [
    ({"load_type": "UPSERT"}, "unsupported load_type"),
    ({"load_type": "MERGE", "merge_keys": None}, "requires merge_keys"),
    ({"load_type": "SCD2"}, "scd2_effective_column"),
    ({"watermark_type": "COLUMN"}, "watermark_column"),
    ({"landing_folder": None}, "landing_folder"),
])
def test_invalid_contracts_fail_fast(overrides, message):
    with pytest.raises(ConfigError, match=message):
        make_cfg(**overrides)
