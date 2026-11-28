import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
for p in (ROOT / "databricks" / "src", ROOT / "tools", ROOT / "local"):
    sys.path.insert(0, str(p))


@pytest.fixture(scope="session")
def spark():
    from harness import local_spark

    s = local_spark()
    yield s
    s.stop()


@pytest.fixture
def store(spark, tmp_path):
    from caresync.stores import DeltaRsStore

    return DeltaRsStore(spark, "test", tmp_path / "lake")


def make_cfg(**overrides):
    from caresync.config import TableConfig

    base = {
        "table_id": 1, "table_name": "t", "stage": "SOURCE_TO_SILVER", "load_type": "MERGE",
        "run_id": "r1", "landing_folder": "x/t/run_id=r1", "merge_keys": "id",
    }
    base.update(overrides)
    return TableConfig.from_json(base)
