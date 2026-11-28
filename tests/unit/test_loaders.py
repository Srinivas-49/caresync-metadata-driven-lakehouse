import datetime as dt

import pytest
from pyspark.sql import functions as F

from caresync import transforms as T
from caresync.loaders import SchemaContractError, align_to_target, load_append, load_full, load_merge, load_scd2
from conftest import make_cfg

TS1 = dt.datetime(2026, 1, 1)
TS2 = dt.datetime(2026, 1, 2)


def batch(spark, rows, schema="id int, name string, city string, updated_at timestamp", ts=TS1, run="r1",
          exclude=("updated_at",)):
    df = spark.createDataFrame(rows, schema)
    return (df.withColumn("_row_hash", T.row_hash_expr(T.hash_columns(df, list(exclude))))
              .withColumn("_batch_id", F.lit(run))
              .withColumn("_source_file", F.lit("f"))
              .withColumn("_inserted_at", F.lit(ts))
              .withColumn("_updated_at", F.lit(ts)))


def test_merge_only_rewrites_changed_rows(spark, store):
    cfg = make_cfg()
    load_merge(store, batch(spark, [(1, "a", "x", TS1), (2, "b", "y", TS1)]), cfg)
    m = load_merge(store, batch(spark, [(1, "a", "x", TS2), (2, "B", "y", TS2), (3, "c", "z", TS2)], ts=TS2), cfg)
    assert (m.rows_inserted, m.rows_updated) == (1, 1)     # id 1: only updated_at moved -> untouched
    rows = {r["id"]: r for r in store.read("silver", "t").collect()}
    assert rows[2]["name"] == "B" and rows[2]["_inserted_at"] == TS1 and rows[2]["_updated_at"] == TS2
    assert rows[1]["_updated_at"] == TS1


def test_merge_is_idempotent(spark, store):
    cfg = make_cfg()
    b = batch(spark, [(1, "a", "x", TS1)])
    load_merge(store, b, cfg)
    m = load_merge(store, b, cfg)
    assert (m.rows_inserted, m.rows_updated) == (0, 0)
    assert store.read("silver", "t").count() == 1


def test_append_with_keys_ignores_redelivered_rows(spark, store):
    cfg = make_cfg(load_type="APPEND")
    load_append(store, batch(spark, [(1, "a", "x", TS1)]), cfg)
    m = load_append(store, batch(spark, [(1, "changed", "x", TS1), (2, "b", "y", TS1)]), cfg)
    assert m.rows_inserted == 1
    assert {r["id"]: r["name"] for r in store.read("silver", "t").collect()} == {1: "a", 2: "b"}


def test_full_replaces_snapshot_and_captures_deletes(spark, store):
    cfg = make_cfg(load_type="FULL")
    load_full(store, batch(spark, [(1, "a", "x", TS1), (2, "b", "y", TS1)]), cfg)
    load_full(store, batch(spark, [(2, "b", "y", TS1)]), cfg)
    assert [r["id"] for r in store.read("silver", "t").collect()] == [2]


def test_scd2_keeps_full_history(spark, store):
    cfg = make_cfg(load_type="SCD2", scd2_effective_column="updated_at")
    scd = lambda rows, ts: load_scd2(store, batch(spark, rows, ts=ts), cfg)  # noqa: E731
    scd([(1, "a", "London", TS1), (2, "b", "Leeds", TS1)], TS1)
    m = scd([(1, "a", "Manchester", TS2), (2, "b", "Leeds", TS2), (3, "c", "York", TS2)], TS2)
    assert (m.rows_inserted, m.rows_updated) == (2, 1)      # new version of 1 + new key 3; 1 expired

    t = store.read("silver", "t").orderBy("id", "effective_from").collect()
    p1 = [r for r in t if r["id"] == 1]
    assert [(r["city"], r["is_current"]) for r in p1] == [("London", False), ("Manchester", True)]
    assert p1[0]["effective_to"] == p1[1]["effective_from"] == TS2
    assert len([r for r in t if r["id"] == 2]) == 1          # unchanged -> no new version

    # replaying the same batch creates nothing new
    m = scd([(1, "a", "Manchester", TS2)], TS2)
    assert (m.rows_inserted, m.rows_updated) == (0, 0)
    current = store.read("silver", "t").where("is_current").groupBy("id").count().collect()
    assert all(r["count"] == 1 for r in current)


def test_schema_contract_blocks_unapproved_new_columns(spark, store):
    cfg = make_cfg()
    load_merge(store, batch(spark, [(1, "a", "x", TS1)]), cfg)
    wider = batch(spark, [(1, "a", "x", TS1, "new")],
                  "id int, name string, city string, updated_at timestamp, vip string")
    with pytest.raises(SchemaContractError, match="vip"):
        align_to_target(store, wider, cfg)


def test_schema_evolution_when_approved(spark, store):
    cfg = make_cfg(allow_schema_evolution=True)
    load_merge(store, batch(spark, [(1, "a", "x", TS1)]), cfg)
    wider = batch(spark, [(2, "b", "y", TS1, "gold")],
                  "id int, name string, city string, updated_at timestamp, tier string")
    aligned, changes = align_to_target(store, wider, cfg)
    load_merge(store, aligned, cfg)
    assert changes == ["added:tier"]
    assert {r["id"]: r["tier"] for r in store.read("silver", "t").collect()} == {1: None, 2: "gold"}


def test_missing_source_column_is_filled_with_null(spark, store):
    cfg = make_cfg()
    load_merge(store, batch(spark, [(1, "a", "x", TS1)]), cfg)
    narrower = batch(spark, [(2, "b", TS1)], "id int, name string, updated_at timestamp")
    aligned, changes = align_to_target(store, narrower, cfg)
    assert "missing_in_source:city" in changes
    load_merge(store, aligned, cfg)
    assert store.read("silver", "t").count() == 2
