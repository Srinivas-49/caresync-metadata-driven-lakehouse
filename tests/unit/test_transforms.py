from pyspark.sql import functions as F

from caresync import transforms as T


def test_schema_hints_flag_values_that_cannot_be_cast(spark):
    # Regression: casting column-by-column then checking the column again
    # compared the already-cast value and missed every failure.
    df = spark.createDataFrame([("1", "6.4"), ("2", "N/A"), ("3", None)], "id string, v string")
    out, missing = T.apply_schema_hints(df, {"id": "int", "v": "decimal(10,2)"})
    rows = {r["id"]: r for r in out.collect()}
    assert rows[1]["_cast_failures"] == []
    assert rows[2]["_cast_failures"] == ["v"] and rows[2]["v"] is None
    assert rows[3]["_cast_failures"] == []          # NULL in, NULL out: not a cast failure
    assert '"v":"N/A"' in rows[2]["_raw"]           # raw value preserved for quarantine
    assert missing == []


def test_schema_hints_report_missing_columns(spark):
    df = spark.createDataFrame([("1",)], "id string")
    out, missing = T.apply_schema_hints(df, {"id": "int", "extra": "date"})
    assert missing == ["extra"]
    assert dict(out.dtypes)["extra"] == "date"


def test_standardize_trims_and_nulls_empty_strings(spark):
    df = spark.createDataFrame([("  a ", ""), ("b", "   ")], "x string, y string")
    assert [tuple(r) for r in T.standardize_strings(df).collect()] == [("a", None), ("b", None)]


def test_dedupe_keeps_latest_by_order_column_then_delivery_order(spark):
    df = spark.createDataFrame(
        [(1, "2026-01-01", "f1", 0, "old"), (1, "2026-01-02", "f1", 1, "new"),
         (2, "2026-01-01", "f1", 2, "first"), (2, "2026-01-01", "f2", 3, "redelivered")],
        "id int, ts string, _source_file string, _ingest_seq long, v string")
    out = {r["id"]: r["v"] for r in T.dedupe_latest(df, ["id"], "ts").collect()}
    assert out == {1: "new", 2: "redelivered"}


def test_row_hash_is_stable_and_ignores_excluded_columns(spark):
    df = spark.createDataFrame([(1, "a", "2026-01-01"), (1, "a", "2026-02-02"), (1, "b", "2026-01-01")],
                               "id int, v string, updated_at string")
    cols = T.hash_columns(df, exclude=["updated_at"])
    hashes = [r[0] for r in df.select(T.row_hash_expr(cols)).collect()]
    assert hashes[0] == hashes[1]   # only the timestamp changed -> same version
    assert hashes[0] != hashes[2]


def test_row_hash_distinguishes_null_from_empty(spark):
    df = spark.createDataFrame([(1, None), (1, "")], "id int, v string")
    h = [r[0] for r in df.select(T.row_hash_expr(["id", "v"])).collect()]
    assert h[0] != h[1]


def test_read_landing_returns_none_for_missing_or_empty_folder(spark, tmp_path):
    assert T.read_landing(spark, str(tmp_path / "nope"), "csv") is None
    (tmp_path / "empty").mkdir()
    assert T.read_landing(spark, str(tmp_path / "empty"), "parquet") is None


def test_read_landing_csv_keeps_everything_as_string(spark, tmp_path):
    (tmp_path / "f.csv").write_text("id,v\n1,2.5\n")
    df = T.read_landing(spark, str(tmp_path), "csv")
    assert dict(df.dtypes) == {"id": "string", "v": "string", "_source_file": "string"}
    assert df.select(F.col("_source_file").endswith("f.csv")).first()[0]
