import pytest

from caresync.config import DQRule
from caresync.quality import DataQualityError, evaluate_rows, evaluate_table


@pytest.fixture
def labs(spark):
    return spark.createDataFrame(
        [(1, 10, "Normal", 5.0, "123-4567"),
         (2, None, "Normal", 5.0, "123-4567"),
         (3, 30, "Pending", 5.0, "123-4567"),
         (4, 40, "Abnormal", -1.0, "bad"),
         (5, 50, "Critical", 7.0, None)],
        "id int, patient_id int, status string, value double, phone string")


def r(name, rtype, action, column=None, **params):
    threshold = params.pop("threshold_pct", 0)
    return DQRule(name, rtype, action, column, params, threshold)


def test_quarantine_warn_and_results(labs):
    rules = [
        r("pid", "NOT_NULL", "QUARANTINE", "patient_id"),
        r("status", "ACCEPTED_VALUES", "QUARANTINE", "status", values=["Normal", "Abnormal", "Critical"]),
        r("nonneg", "RANGE", "QUARANTINE", "value", min=0),
        r("phone", "REGEX", "WARN", "phone", pattern=r"^[0-9]{3}-[0-9]{4}$"),
    ]
    valid, quarantined, results = evaluate_rows(labs, rules)
    assert sorted(x["id"] for x in valid.collect()) == [1, 5]          # WARN row 5 (null phone) still loads
    q = {x["id"]: x["_dq_failures"] for x in quarantined.collect()}
    assert q == {2: ["pid"], 3: ["status"], 4: ["nonneg"]}
    by = {x["rule_name"]: x for x in results}
    assert by["phone"]["failed_count"] == 1 and by["phone"]["action"] == "WARN"
    assert by["pid"]["failed_pct"] == 20.0


def test_expression_rule_treats_null_result_as_failure(spark):
    df = spark.createDataFrame([(1, 5), (2, None)], "id int, x int")
    valid, q, _ = evaluate_rows(df, [r("pos", "EXPRESSION", "QUARANTINE", "x", expr="x > 0")])
    assert [x["id"] for x in valid.collect()] == [1]


def test_fail_action_is_a_circuit_breaker(labs):
    rule = r("mostly_valid", "NOT_NULL", "FAIL", "phone", threshold_pct=10)
    with pytest.raises(DataQualityError) as exc:
        evaluate_rows(labs, [rule])
    assert exc.value.results[0]["failed_pct"] == 20.0


def test_fail_action_within_threshold_passes(labs):
    rule = r("mostly_valid", "NOT_NULL", "FAIL", "phone", threshold_pct=25)
    valid, _, results = evaluate_rows(labs, [rule])
    assert valid.count() == 5 and results[0]["passed"]


def test_cast_failures_are_quarantined_without_a_rule(spark):
    df = spark.createDataFrame([(1, []), (2, ["v"])], "id int, _cast_failures array<string>")
    valid, q, results = evaluate_rows(df, [])
    assert [x["id"] for x in valid.collect()] == [1]
    assert q.first()["_dq_failures"] == ["type_cast:v"]
    assert results[0]["rule_name"] == "type_cast"


def test_gold_contracts(spark):
    df = spark.createDataFrame([(1, "a"), (1, "b"), (2, "c")], "k int, v string")
    with pytest.raises(DataQualityError, match="pk"):
        evaluate_table(df, [r("pk", "UNIQUE", "FAIL", "k")])
    ok = evaluate_table(df, [r("pk2", "UNIQUE", "FAIL", "k,v"), r("rows", "ROW_COUNT_MIN", "FAIL", min=1)])
    assert all(x["passed"] for x in ok)
    with pytest.raises(DataQualityError):
        evaluate_table(df.limit(0), [r("rows", "ROW_COUNT_MIN", "FAIL", min=1)])
