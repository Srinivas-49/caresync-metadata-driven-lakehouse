"""Static validation of the ADF Git artifacts — catches broken references
before 'Publish' does (or worse, before a 05:00 run does).

Checks: unique activity names, dependsOn targets exist, activity('X')
references resolve to an *upstream* activity, pipeline/dataset/linked
service references exist, parameters/variables/global parameters are
declared, every stored procedure exists in sql/control with exactly the
parameter names the pipeline passes, notebooks exist, no secrets in Git.
"""

from __future__ import annotations

import json
import pathlib
import re

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
ADF = ROOT / "adf"


def load(kind):
    return {p.stem: json.loads(p.read_text()) for p in sorted((ADF / kind).glob("*.json"))}


PIPELINES = load("pipeline")
DATASETS = load("dataset")
LINKED = load("linkedService")
TRIGGERS = load("trigger")
FACTORY = next(iter(load("factory").values()))
GLOBALS = set(FACTORY["properties"]["globalParameters"])


def walk_activities(activities, scope="root"):
    """Yield (scope, activity, siblings) for every activity at any depth."""
    for a in activities:
        yield scope, a, activities
        tp = a.get("typeProperties", {})
        for key in ("activities", "ifTrueActivities", "ifFalseActivities", "defaultActivities"):
            if key in tp:
                yield from walk_activities(tp[key], f"{scope}/{a['name']}.{key}")
        for case in tp.get("cases", []):
            yield from walk_activities(case["activities"], f"{scope}/{a['name']}.{case['value']}")


def strings(obj):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for v in obj.values():
            yield from strings(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from strings(v)


def procedures():
    text = "\n".join(p.read_text() for p in (ROOT / "sql" / "control").glob("*.sql"))
    procs = {}
    for m in re.finditer(r"CREATE OR ALTER PROCEDURE (ctrl\.\w+)(.*?)\bAS\b\s*\nBEGIN", text, re.S):
        procs[m.group(1)] = set(re.findall(r"@(\w+)\s+\w+", m.group(2)))
    return procs


PROCS = procedures()


@pytest.mark.parametrize("name", PIPELINES)
def test_activity_graph_is_consistent(name):
    pipe = PIPELINES[name]["properties"]
    all_names = []
    for _scope, act, siblings in walk_activities(pipe["activities"]):
        all_names.append(act["name"])
        sibling_names = {s["name"] for s in siblings}
        for d in act.get("dependsOn", []):
            assert d["activity"] in sibling_names, f"{name}: {act['name']} depends on missing {d['activity']}"
            assert set(d["dependencyConditions"]) <= {"Succeeded", "Failed", "Skipped", "Completed"}
    assert len(all_names) == len(set(all_names)), f"{name}: duplicate activity names"

    # every activity('X') used in an expression must exist in this pipeline
    names = set(all_names)
    for _, act, _siblings in walk_activities(pipe["activities"]):
        for s in strings(act):
            for ref in re.findall(r"activity\('([^']+)'\)", s):
                assert ref in names, f"{name}: {act['name']} references unknown activity {ref!r}"
                assert ref != act["name"] or act["type"] in ("Fail",), f"{name}: self reference in {ref}"

    # referenced activities must be upstream (ADF only exposes outputs of predecessors)
    def ancestors(act_name, siblings):
        by = {s["name"]: s for s in siblings}
        seen, stack = set(), [act_name]
        while stack:
            for d in by.get(stack.pop(), {}).get("dependsOn", []):
                if d["activity"] not in seen:
                    seen.add(d["activity"])
                    stack.append(d["activity"])
        return seen

    for _, act, siblings in walk_activities(pipe["activities"]):
        if act["name"] in {s["name"] for s in siblings}:
            up = ancestors(act["name"], siblings)
            sibling_names = {s["name"] for s in siblings}
            for s in strings({k: v for k, v in act.items() if k != "typeProperties"} | {
                    "tp": {k: v for k, v in act.get("typeProperties", {}).items()
                           if k not in ("activities", "cases", "ifTrueActivities", "ifFalseActivities",
                                        "defaultActivities")}}):
                for ref in re.findall(r"activity\('([^']+)'\)", s):
                    if ref in sibling_names:
                        assert ref in up, f"{name}: {act['name']} uses {ref!r} which is not upstream"


@pytest.mark.parametrize("name", PIPELINES)
def test_references_and_parameters_resolve(name):
    pipe = PIPELINES[name]["properties"]
    params = set(pipe.get("parameters", {}))
    variables = set(pipe.get("variables", {}))
    for s in strings(pipe):
        for p in re.findall(r"pipeline\(\)\.parameters\.(\w+)", s):
            assert p in params, f"{name}: undeclared parameter {p}"
        for g in re.findall(r"pipeline\(\)\.globalParameters\.(\w+)", s):
            assert g in GLOBALS, f"{name}: undeclared global parameter {g}"
        for v in re.findall(r"variables\('(\w+)'\)", s):
            assert v in variables, f"{name}: undeclared variable {v}"
    for _, act, _ in walk_activities(pipe["activities"]):
        tp = act.get("typeProperties", {})
        if act["type"] == "ExecutePipeline":
            child = tp["pipeline"]["referenceName"]
            assert child in PIPELINES
            child_params = PIPELINES[child]["properties"].get("parameters", {})
            required = {k for k, v in child_params.items() if "defaultValue" not in v}
            assert required <= set(tp.get("parameters", {})), f"{name}->{child}: missing {required}"
        for ref in [*act.get("inputs", []), *act.get("outputs", []), tp.get("dataset", {})]:
            if ref:
                assert ref["referenceName"] in DATASETS, f"{name}: unknown dataset {ref['referenceName']}"
                ds_params = set(DATASETS[ref["referenceName"]]["properties"].get("parameters", {}))
                assert set(ref.get("parameters", {})) == ds_params
        if "linkedServiceName" in act:
            assert act["linkedServiceName"]["referenceName"] in LINKED


@pytest.mark.parametrize("name", PIPELINES)
def test_stored_procedure_calls_match_sql(name):
    for _, act, _ in walk_activities(PIPELINES[name]["properties"]["activities"]):
        tp = act.get("typeProperties", {})
        src = tp.get("source", {})
        proc = tp.get("storedProcedureName") or src.get("sqlReaderStoredProcedureName")
        if not proc:
            continue
        proc = proc.replace("[", "").replace("]", "")
        assert proc in PROCS, f"{name}: {proc} not defined in sql/control"
        passed = set(tp.get("storedProcedureParameters") or src.get("storedProcedureParameters") or {})
        assert passed <= PROCS[proc], f"{name}: {proc} has no parameter(s) {passed - PROCS[proc]}"


def test_notebooks_called_by_adf_exist():
    for s in strings(PIPELINES):
        for nb in re.findall(r"databricks_notebook_root, '/(\w+)'", s):
            assert (ROOT / "databricks" / "notebooks" / f"{nb}.py").exists(), nb


def test_datasets_and_linked_services_resolve():
    for ds in DATASETS.values():
        assert ds["properties"]["linkedServiceName"]["referenceName"] in LINKED
    for ls in LINKED.values():
        store = ls["properties"].get("typeProperties", {}).get("password", {}).get("store")
        if store:
            assert store["referenceName"] in LINKED


def test_trigger_is_daily_and_stopped_in_git():
    t = TRIGGERS["TGR_CARESYNC_DAILY"]["properties"]
    rec = t["typeProperties"]["recurrence"]
    assert (rec["frequency"], rec["interval"]) == ("Day", 1)
    assert t["runtimeState"] == "Stopped"
    assert t["pipelines"][0]["pipelineReference"]["referenceName"] == "PL_MASTER"


def test_no_secrets_or_personal_data_in_git():
    blob = "\n".join(p.read_text() for p in ADF.rglob("*.json"))
    assert "sig=" not in blob, "Logic App SAS signature committed"
    assert "encryptedCredential" not in blob
    assert "accessToken" not in blob, "Databricks PAT reference — use MSI"
    assert "existingClusterId" not in blob, "all-purpose cluster — use job clusters"
    assert not re.search(r"[\w.+-]+@gmail\.com", blob)
