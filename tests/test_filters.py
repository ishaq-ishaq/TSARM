"""Tests for the meta-class rule filter (src/mining/filters.py)."""

import json

import pytest

from src.mining.filters import (
    WD, filter_rules, load_edges_tsv, meta_classes, meta_classes_spark, rule_classes,
)

P31 = "http://www.wikidata.org/prop/direct/P31"
ROOT_PAGE = WD + "Q17379835"  # Wikimedia page outside the main knowledge tree
ROOT_CLASS = WD + "Q16889133"  # class

# person -> agent; category -> internal item -> ROOT_PAGE; type-of-X -> type -> ROOT_CLASS
EDGES = [
    (WD + "Qperson", WD + "Qagent"),
    (WD + "Qcategory", WD + "Qinternal"),
    (WD + "Qinternal", ROOT_PAGE),
    (WD + "QtypeX", WD + "Qtype"),
    (WD + "Qtype", ROOT_CLASS),
    (WD + "Qloop1", WD + "Qloop2"),  # a cycle must not hang the search
    (WD + "Qloop2", WD + "Qloop1"),
]


def _rule(ante, cons, lifecycle="stable"):
    a = [WD + x for x in ante]
    c = [WD + x for x in cons]
    return {"rule_key": ",".join(sorted(a)) + " => " + ",".join(sorted(c)),
            "antecedent": a, "consequent": c, "lifecycle": lifecycle}


def test_meta_classes_follow_the_hierarchy_to_a_root():
    classes = {WD + q for q in ("Qperson", "Qcategory", "QtypeX", "Qloop1", "Qinternal")}
    meta = meta_classes(classes, EDGES)
    assert meta == {WD + "Qcategory": [ROOT_PAGE], WD + "Qinternal": [ROOT_PAGE], WD + "QtypeX": [ROOT_CLASS]}


def test_a_root_itself_is_a_meta_class():
    assert meta_classes({ROOT_CLASS}, EDGES) == {ROOT_CLASS: [ROOT_CLASS]}


def test_filter_drops_rules_with_any_meta_class():
    rules = [_rule(["Qperson"], ["Qagent"]), _rule(["Qperson", "Qcategory"], ["Qagent"]),
             _rule(["QtypeX"], ["Qloop1"], "transient")]
    kept, removed = filter_rules(rules, meta_classes(set().union(*map(rule_classes, rules)), EDGES))
    assert [r["rule_key"] for r in kept] == [rules[0]["rule_key"]]
    assert len(removed) == 2


def test_rule_classes_reads_fact_items_and_class_items():
    fact = {"antecedent": [f"{P31}={WD}Qperson"], "consequent": [f"{P31}={WD}Qagent"]}
    assert rule_classes(fact) == {WD + "Qperson", WD + "Qagent"}
    assert rule_classes(_rule(["Qa"], ["Qb"])) == {WD + "Qa", WD + "Qb"}


def test_load_edges_tsv_prefixes_bare_ids(tmp_path):
    p = tmp_path / "e.tsv"
    p.write_text("Q1\tQ2\n" + f"{WD}Q3\t{WD}Q4\n")
    assert load_edges_tsv(p) == [(WD + "Q1", WD + "Q2"), (WD + "Q3", WD + "Q4")]


def test_filter_rules_cli_on_an_export(tmp_path):
    import subprocess
    import sys
    from pathlib import Path

    rules = [_rule(["Qperson"], ["Qagent"]), _rule(["Qcategory"], ["Qagent"], "emerging")]
    report = tmp_path / "rules.json"
    report.write_text(json.dumps({"params": {"width": 2}, "rules": rules}))
    edges = tmp_path / "edges.tsv"
    edges.write_text("".join(f"{a}\t{b}\n" for a, b in EDGES))
    root = Path(__file__).resolve().parents[1]
    subprocess.run([sys.executable, str(root / "scripts" / "filter_rules.py"), "--report", str(report),
                    "--edges", str(edges), "--tag", "t"], check=True, capture_output=True)
    out = json.loads((tmp_path / "rules_filtered_t.json").read_text())
    assert [r["rule_key"] for r in out["rules"]] == [rules[0]["rule_key"]]
    assert out["params"]["width"] == 2 and out["params"]["filter"]["n_removed"] == 1
    assert "Qcategory" in (tmp_path / "rules_filtered_t_removed.csv").read_text()


@pytest.fixture(scope="module")
def spark():
    from src.ingestion.spark_session import get_spark

    session = get_spark(app_name="TSARM-filter-tests", master="local[2]")
    yield session
    session.stop()


def test_meta_classes_spark_matches_python(spark):
    df = spark.createDataFrame([(0, a, b) for a, b in EDGES] + [(1, a, b) for a, b in EDGES],
                               "window_id int, cls string, parent string")
    classes = {WD + q for q in ("Qperson", "Qcategory", "QtypeX", "Qloop1")}
    assert meta_classes_spark(df, classes) == meta_classes(classes, EDGES)
