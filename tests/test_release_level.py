"""Tests for release-level measurement (no Spark)."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from release_level import leave_one_out, measure, release_report  # noqa: E402


def _rep(width, keys, **kw):
    p = {"snapshots": ["a", "b", "c"], "superclass_depth": 1, "best_rank_only": True,
         "sample_fraction": 0.01, "width": width, "step": 1, "windows": "x", **kw}
    return {"params": p, "rules": [{"rule_key": k} for k in keys]}


def test_release_report_unions_rules_and_uses_single_releases():
    r = release_report([_rep(2, ["r1", "r2"]), _rep(3, ["r2", "r3"])])
    assert sorted(x["rule_key"] for x in r["rules"]) == ["r1", "r2", "r3"]
    assert r["params"]["width"] == 1 and r["params"]["windows"] == [["a"], ["b"], ["c"]]


def test_release_report_rejects_different_data():
    with pytest.raises(SystemExit):
        release_report([_rep(2, ["r1"]), _rep(3, ["r1"], sample_fraction=0.1)])


def test_measure_and_leave_one_out():
    counts = {"r": {"confidence": [0.9, 0.9, 0.2, 0.9], "antecedent_count": [10] * 4, "rule_count": [9, 9, 2, 9]}}
    rows = measure(counts, 0.7, 0.05)
    assert rows[0]["lifecycle"] == "stable" and rows[0]["persistence_score"] == 0.75
    loo = leave_one_out(rows, list("abcd"), 0.7, 0.05)
    assert loo["c"] == 1.0
    assert loo["d"] == 0.0  # ends at 0.2: decaying
