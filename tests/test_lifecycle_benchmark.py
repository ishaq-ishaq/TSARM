"""Tests for the ground-truth lifecycle benchmark generator (no Spark)."""

import pytest

from src.evaluation.lifecycle_benchmark import (
    LIFECYCLE,
    BenchConfig,
    _margins_ok,
    classify,
    plant,
    scores,
    write_snapshots,
)


def test_classify_matches_table():
    assert classify([0.9, 0.9, 0.9, 0.9]) == "stable"
    assert classify([0.3, 0.5, 0.7, 0.9]) == "emerging"
    assert classify([0.9, 0.7, 0.5, 0.3]) == "decaying"
    assert classify([0.4, 0.9, 0.4, 0.4]) == "intermittent"
    assert classify([0.4, 0.5, 0.4, 0.6]) == "transient"


@pytest.mark.parametrize("n", [4, 7, 10])
def test_planted_classes_and_margins(n):
    cfg = BenchConfig(n_snapshots=n, seed=3, rules_per_class=10)
    planted = plant(cfg)
    assert [p.true_class for p in planted].count("emerging") == 10
    assert {p.true_class for p in planted} == set(LIFECYCLE)
    for p in planted:
        assert classify(p.conf, cfg.tau, cfg.epsilon) == p.true_class
        assert _margins_ok(p.conf, cfg)
        assert len(p.size) == n and min(p.size) >= 20


def test_plant_is_deterministic():
    a = plant(BenchConfig(n_snapshots=7, seed=5, rules_per_class=4))
    b = plant(BenchConfig(n_snapshots=7, seed=5, rules_per_class=4))
    assert [(p.conf, p.size) for p in a] == [(p.conf, p.size) for p in b]


def test_write_snapshots_counts(tmp_path):
    cfg = BenchConfig(n_snapshots=4, seed=2, rules_per_class=2, n_entities=60_000,
                      size_min=0.02, size_max=0.04)
    planted = plant(cfg)
    paths = write_snapshots(cfg, planted, tmp_path)
    assert [p.name for p in paths] == [f"bench_{2010 + j}-01.nt" for j in range(4)]
    lines = paths[0].read_text().splitlines()
    pool = sum(max(p.size) for p in planted)
    present = sum(p.size[0] for p in planted) + cfg.n_entities - pool
    assert len(lines) == 2 * present  # one type and one rel triple per present entity
    for p in planted:  # >= 1,200 entities each: observed within 0.06 of the population value
        assert all(abs(o - c) < 0.06 for o, c in zip(p.observed_conf, p.conf))
    g = planted[0]
    ante_o = g.antecedent.split("=", 1)[1]
    cons_o = g.consequent.split("=", 1)[1]
    n_ante = sum(1 for ln in lines if ln.endswith(f"<{ante_o}> ."))
    assert n_ante == g.size[0]
    n_cons = sum(1 for ln in lines if ln.endswith(f"<{cons_o}> ."))
    assert n_cons / n_ante == pytest.approx(g.observed_conf[0])


def test_scores():
    truth = {"a": "stable", "b": "emerging", "c": "emerging", "d": "transient"}
    pred = {"a": "stable", "b": "emerging", "c": "stable", "d": None}
    s = scores(truth, pred)
    assert s["accuracy"] == 0.5 and s["found"] == 3
    assert s["per_class"]["stable"]["precision"] == 0.5
    assert s["per_class"]["emerging"]["recall"] == 0.5
    assert s["per_class"]["transient"]["recall"] == 0.0
