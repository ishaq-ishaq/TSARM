"""Tests for the drift significance tests (src/metrics/significance.py)."""

import math

import pytest
from pyspark.sql import types as T

from src.ingestion.spark_session import get_spark
from src.metrics.significance import (
    add_drift_significance,
    agresti_caffo,
    benjamini_hochberg,
    drift_test,
    summarise,
)
from src.metrics.temporal import compute_metrics
from src.mining.arm import mine_rules, recount_candidates


def test_agresti_caffo_hand_values():
    # 3/8 vs 7/8 -> adjusted 4/10 and 8/10.
    d, se = agresti_caffo(3, 8, 7, 8)
    assert d == pytest.approx(0.4)
    assert se == pytest.approx(math.sqrt(0.4 * 0.6 / 10 + 0.8 * 0.2 / 10))


def test_emerging_large_counts_significant_small_counts_not():
    # Same confidences 0.3 -> 0.6, n = 3 windows, eps = 0.05 -> margin 0.1.
    big = drift_test(3000, 10000, 6000, 10000, n_windows=3, epsilon=0.05, claim="emerging")
    small = drift_test(3, 10, 6, 10, n_windows=3, epsilon=0.05, claim="emerging")
    assert big["testable"] and small["testable"]
    assert big["p_value"] < 1e-12
    assert small["p_value"] > 0.05
    assert big["margin"] == pytest.approx(0.1)
    lo, hi = big["drift_ci"]
    assert lo < 0.15 < hi  # true drift (0.6 - 0.3) / 2


def test_shifted_null_rejects_only_changes_beyond_the_band():
    # Delta = 0.08 with huge counts: certainly nonzero, but inside the band
    # 0.1 (n = 3), so the emerging claim must not be confirmed.
    res = drift_test(50000, 100000, 58000, 100000, n_windows=3, epsilon=0.05, claim="emerging")
    assert res["p_value"] > 0.5
    eq = drift_test(50000, 100000, 58000, 100000, n_windows=3, epsilon=0.05, claim="no_trend")
    assert eq["p_value"] < 1e-6


def test_decaying_is_mirror_of_emerging():
    up = drift_test(30, 100, 70, 100, n_windows=4, epsilon=0.05, claim="emerging")
    down = drift_test(70, 100, 30, 100, n_windows=4, epsilon=0.05, claim="decaying")
    assert up["p_value"] == pytest.approx(down["p_value"])


def test_absent_antecedent_is_not_testable():
    res = drift_test(0, 0, 90, 100, n_windows=6, epsilon=0.05, claim="emerging")
    assert res["testable"] is False and res["p_value"] is None


def test_invalid_counts_raise():
    with pytest.raises(ValueError):
        drift_test(5, 3, 1, 2, n_windows=2, epsilon=0.05, claim="emerging")
    with pytest.raises(ValueError):
        drift_test(1, 2, 1, 2, n_windows=1, epsilon=0.05, claim="emerging")


def test_benjamini_hochberg_matches_reference():
    p = [0.01, 0.04, 0.03, None, 0.20]
    q = benjamini_hochberg(p)
    # m = 4 (None skipped). Sorted: .01(1) .03(2) .04(3) .20(4)
    # raw: .04, .06, .0533, .20 -> monotone from the top: .04, .0533, .0533, .20
    assert q[0] == pytest.approx(0.04)
    assert q[2] == pytest.approx(0.04 * 4 / 3)
    assert q[1] == pytest.approx(0.04 * 4 / 3)
    assert q[3] is None
    assert q[4] == pytest.approx(0.20)


def test_add_drift_significance_families_and_summary():
    rows = [
        {"lifecycle": "emerging", "antecedent_count_series": [1000, 1000, 1000],
         "rule_count_series": [300, 400, 900]},
        {"lifecycle": "decaying", "antecedent_count_series": [5, 5, 5],
         "rule_count_series": [5, 3, 2]},
        {"lifecycle": "stable", "antecedent_count_series": [10000, 10000, 10000],
         "rule_count_series": [9000, 9010, 9020]},
        {"lifecycle": "transient", "antecedent_count_series": [0, 10, 10],
         "rule_count_series": [0, 1, 1]},
        {"lifecycle": "emerging", "antecedent_count_series": [0, 50, 100],
         "rule_count_series": [0, 40, 90]},
    ]
    out = add_drift_significance(rows, n_windows=3)
    assert out[0]["drift_significant"] is True
    assert out[1]["drift_significant"] is False  # 5 entities: not enough evidence
    assert out[2]["drift_claim"] == "no_trend" and out[2]["drift_significant"] is True
    assert out[3]["drift_claim"] is None and out[3]["drift_p"] is None
    assert out[4]["drift_testable"] is False and out[4]["drift_significant"] is None
    s = summarise(out)
    assert s["emerging"] == {"rules": 2, "testable": 1, "significant": 1}
    assert s["decaying"] == {"rules": 1, "testable": 1, "significant": 0}
    assert s["stable"] == {"rules": 1, "testable": 1, "significant": 1}


def test_add_drift_significance_checks_series_length():
    with pytest.raises(ValueError):
        add_drift_significance([{"lifecycle": "stable", "antecedent_count_series": [1, 2],
                                 "rule_count_series": [1, 1]}], n_windows=3)


_TX_SCHEMA = T.StructType([
    T.StructField("window_id", T.IntegerType()),
    T.StructField("subject", T.StringType()),
    T.StructField("items", T.ArrayType(T.StringType())),
])


@pytest.fixture(scope="module")
def spark():
    session = get_spark(app_name="TSARM-significance-tests", master="local[2]")
    yield session
    session.stop()


def test_compute_metrics_carries_recount_counts(spark):
    tx = spark.createDataFrame(
        [(0, "e1", ["A", "B"]), (0, "e2", ["A", "B"]), (0, "e3", ["A", "B"]), (0, "e4", ["A"]),
         (1, "e1", ["A", "B"]), (1, "e2", ["A"]), (1, "e3", ["A"]), (1, "e4", ["A"]),
         (1, "e5", ["B"])],
        schema=_TX_SCHEMA,
    )
    _, rules = mine_rules(tx, min_support=0.5, min_confidence=0.6)
    dense = recount_candidates(tx, rules, window_ids=[0, 1])
    m = {r["rule_key"]: r.asDict() for r in compute_metrics(dense, n_windows=2).collect()}
    ab = m["A => B"]
    assert ab["antecedent_count_series"] == [4, 4]
    assert ab["rule_count_series"] == [3, 1]
    # Sparse (zero-padded) input has no counts and keeps the old schema.
    sparse = compute_metrics(rules, n_windows=2)
    assert "rule_count_series" not in sparse.columns
