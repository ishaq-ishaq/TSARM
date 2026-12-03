"""Tests for scripts/drift_vs_slope.py (no Spark)."""
import importlib.util
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location(
    "drift_vs_slope", Path(__file__).resolve().parent.parent / "scripts" / "drift_vs_slope.py")
dvs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dvs)


def test_ols_slope_of_a_line():
    assert dvs.ols_slope([0.0, 0.2, 0.4, 0.6]) == pytest.approx(0.2)


def test_rise_and_fall_has_zero_drift_but_positive_slope():
    c = [0.0, 0.0, 1.0, 1.0, 1.0, 0.0]
    assert (c[-1] - c[0]) / (len(c) - 1) == 0.0
    assert dvs.ols_slope(c) == pytest.approx(0.0857, abs=1e-4)


@pytest.mark.parametrize("trend,rps,expected", [
    (0.3, 0.10, "transient"),
    (0.06, 0.5, "emerging"),
    (-0.06, 0.5, "decaying"),
    (0.0, 0.5, "stable"),
    (0.0, 0.3, "intermittent"),
])
def test_classify_follows_table_order(trend, rps, expected):
    assert dvs.classify(trend, rps) == expected
