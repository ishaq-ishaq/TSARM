"""Statistical tests for the drift-based lifecycle classes.

By the telescoping of the drift (:func:`src.metrics.temporal.compute_metrics`; paper
Proposition 1), ``Drift(r) = (c_n - c_1) / (n - 1)``: the drift of a rule
depends only on its confidence in the first and the last window. The
classification of Table 3.2 therefore makes two kinds of claim about
``Delta = c_n - c_1``:

* **trend** (emerging, decaying): ``Delta > eps*(n-1)`` or ``Delta < -eps*(n-1)``;
* **no trend** (stable, intermittent): ``|Delta| <= eps*(n-1)``.

The recount gives, per window ``i``, the antecedent count ``a_i = n_{w_i}(X)``
and the rule count ``k_i = n_{w_i}(X u Y)``, so ``c_i = k_i / a_i`` is a
binomial proportion. Each claim is tested against the band edge
``m = eps*(n-1)`` as a comparison of two proportions with a shifted null:

* emerging:  ``H0: Delta <= m``    vs ``H1: Delta > m``     (one-sided)
* decaying:  ``H0: Delta >= -m``   vs ``H1: Delta < -m``    (one-sided)
* no trend:  ``H0: |Delta| >= m``  vs ``H1: |Delta| < m``   (TOST equivalence)

The estimator is the Agresti--Caffo adjusted difference (one success and one
failure added to each window), whose Wald interval has close to nominal
coverage for small counts and stays defined when a count is zero. p-values of
the same family (trend claims; no-trend claims) are adjusted for multiple
testing by the Benjamini--Hochberg procedure.

Two caveats are reported with the results:

* the test treats the transactions of the first and last windows as
  independent samples. The windows usually share entities; when an entity's
  outcome is positively correlated between the two windows, the variance of
  the difference is smaller than assumed, so the test is conservative;
* if the antecedent is absent from the first or the last window (``a_1 = 0``
  or ``a_n = 0``), the confidence there is zero by definition rather than
  estimated, and the rule is reported as *not testable*: its change is the
  appearance or disappearance of the antecedent itself.

The module is pure Python (plus ``scipy.stats.norm``) and works on collected
rule rows, so it adds no distributed cost.
"""

from __future__ import annotations

import math
from typing import Dict, Iterable, List, Optional, Sequence

from scipy.stats import norm

TREND_CLASSES = ("emerging", "decaying")
NO_TREND_CLASSES = ("stable", "intermittent")


def agresti_caffo(k1: int, a1: int, k2: int, a2: int):
    """Adjusted difference ``p2 - p1`` and its standard error.

    Adds one success and one failure to each sample (Agresti and Caffo, 2000).
    """
    p1 = (k1 + 1.0) / (a1 + 2.0)
    p2 = (k2 + 1.0) / (a2 + 2.0)
    se = math.sqrt(p1 * (1 - p1) / (a1 + 2.0) + p2 * (1 - p2) / (a2 + 2.0))
    return p2 - p1, se


def drift_test(
    k_first: int,
    a_first: int,
    k_last: int,
    a_last: int,
    n_windows: int,
    epsilon: float,
    claim: str,
    level: float = 0.95,
) -> Dict:
    """Test one drift claim of one rule.

    Args:
        k_first, a_first: rule and antecedent counts in the first window.
        k_last, a_last: the same in the last window.
        n_windows: number of windows ``n``.
        epsilon: drift band of the lifecycle table.
        claim: ``"emerging"``, ``"decaying"`` or ``"no_trend"``.
        level: confidence level of the reported interval for the drift.

    Returns:
        dict with ``testable``, ``p_value``, ``drift_ci`` (interval for
        ``(c_n - c_1)/(n-1)``) and ``margin`` (``eps*(n-1)``).
    """
    if n_windows < 2:
        raise ValueError("n_windows must be at least 2")
    for k, a in ((k_first, a_first), (k_last, a_last)):
        if a < 0 or k < 0 or k > a:
            raise ValueError(f"invalid counts k={k}, a={a}")
    margin = epsilon * (n_windows - 1)
    out = {"margin": margin, "testable": a_first > 0 and a_last > 0,
           "p_value": None, "drift_ci": None}
    if not out["testable"]:
        return out
    d, se = agresti_caffo(k_first, a_first, k_last, a_last)
    z_half = norm.ppf(0.5 + level / 2.0)
    out["drift_ci"] = ((d - z_half * se) / (n_windows - 1), (d + z_half * se) / (n_windows - 1))
    if se == 0.0:  # cannot happen with the adjustment, kept for safety
        se = 1e-300
    if claim == "emerging":
        p = norm.sf((d - margin) / se)
    elif claim == "decaying":
        p = norm.cdf((d + margin) / se)
    elif claim == "no_trend":
        p_upper = norm.cdf((d - margin) / se)   # H0: d >= m
        p_lower = norm.sf((d + margin) / se)    # H0: d <= -m
        p = max(p_upper, p_lower)
    else:
        raise ValueError(f"unknown claim {claim!r}")
    out["p_value"] = float(p)
    return out


def benjamini_hochberg(p_values: Sequence[Optional[float]]) -> List[Optional[float]]:
    """Benjamini--Hochberg adjusted p-values (q-values); ``None`` entries are kept."""
    idx = [i for i, p in enumerate(p_values) if p is not None]
    m = len(idx)
    q: List[Optional[float]] = [None] * len(p_values)
    if m == 0:
        return q
    order = sorted(idx, key=lambda i: p_values[i])
    running = 1.0
    for rank in range(m, 0, -1):
        i = order[rank - 1]
        running = min(running, p_values[i] * m / rank)
        q[i] = min(1.0, running)
    return q


def _claim_for(lifecycle: str) -> Optional[str]:
    if lifecycle in TREND_CLASSES:
        return lifecycle
    if lifecycle in NO_TREND_CLASSES:
        return "no_trend"
    return None  # transient: the class rests on persistence alone


def add_drift_significance(
    rules: Iterable[Dict],
    n_windows: int,
    epsilon: float = 0.05,
    alpha: float = 0.05,
    level: float = 0.95,
) -> List[Dict]:
    """Annotate rule rows with the test of their drift claim.

    Each row needs ``lifecycle``, ``antecedent_count_series`` and
    ``rule_count_series`` (per-window counts from the recount). Adds
    ``drift_claim``, ``drift_testable``, ``drift_p``, ``drift_q`` (BH within
    the trend family and within the no-trend family), ``drift_ci_low``,
    ``drift_ci_high`` and ``drift_significant`` (``q < alpha``; ``None`` when
    the rule makes no drift claim or is not testable).
    """
    rows = [dict(r) for r in rules]
    for r in rows:
        claim = _claim_for(r["lifecycle"])
        r["drift_claim"] = claim
        r.update(drift_testable=None, drift_p=None, drift_q=None,
                 drift_ci_low=None, drift_ci_high=None, drift_significant=None)
        a = r.get("antecedent_count_series")
        k = r.get("rule_count_series")
        if a is None or k is None:
            raise KeyError("rows need antecedent_count_series and rule_count_series")
        if len(a) != n_windows or len(k) != n_windows:
            raise ValueError("count series length differs from n_windows")
        res = drift_test(int(k[0]), int(a[0]), int(k[-1]), int(a[-1]), n_windows, epsilon,
                         claim or "no_trend", level)
        r["drift_testable"] = res["testable"]
        if res["drift_ci"] is not None:
            r["drift_ci_low"], r["drift_ci_high"] = res["drift_ci"]
        if claim is not None:
            r["drift_p"] = res["p_value"]
    for family in (TREND_CLASSES, NO_TREND_CLASSES):
        members = [r for r in rows if r["lifecycle"] in family]
        qs = benjamini_hochberg([r["drift_p"] for r in members])
        for r, q in zip(members, qs):
            r["drift_q"] = q
            r["drift_significant"] = None if q is None else bool(q < alpha)
    return rows


def summarise(rows: Sequence[Dict]) -> Dict:
    """Counts per lifecycle class: rules, testable, significant."""
    out: Dict[str, Dict[str, int]] = {}
    for r in rows:
        c = out.setdefault(r["lifecycle"], {"rules": 0, "testable": 0, "significant": 0})
        c["rules"] += 1
        if r.get("drift_claim") is not None and r.get("drift_testable"):
            c["testable"] += 1
            if r.get("drift_significant"):
                c["significant"] += 1
    return out
