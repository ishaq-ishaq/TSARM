#!/usr/bin/env python
"""Robustness of the lifecycle classes to the trend measure: endpoint drift versus Mann-Kendall.

TSARM's drift (Eq. 3.6) is the net change per step, (c_n - c_1)/(n - 1), so only the first and
last windows decide a trend. This script reclassifies every rule with the Mann-Kendall trend test
over all windows in place of the drift condition, keeping the persistence conditions of the
lifecycle table unchanged:

* transient   if RPS < 0.20 (as in TSARM, precedence first);
* emerging / decaying if the Mann-Kendall test rejects "no trend" at level alpha (two-sided) and
  the sign of S is positive / negative; variant ``mk_sen`` additionally requires the Theil-Sen
  slope to lie outside the drift band (|slope| > epsilon per step), the magnitude condition of TSARM;
* otherwise stable (RPS >= 0.50) or intermittent.

The p-value is exact (all permutations of the observed series, ties included) for n <= 8 windows
and uses the normal approximation with tie correction for longer series. With n = 4 windows the
smallest attainable two-sided p-value is 1/12, so no trend can be significant at 0.05.

Inputs: an exported TSARM rules JSON (per-window confidence series), optionally the drift-test
JSON of scripts/drift_significance.py for the same rules, and benchmark result directories of
scripts/benchmark_lifecycle.py (true classes). No Spark.

    python3 scripts/trend_robustness.py \\
        --rules results/release_level/full_w1/run_w1/wikidata_temporal_rules_full_w1.json \\
        --drift-tests results/drift_significance/drift_significance_wikidata_full_w1.json \\
        --benchmark results/lifecycle_benchmark results/lifecycle_benchmark/hard_regime \\
        --out results/trend_robustness
"""
from __future__ import annotations

import argparse
import itertools
import json
import math
from collections import Counter
from functools import lru_cache
from pathlib import Path

CLASSES = ["transient", "emerging", "decaying", "stable", "intermittent"]


def mk_s(y) -> int:
    return sum((y[j] > y[i]) - (y[j] < y[i]) for i in range(len(y)) for j in range(i + 1, len(y)))


@lru_cache(maxsize=None)
def _perm_s(values: tuple) -> tuple:
    return tuple(mk_s(p) for p in itertools.permutations(values))


def mk_test(y, exact_max_n: int = 8):
    """Two-sided Mann-Kendall test; returns (S, p)."""
    y = [round(float(v), 12) for v in y]
    n = len(y)
    s = mk_s(y)
    if n < 3 or len(set(y)) == 1:
        return s, 1.0
    if n <= exact_max_n:
        dist = _perm_s(tuple(sorted(y)))
        p = sum(1 for v in dist if abs(v) >= abs(s)) / len(dist)
        return s, p
    ties = Counter(y).values()
    var = (n * (n - 1) * (2 * n + 5) - sum(t * (t - 1) * (2 * t + 5) for t in ties)) / 18
    z = 0.0 if s == 0 else (s - math.copysign(1, s)) / math.sqrt(var)
    return s, math.erfc(abs(z) / math.sqrt(2))


def sen_slope(y) -> float:
    sl = sorted((y[j] - y[i]) / (j - i) for i in range(len(y)) for j in range(i + 1, len(y)))
    m = len(sl)
    return sl[m // 2] if m % 2 else (sl[m // 2 - 1] + sl[m // 2]) / 2


def rps(y, tau):
    return sum(1 for v in y if v >= tau) / len(y)


def classify(conf, tau, eps, alpha, mode):
    n = len(conf)
    r = rps(conf, tau)
    if r < 0.20:
        return "transient"
    if mode == "drift":
        d = (conf[-1] - conf[0]) / (n - 1)
        trend = 1 if d > eps else -1 if d < -eps else 0
    else:
        s, p = mk_test(conf)
        trend = (1 if s > 0 else -1) if (p < alpha and s != 0) else 0
        if mode == "mk_sen" and trend and abs(sen_slope(conf)) <= eps:
            trend = 0
    if trend > 0:
        return "emerging"
    if trend < 0:
        return "decaying"
    return "stable" if r >= 0.50 else "intermittent"


def crosstab(a, b):
    t = {x: {y: 0 for y in CLASSES} for x in CLASSES}
    for x, y in zip(a, b):
        t[x][y] += 1
    return t


def wikidata(args):
    rules = json.loads(Path(args.rules).read_text())["rules"]
    tests = {}
    if args.drift_tests:
        tests = {r["rule_key"]: r for r in json.loads(Path(args.drift_tests).read_text())["rules"]}
    rows = []
    for r in rules:
        c = [float(v) for v in r["confidence_series"]]
        s, p = mk_test(c)
        row = {"rule_key": r["rule_key"], "tsarm": r["lifecycle"],
               "drift_recomputed": classify(c, args.tau, args.epsilon, args.alpha, "drift"),
               "mk": classify(c, args.tau, args.epsilon, args.alpha, "mk"),
               "mk_sen": classify(c, args.tau, args.epsilon, args.alpha, "mk_sen"),
               "mk_s": s, "mk_p": p, "sen_slope": sen_slope(c),
               "drift": (c[-1] - c[0]) / (len(c) - 1), "rps": rps(c, args.tau)}
        t = tests.get(r["rule_key"])
        if t:
            row["drift_claim"] = t.get("drift_claim")
            row["drift_significant"] = t.get("drift_significant")
        rows.append(row)
    n = len(rows)
    out = {"n_rules": n, "n_windows": len(rules[0]["confidence_series"]),
           "recomputed_equals_reported": sum(r["drift_recomputed"] == r["tsarm"] for r in rows)}
    for mode in ("mk", "mk_sen"):
        same = sum(r[mode] == r["tsarm"] for r in rows)
        nt = [r for r in rows if r["tsarm"] != "transient"]
        trend_t = [r for r in nt if r["tsarm"] in ("emerging", "decaying")]
        out[mode] = {
            "same_class": same, "same_share": same / n, "changed": n - same,
            "crosstab_tsarm_rows": crosstab([r["tsarm"] for r in rows], [r[mode] for r in rows]),
            "class_counts": Counter(r[mode] for r in rows),
            "tsarm_trend_rules": len(trend_t),
            "tsarm_trend_kept_by_mk": sum(r[mode] == r["tsarm"] for r in trend_t),
            "mk_trend_rules": sum(r[mode] in ("emerging", "decaying") for r in rows),
            "mk_trend_not_tsarm_trend": sum(r[mode] in ("emerging", "decaying") and r["tsarm"] not in ("emerging", "decaying") for r in rows),
        }
        if tests:
            conf = [r for r in rows if r.get("drift_claim") in ("emerging", "decaying") and r.get("drift_significant")]
            unconf = [r for r in rows if r.get("drift_claim") in ("emerging", "decaying") and r.get("drift_significant") is False]
            out[mode]["tsarm_trend_confirmed_by_test"] = len(conf)
            out[mode]["of_those_kept_by_mk"] = sum(r[mode] == r["tsarm"] for r in conf)
            out[mode]["tsarm_trend_not_confirmed"] = len(unconf)
            out[mode]["of_those_kept_by_mk_unconfirmed"] = sum(r[mode] == r["tsarm"] for r in unconf)
    out["min_attainable_p_exact"] = {k: min(mk_test(list(range(k)))[1], 1.0) for k in range(4, 9)}
    return out, rows


def benchmark(args):
    res = {}
    for d in args.benchmark or []:
        d = Path(d)
        by_n = {}
        for f in sorted(d.glob("config_n*_s*.json")):
            j = json.loads(f.read_text())
            tau, eps = j["thresholds"]["tau"], j["thresholds"]["epsilon"]
            n = j["config"]["n_snapshots"]
            acc = by_n.setdefault(n, Counter())
            for r in j["rules"]:
                if not r.get("pred_tsarm") or r.get("observed_conf") is None:
                    continue
                c = [float(v) for v in r["observed_conf"]]
                acc["found"] += 1
                acc["tsarm_correct"] += r["pred_tsarm"] == r["true_class"]
                acc["drift_recomputed_correct"] += classify(c, tau, eps, args.alpha, "drift") == r["true_class"]
                acc["mk_correct"] += classify(c, tau, eps, args.alpha, "mk") == r["true_class"]
                acc["mk_sen_correct"] += classify(c, tau, eps, args.alpha, "mk_sen") == r["true_class"]
                if r["true_class"] in ("emerging", "decaying"):
                    acc["true_trend"] += 1
                    acc["tsarm_trend_correct"] += r["pred_tsarm"] == r["true_class"]
                    acc["mk_trend_correct"] += classify(c, tau, eps, args.alpha, "mk") == r["true_class"]
                    acc["mk_sen_trend_correct"] += classify(c, tau, eps, args.alpha, "mk_sen") == r["true_class"]
        res[d.name] = {str(n): dict(v) for n, v in sorted(by_n.items())}
    return res


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rules", required=True)
    ap.add_argument("--drift-tests")
    ap.add_argument("--benchmark", nargs="*")
    ap.add_argument("--tau", type=float, default=0.70)
    ap.add_argument("--epsilon", type=float, default=0.05)
    ap.add_argument("--alpha", type=float, default=0.05)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    wd, rows = wikidata(args)
    bench = benchmark(args)
    summary = {"params": {k: str(v) for k, v in vars(args).items()}, "wikidata": wd, "benchmark": bench}
    (args.out / "trend_robustness.json").write_text(json.dumps(summary, indent=2, default=dict))
    with open(args.out / "trend_robustness_rules.json", "w") as fh:
        json.dump(rows, fh, indent=1)
    print(json.dumps({k: v for k, v in wd.items() if k not in ("mk", "mk_sen")}, indent=1))
    for m in ("mk", "mk_sen"):
        print(m, json.dumps({k: v for k, v in wd[m].items() if k != "crosstab_tsarm_rows"}, default=dict))
    print(json.dumps(bench, indent=1))


if __name__ == "__main__":
    main()
