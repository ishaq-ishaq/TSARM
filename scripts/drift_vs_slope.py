#!/usr/bin/env python
"""Compare the drift of Eq. 3.6 (net change per step) with the least-squares slope.

Reads an exported TSARM rule file (JSON from src.metrics.export), computes for
every rule the ordinary least-squares slope of its confidence series against
the window index, reclassifies the rule with the slope in place of the drift
(same thresholds, Table 3.2 as amended), and reports how many rules change class
and how the two measures relate. No Spark; the input already holds every series.

    python3 scripts/drift_vs_slope.py results/wikidata_azure/run2/results/wikidata_temporal_rules_az_full.json
"""
from __future__ import annotations

import argparse
import json
import statistics
from collections import Counter
from pathlib import Path


def ols_slope(y):
    n = len(y)
    xm, ym = (n - 1) / 2, sum(y) / n
    sxx = sum((i - xm) ** 2 for i in range(n))
    return sum((i - xm) * (v - ym) for i, v in enumerate(y)) / sxx


def classify(trend, rps, eps=0.05, rps_stable=0.50, rps_transient=0.20):
    if rps < rps_transient:
        return "transient"
    if trend > eps:
        return "emerging"
    if trend < -eps:
        return "decaying"
    return "stable" if rps >= rps_stable else "intermittent"


def pearson(a, b):
    ma, mb = statistics.mean(a), statistics.mean(b)
    cov = sum((x - ma) * (y - mb) for x, y in zip(a, b))
    return cov / (sum((x - ma) ** 2 for x in a) * sum((y - mb) ** 2 for y in b)) ** 0.5


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("rules_json", type=Path)
    ap.add_argument("--epsilon", type=float, default=0.05)
    ap.add_argument("--out", type=Path)
    a = ap.parse_args()
    d = json.loads(a.rules_json.read_text())
    rows = []
    for r in d["rules"]:
        c = r["confidence_series"]
        drift = (c[-1] - c[0]) / (len(c) - 1)
        assert abs(drift - r["confidence_drift"]) < 1e-9, r["rule_key"]
        slope = ols_slope(c)
        cls_d = classify(drift, r["persistence_score"], a.epsilon)
        assert cls_d == r["lifecycle"], (r["rule_key"], cls_d, r["lifecycle"])
        rows.append({"rule_key": r["rule_key"], "drift": drift, "slope": slope,
                     "rps": r["persistence_score"], "class_drift": cls_d,
                     "class_slope": classify(slope, r["persistence_score"], a.epsilon),
                     "confidence_series": c})
    changed = [x for x in rows if x["class_drift"] != x["class_slope"]]
    nontransient = [x for x in rows if x["class_drift"] != "transient"]
    sign_disagree = [x for x in rows if (x["drift"] > a.epsilon and x["slope"] < -a.epsilon)
                     or (x["drift"] < -a.epsilon and x["slope"] > a.epsilon)]
    summary = {
        "input": str(a.rules_json), "epsilon": a.epsilon, "n_rules": len(rows),
        "classes_drift": dict(Counter(x["class_drift"] for x in rows)),
        "classes_slope": dict(Counter(x["class_slope"] for x in rows)),
        "n_class_changed": len(changed),
        "n_class_changed_nontransient": sum(1 for x in changed if x["class_drift"] != "transient"),
        "n_nontransient": len(nontransient),
        "transitions_drift_to_slope": dict(Counter(f'{x["class_drift"]}->{x["class_slope"]}' for x in changed)),
        "n_opposite_trend": len(sign_disagree),
        "pearson_drift_slope_all": pearson([x["drift"] for x in rows], [x["slope"] for x in rows]),
        "pearson_drift_slope_nontransient": pearson([x["drift"] for x in nontransient], [x["slope"] for x in nontransient]),
        "examples_changed": [{k: x[k] for k in ("rule_key", "drift", "slope", "rps", "class_drift", "class_slope", "confidence_series")}
                             for x in changed[:12]],
    }
    print(json.dumps({k: v for k, v in summary.items() if k != "examples_changed"}, indent=2))
    for x in changed[:12]:
        print(f'{x["class_drift"]:>12} -> {x["class_slope"]:<12} drift {x["drift"]:+.3f} slope {x["slope"]:+.3f} '
              f'RPS {x["rps"]:.2f} conf {[round(v, 2) for v in x["confidence_series"]]}')
    if a.out:
        a.out.write_text(json.dumps({"summary": summary, "rules": rows}, indent=1))


if __name__ == "__main__":
    main()
