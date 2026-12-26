#!/usr/bin/env python3
"""Measure mined rules per release instead of per window ("mine in windows, measure per release").

A window is the union of its snapshots, so a rule that holds in one release is
reliable in up to ``width`` windows, and its lifecycle class depends on the
window width. Here the windows only propose the candidate rules: the rules of
one or more TSARM exports are recounted exactly in every single release, and
the metrics, classes and drift tests are computed on the release series. A
rule's class is then independent of the width it was mined with, by
construction; only the candidate set still depends on it.

Thresholds are those of the lifecycle table, unchanged: tau, epsilon per
transition between releases, and persistence as a fraction of the releases.

Reported: the classes per export at window and at release level; the overlap of
the candidate sets; the drift tests; a cross-check against a width-1 export
(whose windows are the releases); and the share of rules that keep their class
when one release is left out, which measures the remaining dependence on the
choice of releases. ::

    python3 scripts/release_level.py --data-dir results/wikidata_azure/snapshots --tag s001 \\
        --reports results/window_width/wikidata_temporal_rules_s001_w{1,2,3}.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from drift_significance import recount_wikidata  # noqa: E402

from src.evaluation.lifecycle_benchmark import classify  # noqa: E402
from src.evaluation.scaling import hardware_fingerprint  # noqa: E402
from src.metrics.significance import add_drift_significance, summarise  # noqa: E402

SAME = ("snapshots", "superclass_depth", "best_rank_only", "sample_fraction")


def release_report(reports):
    """A pseudo-report with the union of the rules and one window per release."""
    base = reports[0]["params"]
    for r in reports[1:]:
        for k in SAME:
            if r["params"].get(k) != base.get(k):
                sys.exit(f"reports differ in {k}: {base.get(k)} vs {r['params'].get(k)}")
    rules = {r["rule_key"]: r for rep in reports for r in rep["rules"]}
    params = {**base, "width": 1, "step": 1, "windows": [[s] for s in base["snapshots"]]}
    return {"params": params, "rules": list(rules.values())}


def measure(counts, tau, epsilon):
    """Release-level metrics and class of every rule from its counts."""
    out = []
    for key, c in counts.items():
        s = c["confidence"]
        m = len(s)
        out.append({
            "rule_key": key, "confidence_series": s,
            "antecedent_count_series": c["antecedent_count"], "rule_count_series": c["rule_count"],
            "confidence_drift": (s[-1] - s[0]) / (m - 1),
            "persistence_score": sum(x >= tau for x in s) / m,
            "lifecycle": classify(s, tau, epsilon),
        })
    return out


def leave_one_out(rows, releases, tau, epsilon):
    """Share of rules that keep their class when one release is dropped."""
    out = {}
    for j, name in enumerate(releases):
        same = sum(classify(r["confidence_series"][:j] + r["confidence_series"][j + 1:], tau, epsilon)
                   == r["lifecycle"] for r in rows)
        out[name] = same / len(rows)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--reports", nargs="+", type=Path, required=True)
    ap.add_argument("--data-dir", type=Path, required=True)
    ap.add_argument("--tau", type=float, default=0.70)
    ap.add_argument("--epsilon", type=float, default=0.05)
    ap.add_argument("--alpha", type=float, default=0.05)
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--out", type=Path, default=ROOT / "results" / "release_level")
    ap.add_argument("--tag", required=True)
    args = ap.parse_args()

    reports = [json.loads(p.read_text()) for p in args.reports]
    pseudo = release_report(reports)
    releases = pseudo["params"]["snapshots"]
    t0 = time.perf_counter()
    counts = recount_wikidata(pseudo, args.data_dir, args.master)
    elapsed = time.perf_counter() - t0
    rows = add_drift_significance(measure(counts, args.tau, args.epsilon), len(releases), args.epsilon, args.alpha)
    by_key = {r["rule_key"]: r for r in rows}

    per_report, sets = {}, {}
    for path, rep in zip(args.reports, reports):
        width = str(rep["params"]["width"])
        old = {r["rule_key"]: r for r in rep["rules"]}
        sets[width] = set(old)
        mine = [by_key[k] for k in old]
        rec = {
            "report": str(path), "n_rules": len(old),
            "classes_window": dict(Counter(r["lifecycle"] for r in old.values())),
            "classes_release": dict(Counter(r["lifecycle"] for r in mine)),
            "same_class": sum(by_key[k]["lifecycle"] == r["lifecycle"] for k, r in old.items()),
            "changes_window_to_release": dict(Counter(
                f"{r['lifecycle']}->{by_key[k]['lifecycle']}" for k, r in old.items()
                if by_key[k]["lifecycle"] != r["lifecycle"]).most_common()),
            "drift_tests": summarise(add_drift_significance(mine, len(releases), args.epsilon, args.alpha)),
            "leave_one_release_out": leave_one_out(mine, releases, args.tau, args.epsilon),
        }
        if width == "1":  # its windows are the releases: must be identical
            rec["check_max_abs_conf_diff"] = max(
                abs(a - b) for k, r in old.items()
                for a, b in zip(r["confidence_series"], by_key[k]["confidence_series"]))
        per_report[width] = rec
        print(f"width {width}:", json.dumps(rec, indent=1))
    overlap = {f"{a}&{b}": {"shared": len(sets[a] & sets[b]), "only_" + a: len(sets[a] - sets[b]),
                            "only_" + b: len(sets[b] - sets[a])}
               for a in sets for b in sets if a < b}
    print("candidate overlap", overlap, f"recount {elapsed:.0f}s")
    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / f"release_level_{args.tag}.json"
    path.write_text(json.dumps({
        "params": {**{k: str(v) for k, v in vars(args).items()}, "releases": releases},
        "recount_s": elapsed, "per_width": per_report, "candidate_overlap": overlap,
        "rules": rows, "hardware": hardware_fingerprint()}, indent=1, default=str))
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
