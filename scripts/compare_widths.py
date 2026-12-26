#!/usr/bin/env python3
"""Sensitivity of TSARM's output to the window width.

Compares TSARM exports of the same snapshots mined with different window
widths (``run_wikidata_temporal.py --width``): the number of rules and their
lifecycle classes per width, the overlap of each rule set with that of the
reference width, the agreement of the classes on the shared rules, and the
outcome of the drift tests (:mod:`src.metrics.significance`) per width. ::

    python3 scripts/compare_widths.py --reference 2 \\
        --reports 1=results/width/w1.json 2=results/width/w2.json 3=results/width/w3.json \\
        --out results/window_width/compare_s001.json
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.metrics.significance import add_drift_significance, summarise  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--reports", nargs="+", required=True, help="WIDTH=path pairs")
    ap.add_argument("--reference", required=True, help="width whose rules are the reference")
    ap.add_argument("--epsilon", type=float, default=0.05)
    ap.add_argument("--alpha", type=float, default=0.05)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()

    runs = {}
    for item in args.reports:
        w, path = item.split("=", 1)
        rep = json.loads(Path(path).read_text())
        rules = rep["rules"]
        n = len(rules[0]["window_series"]) if rules else 0
        tested = add_drift_significance(rules, n_windows=n, epsilon=args.epsilon, alpha=args.alpha) \
            if rules and "rule_count_series" in rules[0] else None
        runs[w] = {"path": path, "n_windows": n, "rules": {r["rule_key"]: r for r in (tested or rules)},
                   "tested": tested is not None, "timings_s": rep["params"].get("timings_s")}
    ref = runs[args.reference]["rules"]
    out = {"params": vars(args) | {"out": str(args.out)}, "widths": {}}
    for w, run in runs.items():
        rules = run["rules"]
        shared = set(rules) & set(ref)
        same = sum(1 for k in shared if rules[k]["lifecycle"] == ref[k]["lifecycle"])
        trans = Counter(f"{ref[k]['lifecycle']}->{rules[k]['lifecycle']}" for k in shared
                        if rules[k]["lifecycle"] != ref[k]["lifecycle"])
        rec = {
            "n_windows": run["n_windows"], "n_rules": len(rules),
            "classes": dict(Counter(r["lifecycle"] for r in rules.values())),
            "shared_with_reference": len(shared),
            "only_here": len(set(rules) - set(ref)), "only_in_reference": len(set(ref) - set(rules)),
            "same_class_on_shared": same,
            "same_class_share": same / len(shared) if shared else None,
            "class_changes_from_reference": dict(trans.most_common()),
            "timings_s": run["timings_s"],
        }
        if run["tested"]:
            rec["drift_tests"] = summarise(list(rules.values()))
        out["widths"][w] = rec
        print(f"width {w}: {rec['n_windows']} windows, {rec['n_rules']} rules {rec['classes']}; shared with "
              f"width {args.reference}: {len(shared)}, same class {same}"
              + (f" ({rec['same_class_share']:.2f})" if shared else ""))
        if run["tested"]:
            print(f"   tests: {rec['drift_tests']}")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(out, indent=1, default=str))
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
