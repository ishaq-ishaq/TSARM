#!/usr/bin/env python3
"""Statistical tests of the drift claims of a TSARM rule set.

Reads a TSARM export (JSON from ``export_rules``) and tests, for every rule,
the drift claim of its lifecycle class (``src/metrics/significance.py``):
emerging and decaying rules against the band edge ``eps*(n-1)`` (one-sided),
stable and intermittent rules for equivalence (TOST), with Benjamini--Hochberg
adjustment within each family.

The test needs the per-window antecedent and rule counts:

* ``--counts report`` (default): the export carries ``antecedent_count_series``
  and ``rule_count_series`` (every export written since TSARM 1.0.2 does);
* ``--counts wikidata``: the export predates the count series; the rules are
  recounted on the Wikidata class snapshots with the parameters recorded in
  the export (width, step, superclass depth, sample fraction, best rank), and
  the recomputed confidences are checked against the export.

::

    python3 scripts/drift_significance.py --report results/.../tsarm_synthetic_160k.json --tag synthetic_160k
    python3 scripts/drift_significance.py --counts wikidata --data-dir results/wikidata_azure/snapshots \\
        --report results/wikidata_azure/run2/results/wikidata_temporal_rules_az_full.json --tag wikidata_full
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.evaluation.scaling import hardware_fingerprint  # noqa: E402
from src.metrics.significance import add_drift_significance, summarise  # noqa: E402


def recount_wikidata(report: dict, data_dir: Path, master: str):
    """Per-window counts of the report's rules on the Wikidata class snapshots."""
    from src.ingestion.spark_session import get_spark
    from src.ingestion.wikidata import load_snapshots, snapshot_ts_from_name
    from src.mining.arm import recount_candidates
    from src.mining.semantic_items import build_class_transactions, subclass_closure_spark, subclass_edges
    from src.windowing.sliding_window import assign_windows, build_windows, ordered_snapshots

    p = report["params"]
    files = sorted(data_dir.glob("*.tsv.gz"))
    snaps = {f.name[: -len(".tsv.gz")]: (f, snapshot_ts_from_name(f.name[: -len(".tsv.gz")])) for f in files}
    snaps = {k: v for k, v in sorted(snaps.items(), key=lambda kv: kv[1][1]) if k in p["snapshots"]}
    if list(snaps) != list(p["snapshots"]):
        sys.exit(f"snapshots in {data_dir} {list(snaps)} differ from the report's {p['snapshots']}")
    depth = int(p.get("superclass_depth", 1))
    spark = get_spark(app_name="TSARM-drift-significance", master=master)
    try:
        triples = load_snapshots(spark, snaps, best_rank_only=bool(p.get("best_rank_only", True)),
                                 sample_fraction=p.get("sample_fraction"))
        windows = build_windows(ordered_snapshots(triples), width=int(p["width"]), step=int(p["step"]))
        labels = [list(w.snapshots) for w in windows]
        if labels != p["windows"]:
            sys.exit(f"windows {labels} differ from the report's {p['windows']}")
        windowed = assign_windows(spark, triples, width=int(p["width"]), step=int(p["step"]))
        closure = subclass_closure_spark(subclass_edges(windowed), max_depth=depth - 1)
        transactions = build_class_transactions(windowed, include_superclasses=True, closure=closure)
        cand = spark.createDataFrame(
            [(-1, r["rule_key"], r["antecedent"], r["consequent"]) for r in report["rules"]],
            "window_id int, rule_key string, antecedent array<string>, consequent array<string>",
        )
        rows = recount_candidates(transactions, cand, range(len(windows))).orderBy("rule_key", "window_id").collect()
    finally:
        spark.stop()
    counts = {}
    for r in rows:
        c = counts.setdefault(r["rule_key"], {"n_transactions": [], "antecedent_count": [],
                                              "rule_count": [], "confidence": []})
        for f in c:
            c[f].append(r[f])
    return counts


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--report", type=Path, required=True)
    ap.add_argument("--counts", choices=["report", "wikidata"], default="report")
    ap.add_argument("--data-dir", type=Path, help="Wikidata class snapshots (*.tsv.gz) for --counts wikidata")
    ap.add_argument("--epsilon", type=float, help="drift band (default: the report's, else 0.05)")
    ap.add_argument("--alpha", type=float, default=0.05, help="false discovery rate")
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--out", type=Path, default=ROOT / "results" / "drift_significance")
    ap.add_argument("--tag", required=True)
    args = ap.parse_args()

    report = json.loads(args.report.read_text())
    rules = report["rules"]
    n = len(rules[0]["window_series"])
    eps = args.epsilon if args.epsilon is not None else float(report["params"].get("epsilon", 0.05))
    t0 = time.perf_counter()
    check = None
    if args.counts == "wikidata":
        if not args.data_dir:
            sys.exit("--counts wikidata needs --data-dir")
        counts = recount_wikidata(report, args.data_dir, args.master)
        worst = 0.0
        for r in rules:
            c = counts[r["rule_key"]]
            worst = max(worst, max(abs(a - b) for a, b in zip(c["confidence"], r["confidence_series"])))
            r["antecedent_count_series"] = c["antecedent_count"]
            r["rule_count_series"] = c["rule_count"]
            r["n_transactions_series"] = c["n_transactions"]
        check = {"n_rules": len(rules), "max_abs_conf_diff_vs_report": worst}
        print(f"recount check: {len(rules)} rules, max |confidence difference| vs report = {worst:.2e}")
    else:
        missing = [r["rule_key"] for r in rules if "rule_count_series" not in r]
        if missing:
            sys.exit(f"{len(missing)} rules lack count series; re-run the driver or use --counts wikidata")
        worst = 0.0
        for r in rules:  # the counts must reproduce the exported confidences
            for a, k, c in zip(r["antecedent_count_series"], r["rule_count_series"], r["confidence_series"]):
                worst = max(worst, abs((k / a if a else 0.0) - c))
        check = {"n_rules": len(rules), "max_abs_conf_diff_vs_counts": worst}
    elapsed = time.perf_counter() - t0

    tested = add_drift_significance(rules, n_windows=n, epsilon=eps, alpha=args.alpha)
    summary = summarise(tested)
    total = {"rules": len(tested),
             "trend_claims": sum(1 for r in tested if r["drift_claim"] in ("emerging", "decaying")),
             "no_trend_claims": sum(1 for r in tested if r["drift_claim"] == "no_trend")}
    for fam, claims in (("trend", ("emerging", "decaying")), ("no_trend", ("no_trend",))):
        rs = [r for r in tested if r["drift_claim"] in claims]
        total[f"{fam}_testable"] = sum(1 for r in rs if r["drift_testable"])
        total[f"{fam}_significant"] = sum(1 for r in rs if r["drift_significant"])
        total[f"{fam}_not_testable"] = sum(1 for r in rs if not r["drift_testable"])
    print(f"{args.tag}: n = {n} windows, eps = {eps}, alpha = {args.alpha}")
    for cls, s in summary.items():
        print(f"  {cls:12s} {s}")
    print(f"  total {total}")

    keep = ("rule_key", "lifecycle", "confidence_drift", "persistence_score", "confidence_series",
            "antecedent_count_series", "rule_count_series", "drift_claim", "drift_testable",
            "drift_p", "drift_q", "drift_ci_low", "drift_ci_high", "drift_significant")
    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / f"drift_significance_{args.tag}.json"
    path.write_text(json.dumps({
        "params": {**{k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()},
                   "n_windows": n, "epsilon": eps, "report_params": report.get("params")},
        "check": check, "recount_s": elapsed if args.counts == "wikidata" else None,
        "summary_by_class": summary, "summary": total,
        "rules": [{k: r.get(k) for k in keep} for r in tested],
        "hardware": hardware_fingerprint(),
    }, indent=1, default=str))
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
