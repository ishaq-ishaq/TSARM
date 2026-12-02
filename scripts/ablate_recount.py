#!/usr/bin/env python
"""Ablation of the exact candidate recount on the Wikidata series.

Runs TSARM's class-item pipeline once and times each stage separately, so that
the cost of the recount can be set against the cost of mining, and computes
the temporal metrics twice from the same mined rules:

* **recount** (TSARM): every candidate is recounted in every window
  (:func:`src.mining.arm.recount_candidates`);
* **no recount** (TSARM minus the recount): the per-window rules of the miner
  are aligned into trajectories and padded with zero where a rule was not
  reported, i.e. what per-window mining with any snapshot miner yields.

The mining and recount stages are repeated ``--repeats`` times after a
discarded warm-up, on transactions materialised once. The output JSON gives
the stage timings, the lifecycle classes under both variants and the
differences in drift and persistence per rule.

    export JAVA_HOME=/opt/homebrew/opt/openjdk@17
    python3 scripts/ablate_recount.py --data-dir results/wikidata_azure/snapshots \
        --sample 0.01 --out results/ablation_recount
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from run_wikidata_temporal import find_snapshots  # noqa: E402

from src.evaluation.scaling import hardware_fingerprint  # noqa: E402
from src.ingestion.spark_session import get_spark  # noqa: E402
from src.ingestion.wikidata import load_snapshots  # noqa: E402
from src.metrics.temporal import DEFAULT_TAU, LIFECYCLE_CLASSES, compute_metrics  # noqa: E402
from src.mining.arm import recount_candidates  # noqa: E402
from src.mining.generalized import mine_generalized  # noqa: E402
from src.mining.semantic_items import (  # noqa: E402
    build_class_transactions,
    drop_taxonomic_rules,
    subclass_closure_spark,
    subclass_edges,
)
from src.windowing.sliding_window import assign_windows, build_windows, ordered_snapshots  # noqa: E402


def _collect(metrics):
    cols = ["rule_key", "lifecycle", "confidence_drift", "persistence_score", "confidence_series"]
    return {r["rule_key"]: r.asDict() for r in metrics.select(*cols).collect()}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--data-dir", type=Path, required=True)
    ap.add_argument("--sample", type=float, default=0.01)
    ap.add_argument("--width", type=int, default=2)
    ap.add_argument("--step", type=int, default=1)
    ap.add_argument("--min-support", type=float, default=0.01)
    ap.add_argument("--min-confidence", type=float, default=0.5)
    ap.add_argument("--tau", type=float, default=DEFAULT_TAU)
    ap.add_argument("--superclass-depth", type=int, default=1)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--out", type=Path, default=ROOT / "results" / "ablation_recount")
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    snapshots = find_snapshots(args.data_dir.resolve())
    spark = get_spark(app_name="TSARM-ablate-recount", master=args.master)
    t = {}
    try:
        t0 = time.perf_counter()
        triples = load_snapshots(spark, snapshots, best_rank_only=True, sample_fraction=args.sample).cache()
        n_statements = triples.count()
        t["load_s"] = time.perf_counter() - t0
        print(f"Loaded {n_statements:,} statements in {t['load_s']:.1f}s", flush=True)

        t1 = time.perf_counter()
        windows = build_windows(ordered_snapshots(triples), width=args.width, step=args.step)
        window_ids = list(range(len(windows)))
        windowed = assign_windows(spark, triples, width=args.width, step=args.step)
        closure = subclass_closure_spark(subclass_edges(windowed), max_depth=args.superclass_depth - 1)
        closure = closure.localCheckpoint()
        transactions = build_class_transactions(windowed, include_superclasses=True, closure=closure).localCheckpoint()
        n_tx = transactions.count()
        t["items_s"] = time.perf_counter() - t1
        print(f"{n_tx:,} transactions over {len(windows)} windows in {t['items_s']:.1f}s", flush=True)

        mine_s, recount_s, pad_metrics_s, rc_metrics_s = [], [], [], []
        for rep in range(args.repeats + 1):  # rep 0 = warm-up, discarded
            a = time.perf_counter()
            _, rules = mine_generalized(transactions, args.min_support, args.min_confidence, max_len=3, closure=closure)
            rules = drop_taxonomic_rules(rules, closure).localCheckpoint()
            n_emitted = rules.count()
            b = time.perf_counter()
            padded = compute_metrics(rules, n_windows=len(windows), tau=args.tau)
            pad = _collect(padded)
            c = time.perf_counter()
            candidates = recount_candidates(transactions, rules, window_ids).localCheckpoint()
            candidates.count()
            d = time.perf_counter()
            exact = _collect(compute_metrics(candidates, n_windows=len(windows), tau=args.tau))
            e = time.perf_counter()
            label = "warm-up" if rep == 0 else f"run {rep}"
            print(f"[{label}] mine {b - a:.1f}s ({n_emitted} rule-window rows, {len(pad)} rules) | "
                  f"metrics padded {c - b:.1f}s | recount {d - c:.1f}s | metrics exact {e - d:.1f}s", flush=True)
            if rep > 0:
                mine_s.append(b - a)
                pad_metrics_s.append(c - b)
                recount_s.append(d - c)
                rc_metrics_s.append(e - d)
            rules.unpersist()
            candidates.unpersist()

        def stat(xs):
            return {"runs": xs, "mean": statistics.mean(xs), "sd": statistics.stdev(xs) if len(xs) > 1 else 0.0}

        t.update({"mine_s": stat(mine_s), "metrics_padded_s": stat(pad_metrics_s),
                  "recount_s": stat(recount_s), "metrics_exact_s": stat(rc_metrics_s)})

        keys = sorted(exact)
        changed = [k for k in keys if pad[k]["lifecycle"] != exact[k]["lifecycle"]]
        transitions = Counter((pad[k]["lifecycle"], exact[k]["lifecycle"]) for k in changed)
        d_drift = [abs(pad[k]["confidence_drift"] - exact[k]["confidence_drift"]) for k in keys]
        d_rps = [abs(pad[k]["persistence_score"] - exact[k]["persistence_score"]) for k in keys]
        n_padded_windows = sum(
            sum(1 for pc, ec in zip(pad[k]["confidence_series"], exact[k]["confidence_series"]) if pc == 0 and ec > 0)
            for k in keys)
        summary = {
            "n_rules": len(keys),
            "classes_recount": dict(Counter(exact[k]["lifecycle"] for k in keys)),
            "classes_padded": dict(Counter(pad[k]["lifecycle"] for k in keys)),
            "n_class_changed": len(changed),
            "class_transitions_padded_to_recount": {f"{a}->{b}": n for (a, b), n in transitions.items()},
            "n_drift_differs": sum(1 for x in d_drift if x > 1e-12),
            "max_abs_drift_diff": max(d_drift),
            "mean_abs_drift_diff": statistics.mean(d_drift),
            "n_rps_differs": sum(1 for x in d_rps if x > 1e-12),
            "n_rule_windows_padded_with_zero_but_conf_positive": n_padded_windows,
            "n_rule_windows_total": len(keys) * len(windows),
        }
        print(json.dumps(summary, indent=2))
        print(json.dumps({k: (v["mean"] if isinstance(v, dict) else v) for k, v in t.items()}, indent=2))
        tag = "s" + str(args.sample).replace(".", "") if args.sample else "full"  # 0.001 -> s0001, 0.01 -> s001
        out = args.out / f"ablation_recount_wikidata_{tag}.json"
        out.write_text(json.dumps({
            "params": {**{k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()},
                       "snapshots": list(snapshots), "windows": [list(w.snapshots) for w in windows],
                       "n_statements": n_statements, "n_transactions": n_tx},
            "timings_s": t, "summary": summary,
            "per_rule": {k: {"padded": pad[k], "recount": exact[k]} for k in keys},
            "hardware": hardware_fingerprint(),
        }, indent=1, default=str))
        print(f"Wrote {out}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
