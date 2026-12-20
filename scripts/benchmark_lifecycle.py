#!/usr/bin/env python3
"""Ground-truth lifecycle benchmark: TSARM vs per-window mining vs gRosSo.

For every configuration (number of snapshots x seed) this driver

1. plants rules with known confidence trajectories in synthetic snapshots
   (:mod:`src.evaluation.lifecycle_benchmark`) and writes them as N-Triples;
2. runs TSARM (fact items, one window per snapshot) and computes the lifecycle
   class of every rule twice from the same mining run:

   * ``tsarm``: exact recount of every candidate in every window;
   * ``padded``: the per-window rules aligned and padded with zero where a rule
     was not reported, i.e. what a snapshot miner run once per window yields
     (AMIE+, RDFRules, AnyBURL report exact per-window confidences for the
     rules they find; Proposition 5 of the paper);
   * ``tsarm_test``: ``tsarm`` with the drift tests of
     :mod:`src.metrics.significance`: an emerging or decaying class is kept
     only when its drift claim is significant (BH, ``--alpha``); otherwise the
     rule is classified as if its drift lay in the band (stable or
     intermittent by persistence);
3. runs gRosSo's EP, DP and SP modes on the same per-window transactions
   (``theta`` = minimum support) and maps EP/DP/SP to emerging/decaying/stable;
4. scores every method against the true class of each planted rule.

The snapshot files are deleted after each configuration (they are regenerated
exactly from the configuration); their md5 sums are recorded. ::

    python3 scripts/benchmark_lifecycle.py --snapshots 4 7 10 --seeds 1 2 3 4 5 \\
        --out results/lifecycle_benchmark
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shlex
import shutil
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from grosso_compare import CLASSPATH, read_patterns, write_windows  # noqa: E402
from per_snapshot_baselines import snapshot_files, windows_of  # noqa: E402
from run_nt_temporal import snapshots_from_files  # noqa: E402

from src.evaluation.adapters import _run_with_wall_timeout  # noqa: E402
from src.evaluation.lifecycle_benchmark import (  # noqa: E402
    LIFECYCLE,
    BenchConfig,
    classify,
    config_dict,
    plant,
    scores,
    write_snapshots,
)
from src.evaluation.scaling import hardware_fingerprint  # noqa: E402
from src.metrics.significance import add_drift_significance  # noqa: E402

GROSSO_CLASS = {"EP": "emerging", "DP": "decaying", "SP": "stable"}
METHODS = ("tsarm", "tsarm_test", "padded", "grosso")


def md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_tsarm(spark, paths, n, args):
    from src.ingestion.ingest import ingest_snapshots
    from src.metrics.temporal import compute_metrics
    from src.mining.arm import mine_temporal
    from src.windowing.sliding_window import assign_windows

    t0 = time.perf_counter()
    snaps = snapshots_from_files([str(p) for p in paths])
    triples = ingest_snapshots(spark, snaps).cache()
    windowed = assign_windows(spark, triples, width=1, step=1)
    _, rules, candidates = mine_temporal(windowed, range(n), min_support=args.min_support,
                                         min_confidence=args.min_confidence, item_mode="fact")
    rules = rules.cache()
    exact = [r.asDict() for r in compute_metrics(candidates, n_windows=n, tau=args.tau).collect()]
    t_exact = time.perf_counter() - t0
    padded = {r["rule_key"]: r.asDict() for r in compute_metrics(rules, n_windows=n, tau=args.tau).collect()}
    triples.unpersist()
    rules.unpersist()
    exact = add_drift_significance(exact, n_windows=n, epsilon=args.epsilon, alpha=args.alpha)
    return {r["rule_key"]: r for r in exact}, padded, t_exact


def run_grosso(cfg_dir: Path, planted, n, args):
    java = str(Path(os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")) / "bin" / "java")
    snaps = snapshot_files(cfg_dir / "nt")
    wins = windows_of(snaps, 1)
    work = cfg_dir / "grosso"
    work.mkdir(parents=True, exist_ok=True)
    paths, ids, _ = write_windows(snaps, wins, work)
    found, runtime = {}, 0.0
    for mode in ("EP", "DP", "SP"):
        param = args.grosso_alpha if mode == "SP" else args.grosso_epsilon
        outp = work / f"{mode}.txt"
        cmd = (f"{shlex.quote(java)} -Xmx8g -cp {shlex.quote(CLASSPATH)} GrossoRun {mode} {args.grosso_delta} "
               f"{param} {args.min_support} {shlex.quote(str(outp))} " + " ".join(shlex.quote(str(p)) for p in paths))
        t = time.perf_counter()
        proc = _run_with_wall_timeout(cmd, 3600)
        runtime += time.perf_counter() - t
        if proc is None or proc.returncode != 0:
            raise RuntimeError(f"gRosSo {mode} failed: {None if proc is None else proc.stderr[-400:]}")
        found[mode] = read_patterns(outp, n)
    pred = {}
    for p in planted:
        z = frozenset(ids.get(i, -1) for i in (p.antecedent, p.consequent))
        modes = [m for m in ("EP", "DP", "SP") if z in found[m]]
        pred[p.rule_key] = GROSSO_CLASS[modes[0]] if len(modes) == 1 else (None if not modes else "+".join(modes))
    return pred, runtime


def with_test(row):
    """Lifecycle with non-significant trend claims moved into the drift band."""
    cls = row["lifecycle"]
    if cls in ("emerging", "decaying") and not row.get("drift_significant"):
        return "stable" if row["persistence_score"] >= 0.5 else "intermittent"
    return cls


def run_config(spark, cfg: BenchConfig, args):
    cfg_dir = args.work / cfg.tag
    if cfg_dir.exists():
        shutil.rmtree(cfg_dir)
    t0 = time.perf_counter()
    planted = plant(cfg)
    paths = write_snapshots(cfg, planted, cfg_dir / "nt")
    gen_s = time.perf_counter() - t0
    sums = {p.name: md5(p) for p in paths}
    n = cfg.n_snapshots
    exact, padded, tsarm_s = run_tsarm(spark, paths, n, args)
    grosso, grosso_s = run_grosso(cfg_dir, planted, n, args)

    truth = {p.rule_key: p.true_class for p in planted}
    preds = {m: {} for m in METHODS}
    records = []
    for p in planted:
        k = p.rule_key
        e, d = exact.get(k), padded.get(k)
        preds["tsarm"][k] = e["lifecycle"] if e else None
        preds["tsarm_test"][k] = with_test(e) if e else None
        preds["padded"][k] = d["lifecycle"] if d else None
        preds["grosso"][k] = grosso.get(k)
        sup = e["support_series"] if e else None
        reported = e["emitted_series"] if e else [False] * n
        true_drift = (p.conf[-1] - p.conf[0]) / (n - 1)
        records.append({
            "rule_key": k, "true_class": p.true_class, "shape": p.shape, "size": p.size,
            "conf": p.conf, "observed_conf": p.observed_conf,
            "observed_class": classify(p.observed_conf, cfg.tau, cfg.epsilon),
            "reported_windows": sum(bool(x) for x in reported),
            "crosses_threshold": 0 < sum(bool(x) for x in reported) < n,
            "true_drift": true_drift,
            "tsarm_drift": e["confidence_drift"] if e else None,
            "padded_drift": d["confidence_drift"] if d else None,
            "drift_p": e.get("drift_p") if e else None, "drift_q": e.get("drift_q") if e else None,
            "drift_testable": e.get("drift_testable") if e else None,
            "support_series": sup,
            **{f"pred_{m}": preds[m][k] for m in METHODS},
        })
    result = {
        "config": config_dict(cfg),
        "thresholds": {"min_support": args.min_support, "min_confidence": args.min_confidence,
                       "tau": args.tau, "epsilon": args.epsilon, "alpha": args.alpha,
                       "grosso": {"delta": args.grosso_delta, "epsilon": args.grosso_epsilon,
                                  "alpha": args.grosso_alpha}},
        "timings_s": {"generate": gen_s, "tsarm": tsarm_s, "grosso": grosso_s},
        "n_candidate_rules": len(exact),
        "snapshot_md5": sums,
        "scores": {m: scores(truth, preds[m]) for m in METHODS},
        "rules": records,
    }
    if not args.keep_data:
        shutil.rmtree(cfg_dir)
    return result


def aggregate(results):
    """Pool the planted rules of all configurations and score each method, overall and by group."""
    rows = [r for res in results for r in res["rules"]]

    def score_rows(rs):
        truth = {i: r["true_class"] for i, r in enumerate(rs)}
        return {m: scores(truth, {i: r[f"pred_{m}"] for i, r in enumerate(rs)}) for m in METHODS}

    groups = {
        "all": rows,
        **{f"n={n}": [r for res in results if res["config"]["n_snapshots"] == n for r in res["rules"]]
           for n in sorted({res["config"]["n_snapshots"] for res in results})},
        "crosses_threshold": [r for r in rows if r["crosses_threshold"]],
        "reported_every_window": [r for r in rows if r["reported_windows"] == len(r["conf"])],
        "small (<500 entities)": [r for r in rows if min(r["size"]) < 500],
        "large (>=500 entities)": [r for r in rows if min(r["size"]) >= 500],
    }
    out = {g: {"n_rules": len(rs), "scores": score_rows(rs)} for g, rs in groups.items() if rs}

    def mae(key, rs):
        xs = [abs(r[key] - r["true_drift"]) for r in rs if r[key] is not None]
        return (sum(xs) / len(xs), len(xs)) if xs else (None, 0)

    both = [r for r in rows if r["tsarm_drift"] is not None and r["padded_drift"] is not None]
    out["drift_abs_error"] = {
        "tsarm": mae("tsarm_drift", both), "padded": mae("padded_drift", both),
        "tsarm_crossing": mae("tsarm_drift", [r for r in both if r["crosses_threshold"]]),
        "padded_crossing": mae("padded_drift", [r for r in both if r["crosses_threshold"]]),
        "n_rules": len(both),
    }
    trend = [r for r in rows if r["pred_tsarm"] in ("emerging", "decaying")]
    out["trend_claims"] = {
        "tsarm": {"claims": len(trend), "correct": sum(r["pred_tsarm"] == r["true_class"] for r in trend)},
        "tsarm_test": {
            "claims": sum(r["pred_tsarm_test"] in ("emerging", "decaying") for r in rows),
            "correct": sum(r["pred_tsarm_test"] in ("emerging", "decaying") and r["pred_tsarm_test"] == r["true_class"]
                           for r in rows)},
        "padded": {"claims": sum(r["pred_padded"] in ("emerging", "decaying") for r in rows),
                   "correct": sum(r["pred_padded"] in ("emerging", "decaying") and r["pred_padded"] == r["true_class"]
                                  for r in rows)},
        "grosso": {"claims": sum(r["pred_grosso"] in ("emerging", "decaying") for r in rows),
                   "correct": sum(r["pred_grosso"] in ("emerging", "decaying") and r["pred_grosso"] == r["true_class"]
                                  for r in rows)},
    }
    out["confusion"] = {m: {t: dict(Counter(str(r[f"pred_{m}"]) for r in rows if r["true_class"] == t))
                            for t in LIFECYCLE} for m in METHODS}
    out["observed_equals_true"] = sum(r["observed_class"] == r["true_class"] for r in rows) / len(rows)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--snapshots", type=int, nargs="+", default=[4, 7, 10])
    ap.add_argument("--seeds", type=int, nargs="+", default=[1, 2, 3, 4, 5])
    ap.add_argument("--rules-per-class", type=int, default=20)
    ap.add_argument("--entities", type=int, default=200_000)
    ap.add_argument("--size-min", type=float, default=0.001, help="planted class size, fraction of entities")
    ap.add_argument("--size-max", type=float, default=0.015)
    ap.add_argument("--value-margin", type=float, default=0.08, help="min distance of true confidences from tau")
    ap.add_argument("--drift-margin", type=float, default=0.05, help="min distance of the true net change from the band edge")
    ap.add_argument("--min-support", type=float, default=0.001)
    ap.add_argument("--min-confidence", type=float, default=0.3)
    ap.add_argument("--tau", type=float, default=0.70)
    ap.add_argument("--epsilon", type=float, default=0.05)
    ap.add_argument("--alpha", type=float, default=0.05)
    ap.add_argument("--grosso-delta", type=float, default=0.1)
    ap.add_argument("--grosso-epsilon", type=float, default=0.01)
    ap.add_argument("--grosso-alpha", type=float, default=0.1)
    ap.add_argument("--work", type=Path, default=ROOT / "data" / "processed" / "lifecycle_bench")
    ap.add_argument("--keep-data", action="store_true")
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--out", type=Path, default=ROOT / "results" / "lifecycle_benchmark")
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    from src.ingestion.spark_session import get_spark

    spark = get_spark(app_name="TSARM-lifecycle-benchmark", master=args.master)
    results = []
    try:
        for n in args.snapshots:
            for seed in args.seeds:
                cfg = BenchConfig(n_snapshots=n, seed=seed, rules_per_class=args.rules_per_class,
                                  n_entities=args.entities, tau=args.tau, epsilon=args.epsilon,
                                  size_min=args.size_min, size_max=args.size_max,
                                  value_margin=args.value_margin, drift_margin=args.drift_margin)
                res = run_config(spark, cfg, args)
                (args.out / f"config_{cfg.tag}.json").write_text(json.dumps(res, indent=1, default=str))
                s = res["scores"]
                print(f"{cfg.tag}: candidates {res['n_candidate_rules']}, "
                      + ", ".join(f"{m} acc {s[m]['accuracy']:.3f} F1 {s[m]['macro_f1']:.3f}" for m in METHODS)
                      + f" | tsarm {res['timings_s']['tsarm']:.1f}s grosso {res['timings_s']['grosso']:.1f}s",
                      flush=True)
                results.append(res)
    finally:
        spark.stop()
    summary = aggregate(results)
    (args.out / "summary.json").write_text(json.dumps({
        "params": {k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()},
        "hardware": hardware_fingerprint(), "configs": [r["config"]["tag"] for r in results],
        "summary": summary}, indent=1, default=str))
    print(json.dumps({g: {m: round(v["scores"][m]["accuracy"], 3) for m in METHODS}
                      for g, v in summary.items() if isinstance(v, dict) and "scores" in v}, indent=1))
    print(json.dumps({k: summary[k] for k in ("drift_abs_error", "trend_claims", "observed_equals_true")},
                     indent=1, default=str))


if __name__ == "__main__":
    main()
