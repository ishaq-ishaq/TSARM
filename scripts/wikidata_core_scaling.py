#!/usr/bin/env python
"""Strong and weak scaling across CPU cores on the real Wikidata series (one machine).

Runs the main Wikidata setting (``run_wikidata_temporal.py --width 1``, default
thresholds) in Spark local mode with ``master = local[p]``:

* **strong**: a fixed entity sample (``--sample``) on every ``p``;
* **weak**: a sample that grows with ``p`` (``--sample-per-core * p``).

Each configuration gets one discarded warm-up run (strong mode: only for the first
``p``, which also warms the page cache) and ``--repeats`` measured runs. The runtime
is the pipeline's own load + mine-and-metrics time (as recorded in the rules JSON,
the same fields as the cluster runs); the wall-clock time of the process is kept
too. Shuffle partitions and driver memory are fixed across ``p``. Every run's rule
set is fingerprinted, so runs of the same sample must give identical rules.

Outputs in ``--out``: ``runs.csv`` (one row per run, appended as runs finish, so an
interrupted sweep can be resumed), ``summary.csv`` and ``summary.json`` (with the
hardware fingerprint), and ``logs/``.

Usage (from the project root)::

    export JAVA_HOME=/opt/homebrew/opt/openjdk@17
    python3 scripts/wikidata_core_scaling.py --mode strong --sample 0.01 --cores 1,2,4,8,15 \\
        --data-dir results/wikidata_azure/snapshots --out results/wikidata_scaling/strong_s001
    python3 scripts/wikidata_core_scaling.py --mode weak --sample-per-core 0.01 --cores 1,2,4,8,15 \\
        --data-dir results/wikidata_azure/snapshots --out results/wikidata_scaling/weak_s001
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.evaluation.scaling import hardware_fingerprint, strong_scaling_table, weak_scaling_table  # noqa: E402

FIELDS = ["mode", "p", "sample", "rep", "warmup", "statements", "load_s", "mine_s", "runtime_s", "wall_s",
          "rules", "rules_md5", "exit"]


def rules_fingerprint(rules) -> str:
    keys = sorted(f"{r['rule_key']}|{r['lifecycle']}" for r in rules)
    return hashlib.md5("\n".join(keys).encode()).hexdigest()


def run_once(args, p: int, sample: float, tag: str) -> dict:
    out = args.out / "tmp" / tag
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    log = args.out / "logs" / f"{tag}.log"
    env = dict(os.environ, TSARM_DRIVER_MEMORY=args.driver_memory, TSARM_SHUFFLE_PARTITIONS=str(args.partitions))
    cmd = [sys.executable, str(ROOT / "scripts" / "run_wikidata_temporal.py"), "--data-dir", str(args.data_dir),
           "--width", "1", "--sample", str(sample), "--master", f"local[{p}]", "--out", str(out), "--tag", tag]
    if args.input_partitions:
        cmd += ["--input-partitions", str(args.input_partitions)]
    t0 = time.perf_counter()
    with open(log, "w") as fh:
        rc = subprocess.run(cmd, stdout=fh, stderr=subprocess.STDOUT, env=env, cwd=ROOT,
                            timeout=args.timeout_h * 3600).returncode
    wall = time.perf_counter() - t0
    row = {"p": p, "sample": sample, "wall_s": round(wall, 3), "exit": rc}
    found = list(out.glob("wikidata_temporal_rules_*.json"))
    if rc == 0 and found:
        d = json.loads(found[0].read_text())
        tm = d["params"]["timings_s"]
        row.update(statements=sum(d["params"]["statements_per_snapshot"].values()),
                   load_s=round(tm["load_s"], 3), mine_s=round(tm["mine_and_metrics_s"], 3),
                   runtime_s=round(tm["load_s"] + tm["mine_and_metrics_s"], 3),
                   rules=len(d["rules"]), rules_md5=rules_fingerprint(d["rules"]))
        keep = args.out / "rules" / found[0].name
        if not keep.exists():
            keep.parent.mkdir(exist_ok=True)
            shutil.copy(found[0], keep)
    shutil.rmtree(out, ignore_errors=True)
    return row


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["strong", "weak"], required=True)
    ap.add_argument("--cores", default="1,2,4,8,15")
    ap.add_argument("--sample", type=float, default=0.01, help="strong: fixed entity sample")
    ap.add_argument("--sample-per-core", type=float, default=0.01, help="weak: sample per core")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--data-dir", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--driver-memory", default="14g")
    ap.add_argument("--partitions", type=int, default=32)
    ap.add_argument("--input-partitions", type=int, default=0,
                    help="pass --input-partitions to the run (0 = off); avoids caching each snapshot as one partition")
    ap.add_argument("--timeout-h", type=float, default=6.0)
    args = ap.parse_args()
    args.out = args.out.resolve()
    args.data_dir = args.data_dir.resolve()
    (args.out / "logs").mkdir(parents=True, exist_ok=True)
    cores = [int(c) for c in args.cores.split(",")]
    runs_csv = args.out / "runs.csv"
    done = set()
    if runs_csv.exists():
        with open(runs_csv) as fh:
            done = {(int(r["p"]), int(r["rep"]), r["warmup"]) for r in csv.DictReader(fh)}
    else:
        with open(runs_csv, "w", newline="") as fh:
            csv.DictWriter(fh, FIELDS).writeheader()

    for i, p in enumerate(cores):
        sample = args.sample if args.mode == "strong" else round(args.sample_per_core * p, 6)
        warm = (i == 0) if args.mode == "strong" else True
        plan = ([(0, "yes")] if warm else []) + [(r, "no") for r in range(1, args.repeats + 1)]
        for rep, w in plan:
            if (p, rep, w) in done:
                continue
            tag = f"{args.mode}_p{p}_s{sample}_r{rep}{'w' if w == 'yes' else ''}"
            print(f"[{time.strftime('%H:%M:%S')}] {tag}", flush=True)
            row = run_once(args, p, sample, tag)
            row.update(mode=args.mode, rep=rep, warmup=w)
            with open(runs_csv, "a", newline="") as fh:
                csv.DictWriter(fh, FIELDS).writerow(row)
            print(f"    exit {row['exit']} runtime {row.get('runtime_s')} wall {row['wall_s']} rules {row.get('rules')}",
                  flush=True)
            if row["exit"] != 0:
                print(f"    run failed; no further runs at p={p}", flush=True)
                break

    with open(runs_csv) as fh:
        rows = [r for r in csv.DictReader(fh) if r["warmup"] == "no" and r["exit"] == "0"]
    by_p, th_p = {}, {}
    for r in rows:
        by_p.setdefault(int(r["p"]), []).append(float(r["runtime_s"]))
        th_p.setdefault(int(r["p"]), []).append(float(r["statements"]) / float(r["runtime_s"]))
    table = strong_scaling_table(by_p) if args.mode == "strong" else weak_scaling_table(th_p)
    if table:
        with open(args.out / "summary.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, list(table[0]))
            w.writeheader()
            w.writerows(table)
    md5s = {}
    for r in rows:
        md5s.setdefault(r["sample"], set()).add(r["rules_md5"])
    summary = {"mode": args.mode, "cores": cores, "repeats": args.repeats, "sample": args.sample,
               "sample_per_core": args.sample_per_core, "driver_memory": args.driver_memory,
               "partitions": args.partitions, "input_partitions": args.input_partitions, "table": table,
               "identical_rules_per_sample": {k: len(v) == 1 for k, v in md5s.items()},
               "hardware": hardware_fingerprint()}
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(table, indent=1))


if __name__ == "__main__":
    main()
