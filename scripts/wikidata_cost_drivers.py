#!/usr/bin/env python
"""Cost drivers of the Wikidata pipeline on one machine: number of snapshots and support threshold.

Runs the main Wikidata setting (``run_wikidata_temporal.py --width 1``) on a fixed entity
sample in Spark local mode and varies one factor at a time:

* **snapshots**: the first k snapshots of the series (k = 2, ..., 7), i.e. k windows of one
  snapshot each, at the default minimum support;
* **support**: the minimum support sigma (e.g. 0.05 ... 0.001) on all seven snapshots.

Each configuration gets one discarded warm-up run and ``--repeats`` measured runs. The runtime
is the pipeline's own load + mine-and-metrics time (as in ``wikidata_core_scaling.py``); the
process wall-clock time is kept too. A configuration whose run fails or exceeds ``--timeout-h``
is recorded and, in the support sweep, stops the sweep (lower thresholds only cost more).
Every run's rule set is fingerprinted, so the repeats of one configuration must agree.

Outputs in ``--out``: ``runs.csv`` (appended as runs finish, so an interrupted sweep resumes),
``summary.json`` (per-configuration mean and standard deviation, hardware fingerprint), ``logs/``
and ``rules/`` (one rules JSON per configuration).

Usage (from the project root)::

    export JAVA_HOME=/opt/homebrew/opt/openjdk@17
    python3 scripts/wikidata_cost_drivers.py --factor snapshots --sample 0.01 --cores 15 \\
        --data-dir results/wikidata_azure/snapshots --out results/wikidata_scaling/mac_snapshots_s001
    python3 scripts/wikidata_cost_drivers.py --factor support --supports 0.05,0.02,0.01,0.005,0.002,0.001 \\
        --sample 0.01 --cores 15 --data-dir results/wikidata_azure/snapshots \\
        --out results/wikidata_scaling/mac_support_s001
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.evaluation.scaling import hardware_fingerprint  # noqa: E402

SERIES = ["2017-01", "2018-01", "2019-01", "2020-09", "2021-01", "2022-01", "2026-11"]
FIELDS = ["factor", "config", "snapshots", "min_support", "rep", "warmup", "statements", "load_s", "mine_s",
          "runtime_s", "wall_s", "rules", "rules_md5", "exit"]


def rules_fingerprint(rules) -> str:
    keys = sorted(f"{r['rule_key']}|{r['lifecycle']}" for r in rules)
    return hashlib.md5("\n".join(keys).encode()).hexdigest()


def run_once(args, snaps: list[str], sigma: float, tag: str) -> dict:
    out = args.out / "tmp" / tag
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    log = args.out / "logs" / f"{tag}.log"
    env = dict(os.environ, TSARM_DRIVER_MEMORY=args.driver_memory, TSARM_SHUFFLE_PARTITIONS=str(args.partitions))
    cmd = [sys.executable, str(ROOT / "scripts" / "run_wikidata_temporal.py"), "--data-dir", str(args.data_dir),
           "--width", "1", "--sample", str(args.sample), "--master", f"local[{args.cores}]",
           "--min-support", str(sigma), "--snapshots", ",".join(snaps), "--out", str(out), "--tag", tag]
    if args.input_partitions:
        cmd += ["--input-partitions", str(args.input_partitions)]
    t0 = time.perf_counter()
    rc = None
    with open(log, "w") as fh:
        # own process group, so a timeout stops Spark's JVM as well
        proc = subprocess.Popen(cmd, stdout=fh, stderr=subprocess.STDOUT, env=env, cwd=ROOT,
                                start_new_session=True)
        try:
            rc = proc.wait(timeout=args.timeout_h * 3600)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, 9)
            proc.wait()
            rc = "timeout"
    wall = time.perf_counter() - t0
    row = {"snapshots": len(snaps), "min_support": sigma, "wall_s": round(wall, 3), "exit": rc}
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
    ap.add_argument("--factor", choices=["snapshots", "support"], required=True)
    ap.add_argument("--counts", default="2,3,4,5,6,7", help="snapshots: numbers of leading snapshots")
    ap.add_argument("--supports", default="0.05,0.02,0.01,0.005,0.002,0.001", help="support: values of sigma")
    ap.add_argument("--min-support", type=float, default=0.01, help="snapshots: sigma")
    ap.add_argument("--sample", type=float, default=0.01)
    ap.add_argument("--cores", type=int, default=15)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--data-dir", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--driver-memory", default="14g")
    ap.add_argument("--partitions", type=int, default=32)
    ap.add_argument("--input-partitions", type=int, default=0)
    ap.add_argument("--timeout-h", type=float, default=1.0)
    args = ap.parse_args()
    args.out = args.out.resolve()
    args.data_dir = args.data_dir.resolve()
    (args.out / "logs").mkdir(parents=True, exist_ok=True)

    if args.factor == "snapshots":
        configs = [(f"k{k}", SERIES[:k], args.min_support) for k in map(int, args.counts.split(","))]
    else:
        configs = [(f"s{s}", SERIES, float(s)) for s in args.supports.split(",")]

    runs_csv = args.out / "runs.csv"
    done = set()
    if runs_csv.exists():
        with open(runs_csv) as fh:
            done = {(r["config"], int(r["rep"]), r["warmup"]) for r in csv.DictReader(fh)}
    else:
        with open(runs_csv, "w", newline="") as fh:
            csv.DictWriter(fh, FIELDS).writeheader()

    stop = False
    for name, snaps, sigma in configs:
        if stop:
            break
        for rep, w in [(0, "yes")] + [(r, "no") for r in range(1, args.repeats + 1)]:
            if (name, rep, w) in done:
                continue
            tag = f"{args.factor}_{name}_r{rep}{'w' if w == 'yes' else ''}"
            print(f"[{time.strftime('%H:%M:%S')}] {tag}", flush=True)
            row = run_once(args, snaps, sigma, tag)
            row.update(factor=args.factor, config=name, rep=rep, warmup=w)
            with open(runs_csv, "a", newline="") as fh:
                csv.DictWriter(fh, FIELDS).writerow(row)
            print(f"    exit {row['exit']} runtime {row.get('runtime_s')} wall {row['wall_s']} rules {row.get('rules')}",
                  flush=True)
            if row["exit"] != 0:
                print(f"    run failed; configuration {name} abandoned", flush=True)
                stop = args.factor == "support"
                break

    with open(runs_csv) as fh:
        rows = list(csv.DictReader(fh))
    table = []
    for name, snaps, sigma in configs:
        ok = [r for r in rows if r["config"] == name and r["warmup"] == "no" and r["exit"] == "0"]
        bad = [r["exit"] for r in rows if r["config"] == name and r["exit"] != "0"]
        entry = {"config": name, "snapshots": len(snaps), "min_support": sigma, "n": len(ok), "failures": bad}
        if ok:
            f = lambda k: [float(r[k]) for r in ok]  # noqa: E731
            sd = lambda v: statistics.stdev(v) if len(v) > 1 else None  # noqa: E731
            entry.update(statements=int(ok[0]["statements"]), rules=int(ok[0]["rules"]),
                         identical_rules=len({r["rules_md5"] for r in ok}) == 1,
                         runtime_mean=statistics.mean(f("runtime_s")), runtime_sd=sd(f("runtime_s")),
                         mine_mean=statistics.mean(f("mine_s")), mine_sd=sd(f("mine_s")),
                         load_mean=statistics.mean(f("load_s")))
        table.append(entry)
    summary = {"factor": args.factor, "sample": args.sample, "cores": args.cores, "repeats": args.repeats,
               "driver_memory": args.driver_memory, "partitions": args.partitions,
               "input_partitions": args.input_partitions, "timeout_h": args.timeout_h, "table": table,
               "hardware": hardware_fingerprint()}
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(table, indent=1))


if __name__ == "__main__":
    main()
