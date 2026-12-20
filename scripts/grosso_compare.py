#!/usr/bin/env python3
"""gRosSo on TSARM's per-window transactions, compared rule by rule with TSARM.

gRosSo (Tonon and Vandin, ICDM 2020; extended in KAIS 2022) mines, from a
sequence of datasets, the patterns whose frequency increases at every step
(emerging, EP), decreases at every step (descending, DP) or stays within
``alpha`` (stable, SP), with probabilistic guarantees. It is the closest prior
work to TSARM's lifecycle classes on transactional data. The released code
(https://github.com/VandinLab/gRosSo) mines sequential patterns; a transaction
written as a sequence of one itemset makes its patterns itemsets.

This driver

1. builds TSARM's fact transactions for every window, from the same N-Triples
   files and windows as ``scripts/per_snapshot_baselines.py`` (one transaction
   per subject, items ``predicate=object`` for IRI objects, a window is the
   union of its snapshots), and writes them in SPMF format;
2. runs gRosSo's EP, DP and SP modes through ``scripts/grosso/GrossoRun.java``
   (the authors' ``executeThetaAll``, i.e. with a minimum frequency ``theta`` in
   every dataset; ``theta`` = TSARM's minimum support), with a wall-clock limit;
3. maps every TSARM rule ``X => Y`` to the itemset ``X u Y`` and records whether
   gRosSo reports it as EP, DP or SP, against TSARM's lifecycle class; and
4. checks that gRosSo's frequencies of those itemsets equal TSARM's support
   series (both are exact counts on the same transactions).

gRosSo's classes describe the frequency (support) of an itemset; TSARM's the
confidence of a rule. The comparison therefore shows what a support-trend
miner reports about the rules whose confidence TSARM classifies.

Defaults are those of the authors' example mains: delta 0.1, epsilon 0.01
(EP/DP), alpha 0.1 (SP). Writes ``<out>/grosso_<tag>.json``. ::

    python3 scripts/grosso_compare.py --snapshots-dir data/processed/synthetic_160k --width 1 \\
        --min-support 0.05 --tsarm-report results/snapshot_baselines/tsarm_synthetic_160k.json --tag synthetic_160k
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from amie_mine import _NT_IRI, _open_text  # noqa: E402
from per_snapshot_baselines import snapshot_files, windows_of  # noqa: E402
from src.evaluation.adapters import _run_with_wall_timeout  # noqa: E402
from src.evaluation.quality import ITEM_SEP  # noqa: E402
from src.evaluation.scaling import hardware_fingerprint  # noqa: E402

GROSSO = ROOT / "tools" / "grosso"
CLASSPATH = f"{GROSSO / 'build'}:{GROSSO / 'src' / 'gRosSo-master' / 'lib' / 'fastutil-8.3.1.jar'}"
EXPECTED = {"emerging": "EP", "decaying": "DP", "stable": "SP"}


def snapshot_items(path: Path):
    """``{subject: set(items)}`` of one snapshot (IRI objects only, as TSARM's fact items)."""
    out = {}
    with _open_text(str(path)) as fh:
        for line in fh:
            m = _NT_IRI.match(line)
            if m:
                s, p, o = (x[1:-1] for x in m.groups())
                out.setdefault(s, set()).add(f"{p}{ITEM_SEP}{o}")
    return out


def write_windows(snaps, wins, work: Path):
    """SPMF file per window; returns (paths, item -> id, transactions per window)."""
    per_snap = {name: snapshot_items(path) for name, _, path in snaps}
    ids, paths, sizes = {}, [], []
    for wi, w in enumerate(wins):
        trans = {}
        for name, _, _ in w:
            for s, items in per_snap[name].items():
                trans.setdefault(s, set()).update(items)
        p = work / f"w{wi}_SPMF.txt"
        with open(p, "w") as fh:
            for items in trans.values():
                nums = sorted(ids.setdefault(i, len(ids) + 1) for i in items)
                fh.write(" ".join(map(str, nums)) + " -1 -2\n")
        paths.append(p)
        sizes.append(len(trans))
    return paths, ids, sizes


def read_patterns(path: Path, n_windows: int):
    """``{frozenset(ids): [freq per window]}`` from a gRosSo output file."""
    pats = {}
    if not path.exists():
        return pats
    for line in path.read_text().splitlines():
        if "freq_1:" not in line:
            continue
        head, rest = line.split(" freq_1:", 1)
        items = frozenset(int(x) for x in head.replace("-1", " ").split())
        vals = [float(x) for x in ("freq_1:" + rest).replace("freq_", " ").split() if ":" not in x]
        pats[items] = vals[:n_windows]
    return pats


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--snapshots-dir", type=Path, required=True)
    ap.add_argument("--width", type=int, default=2)
    ap.add_argument("--min-support", type=float, required=True, help="gRosSo theta")
    ap.add_argument("--delta", type=float, default=0.1)
    ap.add_argument("--epsilon", type=float, default=0.01)
    ap.add_argument("--alpha", type=float, default=0.1)
    ap.add_argument("--modes", nargs="+", default=["EP", "DP", "SP"])
    ap.add_argument("--timeout", type=float, default=3600, help="wall-clock limit per mode (s)")
    ap.add_argument("--heap", default="12g")
    ap.add_argument("--tsarm-report", type=Path)
    ap.add_argument("--out", type=Path, default=ROOT / "results" / "new_baselines")
    ap.add_argument("--tag", required=True)
    args = ap.parse_args()

    java = str(Path(os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")) / "bin" / "java")
    snaps = snapshot_files(args.snapshots_dir)
    wins = windows_of(snaps, args.width)
    labels = [[s[0] for s in w] for w in wins]
    work = args.out / f"grosso_{args.tag}_runs"
    work.mkdir(parents=True, exist_ok=True)
    print(f"{len(snaps)} snapshots -> {len(wins)} windows: {labels}", flush=True)

    t0 = time.perf_counter()
    paths, ids, sizes = write_windows(snaps, wins, work)
    export_s = time.perf_counter() - t0
    print(f"export {export_s:.1f}s, transactions per window {sizes}, {len(ids):,} items", flush=True)

    runs, found = [], {}
    for mode in args.modes:
        param = args.alpha if mode == "SP" else args.epsilon
        outp = work / f"{mode}.txt"
        cmd = (f"{shlex.quote(java)} -Xmx{args.heap} -cp {shlex.quote(CLASSPATH)} GrossoRun {mode} {args.delta} {param} "
               f"{args.min_support} {shlex.quote(str(outp))} " + " ".join(shlex.quote(str(p)) for p in paths))
        t1 = time.perf_counter()
        proc = _run_with_wall_timeout(cmd, args.timeout)
        rec = {"mode": mode, "runtime_s": time.perf_counter() - t1, "param": param}
        if proc is None:
            rec.update(status="timeout", runtime_s=args.timeout)
        elif proc.returncode != 0:
            rec.update(status="error", note=proc.stderr.strip()[-600:])
        else:
            pats = read_patterns(outp, len(wins))
            found[mode] = pats
            rec.update(status="ok", n_patterns=len(pats))
        (work / f"{mode}.log").write_text(f"{cmd}\n\nstatus {rec['status']} {rec['runtime_s']:.1f}s\n\n"
                                          + ("" if proc is None else f"--- stdout\n{proc.stdout[-20000:]}\n--- stderr\n{proc.stderr[-20000:]}\n"))
        runs.append(rec)
        print(f"{mode}: {rec['status']} {rec['runtime_s']:.1f}s patterns={rec.get('n_patterns')}", flush=True)

    comparison = None
    if args.tsarm_report:
        rep = json.loads(args.tsarm_report.read_text())
        rep_windows = rep.get("params", {}).get("windows")
        if rep_windows and [list(w) for w in rep_windows] != labels:
            sys.exit(f"TSARM report windows {rep_windows} differ from {labels}")
        rules, conf, diffs = {}, {}, []
        for r in rep["rules"]:
            z = frozenset(ids.get(i, -1) for i in list(r["antecedent"]) + list(r["consequent"]))
            modes = [m for m, pats in found.items() if z in pats]
            for m in modes:
                diffs += [abs(a - b) for a, b in zip(found[m][z], r["support_series"])]
            g = "+".join(modes) if modes else "none"
            exp = EXPECTED.get(r["lifecycle"], "none")
            rules[r["rule_key"]] = {"tsarm_lifecycle": r["lifecycle"], "grosso": g, "agrees": g == exp,
                                    "tsarm_support": r["support_series"], "tsarm_confidence": r["confidence_series"]}
            conf.setdefault(r["lifecycle"], {}).setdefault(g, 0)
            conf[r["lifecycle"]][g] += 1
        comparison = {
            "tsarm_report": str(args.tsarm_report), "n_tsarm_rules": len(rules),
            "agreement": sum(v["agrees"] for v in rules.values()),
            "confusion_tsarm_vs_grosso": conf,
            "support_check": {"values_compared": len(diffs), "max_abs_diff": max(diffs) if diffs else None},
            "rules": rules,
        }
        print(json.dumps({k: v for k, v in comparison.items() if k != "rules"}, indent=2))

    out = {"params": {k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()},
           "snapshots": [s[0] for s in snaps], "files": [str(s[2]) for s in snaps], "windows": labels,
           "transactions_per_window": sizes, "n_items": len(ids), "export_s": export_s,
           "hardware": hardware_fingerprint(), "finished": datetime.now().isoformat(timespec="seconds"),
           "runs": runs, "total_runtime_s": sum(r["runtime_s"] for r in runs), "comparison": comparison}
    path = args.out / f"grosso_{args.tag}.json"
    path.write_text(json.dumps(out, indent=2, default=str))
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
