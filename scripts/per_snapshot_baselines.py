#!/usr/bin/env python3
"""Snapshot-wise baselines: run AMIE+, RDFRules, SANSA and AnyBURL once per window, then compare with TSARM.

The main baseline comparison (E5) gives AMIE+ and RDFRules the pooled graph,
as the proposal specifies (Sec. 3.7.2). A pooled run has one confidence per rule,
so it cannot show change over time. The obvious objection is that any snapshot
miner can be made time-aware by running it once per snapshot, or once per
window, and lining up the outputs. This driver does exactly that, on the same
windows as TSARM (width ``--width``, step 1, snapshots ordered by date):

1. For every window and every baseline, the baseline's own wrapper
   (``scripts/amie_mine.py``, ``scripts/rdfrules_mine.py``, ``scripts/sansa_mine.py``,
   ``scripts/anyburl_mine.py``) mines the window's
   snapshot files, with the same thresholds as TSARM and a wall-clock limit.
2. The comparable rules (one subject variable, constant objects: the rules TSARM
   can express) are lined up into per-window confidence trajectories. A rule
   that a baseline did not report in a window has no value there. Without a
   recount step the only option is to treat it as 0 (zero padding), which is
   what this driver does for the metrics.
3. Drift (Eq. 3.6), RPS (Eq. 3.7) and the lifecycle class (Table 3.2 as amended)
   are computed from those trajectories with the same formulas and thresholds as
   TSARM. If a TSARM export of the same inputs is given (``--tsarm-report``), the
   rules are compared one by one: is the rule found, is the lifecycle class the
   same, and how far do the confidences differ in the windows where both
   systems have a value.

Writes ``<out>/snapshot_baselines_<tag>.json`` with every window run (runtime,
status, number of rules), the trajectories and the comparison. ::

    python3 scripts/per_snapshot_baselines.py --snapshots-dir results/wikidata_baselines/in_s0001 \\
        --width 2 --min-support 0.01 --min-confidence 0.5 \\
        --tsarm-report results/wikidata_baselines/tsarm_s0001_check.json --tag wikidata_s0001
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shlex
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.evaluation.adapters import _run_with_wall_timeout  # noqa: E402
from src.evaluation.quality import amie_rule_key, rdfrules_rule_key, rule_key  # noqa: E402
from src.evaluation.scaling import hardware_fingerprint  # noqa: E402

sys.path.insert(0, str(ROOT / "scripts"))
from rdfrules_mine import extract_measures  # noqa: E402

# Same defaults as src.metrics.temporal (kept literal so this module needs no Spark).
TAU, EPSILON, RPS_STABLE, RPS_TRANSIENT = 0.70, 0.05, 0.50, 0.20
_SNAP = re.compile(r"(?<!\d)(\d{4})(?:-(\d{2}))?(?!\d)")
WRAPPERS = {"amie": ROOT / "scripts" / "amie_mine.py", "rdfrules": ROOT / "scripts" / "rdfrules_mine.py",
            "sansa": ROOT / "scripts" / "sansa_mine.py", "anyburl": ROOT / "scripts" / "anyburl_mine.py"}


def snapshot_files(directory: Path):
    """``[(name, date, path)]`` ordered by date, from file names with YYYY or YYYY-MM."""
    out = []
    for p in sorted(directory.iterdir()):
        if not re.search(r"\.(nt|ttl)(\.gz|\.bz2)?$", p.name):
            continue
        m = _SNAP.search(p.name)
        if not m:
            sys.exit(f"no snapshot date in file name: {p}")
        y, mo = int(m.group(1)), int(m.group(2) or 1)
        out.append((f"{y}-{mo:02d}", datetime(y, mo, 1), p))
    return sorted(out, key=lambda t: t[1])


def windows_of(snaps, width: int):
    return [snaps[i:i + width] for i in range(0, len(snaps) - width + 1)]


def lifecycle(drift: float, rps: float, epsilon: float, rps_stable: float, rps_transient: float) -> str:
    """Table 3.2 as amended, same order as src.metrics.temporal.lifecycle_class."""
    if rps < rps_transient:
        return "transient"
    if drift > epsilon:
        return "emerging"
    if drift < -epsilon:
        return "decaying"
    if rps >= rps_stable:
        return "stable"
    return "intermittent"


def metrics(series, tau: float, epsilon: float, rps_stable: float, rps_transient: float):
    """Drift, RPS and class of a confidence series (None = not reported, padded with 0)."""
    c = [0.0 if v is None else float(v) for v in series]
    n = len(c)
    drift = sum(c[i + 1] - c[i] for i in range(n - 1)) / (n - 1) if n > 1 else 0.0
    rps = sum(v >= tau for v in c) / n
    return {"drift": drift, "rps": rps, "lifecycle": lifecycle(drift, rps, epsilon, rps_stable, rps_transient)}


def sansa_rule_key(rule: str):
    """TSARM-style key for a SANSA AmieSpark rule (``scripts/sansa_mine.py`` format), or None.

    AmieSpark writes atoms as ``s p o`` with IRIs unbracketed, joined by `` & ``.
    Comparable only if every atom has the same variable subject and a constant
    object; AmieSpark 0.7.1 adds no constant atoms, so in practice none is.
    """
    if "=>" not in rule:
        return None
    sides, subjects = [], set()
    for side in rule.split("=>", 1):
        items = []
        for atom in side.split(" & "):
            parts = atom.split()
            if len(parts) != 3 or parts[2].startswith("?") or not parts[0].startswith("?"):
                return None
            subjects.add(parts[0])
            items.append(f"{parts[1]}={parts[2]}")
        sides.append(items)
    if len(subjects) != 1:
        return None
    return rule_key(sides[0], sides[1])


def comparable_rules(system: str, out_dir: Path):
    """``({rule_key: confidence}, n_total)`` from one baseline run directory."""
    if system in ("amie", "sansa", "anyburl"):
        with open(out_dir / "rules.csv", newline="", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        keys = {}
        for r in rows:
            k = sansa_rule_key(r["rule"]) if system == "sansa" else amie_rule_key(r["rule"])
            if k:
                keys[k] = float(r["confidence"]) if r["confidence"] else None
        return keys, len(rows)
    export = json.loads((out_dir / "rdfrules_export.json").read_text())
    keys = {}
    for r in export:
        k = rdfrules_rule_key(r)
        if not k:
            continue
        conf, _ = extract_measures(r)
        keys[k] = float(conf) if conf is not None else None
    return keys, len(export)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--snapshots-dir", type=Path, required=True)
    ap.add_argument("--systems", nargs="+", default=["amie", "rdfrules"], choices=sorted(WRAPPERS))
    ap.add_argument("--width", type=int, default=2)
    ap.add_argument("--min-support", type=float, required=True)
    ap.add_argument("--min-confidence", type=float, required=True)
    ap.add_argument("--tau", type=float, default=TAU)
    ap.add_argument("--epsilon", type=float, default=EPSILON)
    ap.add_argument("--timeout", type=float, default=3600, help="wall-clock limit per window run (s)")
    ap.add_argument("--heap", default="12g")
    ap.add_argument("--stop-after-timeout", action="store_true",
                    help="skip a system's remaining windows after its first timeout")
    ap.add_argument("--tsarm-report", type=Path, help="TSARM JSON export of the same inputs and windows")
    ap.add_argument("--keep-runs", type=Path, help="directory to keep each window's raw baseline output")
    ap.add_argument("--out", type=Path, default=ROOT / "results")
    ap.add_argument("--tag", required=True)
    args = ap.parse_args()

    snaps = snapshot_files(args.snapshots_dir)
    wins = windows_of(snaps, args.width)
    labels = [[s[0] for s in w] for w in wins]
    print(f"{len(snaps)} snapshots -> {len(wins)} windows of width {args.width}: {labels}", flush=True)
    keep = args.keep_runs or (args.out / f"snapshot_baselines_{args.tag}_runs")
    keep.mkdir(parents=True, exist_ok=True)

    runs, conf = [], {s: {} for s in args.systems}
    for system in args.systems:
        timed_out = False
        for wi, w in enumerate(wins):
            rec = {"system": system, "window": wi, "snapshots": labels[wi]}
            if timed_out and args.stop_after_timeout:
                rec.update(status="skipped", note="earlier window timed out")
                runs.append(rec)
                print(f"{system} w{wi}: skipped", flush=True)
                continue
            out_dir = keep / system / f"w{wi}"
            out_dir.mkdir(parents=True, exist_ok=True)
            cmd = (f"env JAVA_TOOL_OPTIONS=-Xmx{args.heap} {shlex.quote(sys.executable)} {shlex.quote(str(WRAPPERS[system]))} "
                   f"--input {' '.join(shlex.quote(str(s[2])) for s in w)} --output {shlex.quote(str(out_dir))} "
                   f"--min-support {args.min_support} --min-confidence {args.min_confidence}")
            t0 = time.perf_counter()
            proc = _run_with_wall_timeout(cmd, args.timeout)
            rec["runtime_s"] = time.perf_counter() - t0
            if proc is None:
                rec.update(status="timeout", runtime_s=args.timeout)
                timed_out = True
            elif proc.returncode != 0:
                rec.update(status="error", note=proc.stderr.strip()[-400:])
            else:
                keys, n_total = comparable_rules(system, out_dir)
                for k, c in keys.items():
                    conf[system].setdefault(k, [None] * len(wins))[wi] = c
                rec.update(status="ok", n_rules=n_total, n_comparable=len(keys))
            (out_dir / "run.log").write_text(
                f"{cmd}\n\nstatus {rec['status']}  {rec['runtime_s']:.1f}s\n\n"
                + ("" if proc is None else f"--- stdout\n{proc.stdout[-20000:]}\n--- stderr\n{proc.stderr[-20000:]}\n"))
            runs.append(rec)
            print(f"{system} w{wi} {labels[wi]}: {rec['status']} {rec['runtime_s']:.1f}s "
                  f"rules={rec.get('n_rules')} comparable={rec.get('n_comparable')}", flush=True)

    summary = {}
    for system in args.systems:
        r = [x for x in runs if x["system"] == system]
        ok = [x for x in r if x["status"] == "ok"]
        summary[system] = {
            "windows_ok": len(ok), "windows_total": len(r),
            "total_runtime_s": sum(x.get("runtime_s", 0.0) for x in r),
            "complete": len(ok) == len(r),
            "rules_per_window": [x.get("n_rules") for x in r],
            "comparable_per_window": [x.get("n_comparable") for x in r],
            "distinct_comparable_rules": len(conf[system]),
        }

    traj = {}
    for system in args.systems:
        for k, series in conf[system].items():
            m = metrics(series, args.tau, args.epsilon, RPS_STABLE, RPS_TRANSIENT)
            traj.setdefault(k, {})[system] = {"confidence": series, "gaps": sum(v is None for v in series), **m}

    comparison = None
    if args.tsarm_report:
        rep = json.loads(args.tsarm_report.read_text())
        rep_windows = rep.get("params", rep).get("windows") or rep.get("windows")
        if rep_windows and [list(w) for w in rep_windows] != labels:
            sys.exit(f"TSARM report windows {rep_windows} differ from {labels}")
        tsarm = {r["rule_key"]: r for r in rep["rules"]}
        comparison = {"tsarm_report": str(args.tsarm_report), "n_tsarm_rules": len(tsarm), "per_system": {}, "rules": {}}
        for k, r in tsarm.items():
            traj.setdefault(k, {})["tsarm"] = {"confidence": r["confidence_series"], "lifecycle": r["lifecycle"],
                                               "drift": r["confidence_drift"], "rps": r["persistence_score"]}
        for system in args.systems:
            found = [k for k in tsarm if k in conf[system]]
            same = [k for k in found if traj[k][system]["lifecycle"] == tsarm[k]["lifecycle"]]
            diffs = [abs(c - t) for k in found
                     for c, t in zip(conf[system][k], tsarm[k]["confidence_series"]) if c is not None]
            gaps = sum(traj[k][system]["gaps"] for k in found)
            comparison["per_system"][system] = {
                "tsarm_rules_found": len(found), "same_lifecycle": len(same),
                "windows_without_value": gaps, "windows_compared": len(diffs),
                "max_abs_conf_diff": max(diffs) if diffs else None,
                "median_abs_conf_diff": statistics.median(diffs) if diffs else None,
                "comparable_rules_not_in_tsarm": len([k for k in conf[system] if k not in tsarm]),
            }
        comparison["rules"] = {k: traj[k] for k in tsarm}

    out = {"params": {k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()},
           "snapshots": [s[0] for s in snaps], "files": [str(s[2]) for s in snaps], "windows": labels,
           "hardware": hardware_fingerprint(), "finished": datetime.now().isoformat(timespec="seconds"),
           "runs": runs, "summary": summary, "comparison": comparison,
           "lifecycle_counts": {s: _counts([traj[k][s]["lifecycle"] for k in conf[s]]) for s in args.systems},
           "trajectories": traj}
    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / f"snapshot_baselines_{args.tag}.json"
    path.write_text(json.dumps(out, indent=2, default=str))
    print(json.dumps({"summary": summary, "comparison": (comparison or {}).get("per_system")}, indent=2))
    print(f"wrote {path}")


def _counts(xs):
    c = {}
    for x in xs:
        c[x] = c.get(x, 0) + 1
    return c


if __name__ == "__main__":
    main()
