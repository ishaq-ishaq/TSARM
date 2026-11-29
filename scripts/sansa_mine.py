#!/usr/bin/env python
"""Run SANSA's AmieSpark rule miner (SANSA ML 0.7.1) and write ``rules.csv``.

Bridges SANSA to the benchmark harness's external-baseline contract
(``{input}`` files -> ``{output}`` dir with a rules file), as
``scripts/amie_mine.py`` and ``scripts/rdfrules_mine.py`` do for the other
baselines.

AmieSpark (``net.sansa_stack.ml.spark.mining.amieSpark``) is the
association-rule miner of SANSA (Lehmann et al., 2017). It exists only in
SANSA 0.7.1 (Scala 2.11, Spark 2.4) and was removed from later releases, so it
runs in its own runtime under ``tools/sansa/`` (Java 8, Spark 2.4.8), separate
from TSARM's Spark 4. The published jar from Maven Central is used unchanged;
``scripts/sansa/mine_rules.scala`` drives it through ``spark-shell``.

As for the other baselines, the input snapshots are pooled into one
de-duplicated graph of IRI triples (literals dropped).

Properties of AmieSpark 0.7.1 that matter when reading its output (from its
source, ``KBObject.scala`` and ``MineRules.scala``):

* only dangling and closing atoms are added: no atoms with constants, so
  rules such as ``?a type C1 => ?a type C2`` (TSARM's rule form) cannot be
  expressed;
* the whole graph is collected to the driver to build in-memory indexes;
* rule measures are evaluated with Spark SQL joins without join conditions
  (``spark.sql.crossJoin.enabled`` must be on).

Measures written to ``rules.csv`` (columns as in the AMIE wrapper):

* ``support``: head coverage (support / number of head-relation facts),
* ``confidence``: standard confidence (support / body size) where AmieSpark
  computed a body size (rules with two or more body atoms), else empty,
* ``pca_confidence``: AmieSpark's PCA confidence (its pruning measure),
* ``positive_examples``: absolute support.

Setup (see docs/baselines.md)::

    export SANSA_HOME=$PWD/tools/sansa
    export SANSA_KEEP_DIR=results/sansa_baseline/runs   # optional: keep each run's output
    export SANSA_CMD='python3 scripts/sansa_mine.py --input {input} --output {output} \\
        --min-support {min_support} --min-confidence {min_confidence}'
"""

from __future__ import annotations

import argparse
import csv
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from amie_mine import _NT_IRI, _open_text  # noqa: E402  (same pooling rule as AMIE)

DEFAULT_HOME = ROOT / "tools" / "sansa"
DRIVER = ROOT / "scripts" / "sansa" / "mine_rules.scala"
SANSA_JAR = "dl/sansa-ml-spark_2.11-0.7.1.jar"


def pool_to_nt(inputs, nt_path: Path) -> int:
    """Merge N-Triples inputs into one de-duplicated N-Triples file (IRIs only)."""
    seen = set()
    with open(nt_path, "w", encoding="utf-8") as out:
        for path in inputs:
            with _open_text(str(path)) as fh:
                for line in fh:
                    m = _NT_IRI.match(line)
                    if not m:
                        continue
                    triple = m.groups()
                    if triple in seen:
                        continue
                    seen.add(triple)
                    out.write(" ".join(triple) + " .\n")
    return len(seen)


def find_java_home(home: Path) -> Path:
    for p in sorted(home.glob("zulu8*/Contents/Home")) + sorted(home.glob("zulu8*")):
        if (p / "bin" / "java").exists():
            return p
    sys.exit(f"Java 8 not found under {home}")


def _num(s: str):
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


def convert_rules(tsv: Path, csv_path: Path) -> int:
    n = 0
    with open(tsv, encoding="utf-8") as fh, open(csv_path, "w", newline="", encoding="utf-8") as out:
        w = csv.writer(out)
        w.writerow(["rule", "support", "confidence", "pca_confidence", "positive_examples"])
        for row in csv.DictReader(fh, delimiter="\t"):
            supp = _num(row["support"])
            body = _num(row["body_size"])
            conf = supp / body if supp is not None and body and body > 0 else None
            w.writerow([f"{row['body']} => {row['head']}", _num(row["head_coverage"]), conf,
                        _num(row["pca_confidence"]), supp])
            n += 1
    return n


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--input", nargs="+", required=True, help="N-Triples files (pooled)")
    ap.add_argument("--output", required=True, help="output dir for rules.csv")
    ap.add_argument("--min-support", type=float, default=0.01, help="min head coverage")
    ap.add_argument("--min-confidence", type=float, default=0.1, help="min PCA confidence")
    ap.add_argument("--max-atoms", type=int, default=3, help="max atoms per rule")
    ap.add_argument("--cores", type=int, default=os.cpu_count() or 4, help="local[N]")
    ap.add_argument("--driver-memory", default=os.environ.get("SANSA_DRIVER_MEMORY", "12g"))
    ap.add_argument("--home", default=os.environ.get("SANSA_HOME", str(DEFAULT_HOME)))
    args = ap.parse_args()

    home = Path(args.home).resolve()
    spark_home = home / "spark-2.4.8-bin-hadoop2.7"
    jar = home / SANSA_JAR
    for p in (spark_home, jar, DRIVER):
        if not p.exists():
            sys.exit(f"missing: {p} (see docs/baselines.md, SANSA set-up)")
    java_home = find_java_home(home)

    out_dir = Path(args.output).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="sansa_in_") as tmp:
        nt = Path(tmp) / "pooled.nt"
        n = pool_to_nt(args.input, nt)
        env = dict(os.environ)
        env.update(
            JAVA_HOME=str(java_home),
            SPARK_HOME=str(spark_home),
            PYSPARK_PYTHON="",
            SANSA_INPUT=str(nt),
            SANSA_OUTPUT=str(out_dir),
            SANSA_MINHC=str(args.min_support),
            SANSA_MINCONF=str(args.min_confidence),
            SANSA_MAXLEN=str(args.max_atoms),
            SANSA_PARTS=str(max(2, args.cores)),
        )
        env.pop("SPARK_CONF_DIR", None)
        cmd = [
            str(spark_home / "bin" / "spark-shell"),
            "--master", f"local[{args.cores}]",
            "--driver-memory", args.driver_memory,
            "--jars", str(jar),
            "--conf", "spark.sql.crossJoin.enabled=true",
            "--conf", "spark.ui.enabled=false",
            "--conf", f"spark.local.dir={tmp}",
            "-i", str(DRIVER),
        ]
        t0 = time.time()
        with open(out_dir / "sansa_stdout.log", "w") as log:
            proc = subprocess.run(cmd, env=env, stdin=subprocess.DEVNULL, stdout=log,
                                  stderr=subprocess.STDOUT, cwd=tmp)
        wall = time.time() - t0

    status = (out_dir / "amiespark_status.log").read_text().strip() if (out_dir / "amiespark_status.log").exists() else "NO STATUS"
    keep = os.environ.get("SANSA_KEEP_DIR")

    def keep_copy(suffix: str = "") -> None:
        # the harness deletes its temporary output dir; keep a copy of every run (failed ones too)
        if keep:
            import shutil
            dest = Path(keep) / (time.strftime("%Y%m%dT%H%M%S") + suffix)
            shutil.copytree(out_dir, dest, ignore=shutil.ignore_patterns("work"))

    if proc.returncode != 0 or not status.startswith("OK"):
        keep_copy("-FAILED")
        sys.stderr.write(f"SANSA failed (exit {proc.returncode}): {status}\n")
        sys.exit(proc.returncode or 1)
    k = convert_rules(out_dir / "amiespark_rules.tab", out_dir / "rules.csv")
    keep_copy()
    print(f"SANSA AmieSpark: {n:,} pooled triples -> {k:,} rules in {wall:.1f} s ({status})"
          f" -> {out_dir / 'rules.csv'}")


if __name__ == "__main__":
    main()
