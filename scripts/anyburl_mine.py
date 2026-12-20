#!/usr/bin/env python
"""Run AnyBURL (AnyBURL-23-1x, VLDB Journal 2023 version) on RDF inputs and write ``rules.csv``.

Same contract as ``scripts/amie_mine.py`` (``--input`` files -> ``--output`` dir with
``rules.csv``), so the harnesses that run AMIE+ can run AnyBURL unchanged.

* The input N-Triples files are merged into one de-duplicated graph (IRI objects
  only, as in TSARM's item generation and the AMIE wrapper).
* Every entity and relation IRI is replaced by a short identifier (``e17``,
  ``r3``) before AnyBURL sees it, because AnyBURL writes rules as
  ``r(X,c)`` and IRIs may contain commas or brackets. The identifiers are mapped
  back when the rules are read.
* Thresholds: AnyBURL has no relative support. Its count of correct predictions
  of an acyclic rule ``h(X,c) <= b(X,d)`` is the number of subjects that carry
  both items, which is TSARM's absolute support. ``THRESHOLD_CORRECT_PREDICTIONS``
  is therefore set to ``ceil(min_support * n_subjects)``, where ``n_subjects`` is
  the number of subjects with at least one IRI-object triple (TSARM's
  transactions), and ``THRESHOLD_CONFIDENCE`` to ``min_confidence``.
* AnyBURL is an anytime algorithm: it writes the rules learned after each
  number of seconds in ``SNAPSHOTS_AT``. The rules of the last snapshot
  (``--learn-seconds``, default 100, the largest value in the authors' example
  configuration) are used.
* AnyBURL scores a rule on at most ``SAMPLE_SIZE`` body groundings (default 2000)
  and applies ``THRESHOLD_CORRECT_PREDICTIONS`` to that sampled count. With the
  default, a support threshold above 2000 subjects could never be met, and the
  confidences would be estimates. ``SAMPLE_SIZE`` is therefore set to the number
  of subjects (``--sample-size auto``), so that AnyBURL's counts, confidences and
  thresholds are exact and mean the same as TSARM's. This is the only change
  from AnyBURL's defaults; ``--sample-size 2000`` restores the default.

Rules whose atoms all have the same subject variable and a constant object
(the rules TSARM can express) are written in AMIE's syntax
(``?a <p> <o>  => ?a <p2> <o2>``), so that ``src.evaluation.quality.amie_rule_key``
turns them into TSARM rule keys. All other rules are kept, prefixed with
``ANYBURL:``, and are counted but not compared.

Setup::

    # https://web.informatik.uni-mannheim.de/AnyBURL/ (3-clause BSD)
    export ANYBURL_JAR=$PWD/tools/anyburl/download/AnyBURL-23-1x.jar
"""

from __future__ import annotations

import argparse
import csv
import math
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from amie_mine import _NT_IRI, _open_text  # noqa: E402

DEFAULT_JAR = ROOT / "tools" / "anyburl" / "download" / "AnyBURL-23-1x.jar"
_ATOM = re.compile(r"^(r\d+)\((\w+),(\w+)\)$")


def load_graph(inputs, train_path: Path):
    """Write the de-duplicated, id-mapped graph; return (n_triples, n_subjects, id->IRI)."""
    ent, rel, seen, subjects = {}, {}, set(), set()

    def eid(iri):
        if iri not in ent:
            ent[iri] = f"e{len(ent)}"
        return ent[iri]

    def rid(iri):
        if iri not in rel:
            rel[iri] = f"r{len(rel)}"
        return rel[iri]

    with open(train_path, "w", encoding="utf-8") as out:
        for path in inputs:
            with _open_text(str(path)) as fh:
                for line in fh:
                    m = _NT_IRI.match(line)
                    if not m:
                        continue
                    s, p, o = (x[1:-1] for x in m.groups())
                    t = (eid(s), rid(p), eid(o))
                    if t in seen:
                        continue
                    seen.add(t)
                    subjects.add(t[0])
                    out.write("\t".join(t) + "\n")
    back = {v: k for k, v in ent.items()}
    back.update({v: k for k, v in rel.items()})
    return len(seen), len(subjects), back


def convert_rule(head: str, body: str, back: dict):
    """AMIE-syntax rule if comparable with TSARM's rule language, else None."""
    atoms = [head] + ([a.strip() for a in body.split(", ")] if body.strip() else [])
    parsed = []
    for a in atoms:
        m = _ATOM.match(a.strip())
        if not m:
            return None
        parsed.append(m.groups())
    if len(parsed) < 2:
        return None  # zero-body rule
    subj = parsed[0][1]
    for r, s, o in parsed:
        if s != subj or not s.isupper() or not o.startswith("e"):
            return None  # different subject, constant subject, or variable object
    fmt = lambda r, o: f"?a <{back[r]}> <{back[o]}>"  # noqa: E731
    body_s = "  ".join(fmt(r, o) for r, _, o in parsed[1:])
    return f"{body_s}  => {fmt(parsed[0][0], parsed[0][2])}"


def raw_rule(head: str, body: str, back: dict) -> str:
    return "ANYBURL: " + re.sub(r"\b([er]\d+)\b", lambda m: back.get(m.group(1), m.group(1)), f"{head} <= {body}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--input", nargs="+", required=True, help="N-Triples files (merged)")
    ap.add_argument("--output", required=True, help="output dir for rules.csv")
    ap.add_argument("--min-support", type=float, default=0.01, help="relative support (fraction of subjects)")
    ap.add_argument("--min-confidence", type=float, default=0.1)
    ap.add_argument("--learn-seconds", type=int, default=100, help="learning time; rules of this snapshot are used")
    ap.add_argument("--sample-size", default="auto",
                    help="AnyBURL SAMPLE_SIZE: 'auto' = number of subjects (exact counts), or an integer")
    ap.add_argument("--threads", type=int, default=max(1, (os.cpu_count() or 4) - 1))
    ap.add_argument("--jar", default=os.environ.get("ANYBURL_JAR", str(DEFAULT_JAR)))
    ap.add_argument("--java", default=None, help="java binary (default: $JAVA_HOME/bin/java)")
    args = ap.parse_args()

    jar = Path(args.jar)
    if not jar.exists():
        sys.exit(f"AnyBURL jar not found: {jar} (set $ANYBURL_JAR or --jar)")
    java = args.java or (str(Path(os.environ["JAVA_HOME"]) / "bin" / "java") if os.environ.get("JAVA_HOME") else "java")
    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="anyburl_in_") as tmp:
        tmp = Path(tmp)
        t0 = time.perf_counter()
        n, n_subj, back = load_graph(args.input, tmp / "train.txt")
        min_correct = max(1, math.ceil(args.min_support * n_subj))
        snaps = sorted({min(10, args.learn_seconds), args.learn_seconds})
        cfg = {
            "PATH_TRAINING": str(tmp / "train.txt"),
            "PATH_OUTPUT": str(tmp / "rules"),
            "SNAPSHOTS_AT": ",".join(map(str, snaps)),
            "WORKER_THREADS": str(args.threads),
            "THRESHOLD_CORRECT_PREDICTIONS": str(min_correct),
            "THRESHOLD_CONFIDENCE": str(args.min_confidence),
            "SAMPLE_SIZE": str(max(n_subj, 1) if args.sample_size == "auto" else int(args.sample_size)),
        }
        (tmp / "config-learn.properties").write_text("".join(f"{k} = {v}\n" for k, v in cfg.items()))
        cmd = [java, "-cp", str(jar), "de.unima.ki.anyburl.Learn", str(tmp / "config-learn.properties")]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        elapsed = time.perf_counter() - t0
        files = {int(p.name.split("-")[-1]): p for p in tmp.glob("rules-*") if p.name.split("-")[-1].isdigit()}
        (out_dir / "anyburl_stdout.log").write_text(proc.stdout[-200000:] + "\n--- stderr\n" + proc.stderr[-50000:])
        (out_dir / "anyburl_config.properties").write_text((tmp / "config-learn.properties").read_text())
        # AnyBURL ends a normal run with System.exit(1) after its last snapshot (Learn.java),
        # so success is judged by the rules file, not by the exit code.
        if not files:
            sys.stderr.write(proc.stderr[-2000:] or "AnyBURL wrote no rules file\n")
            sys.exit(proc.returncode or 1)
        # 0 = AnyBURL stopped early (search saturated); otherwise the latest snapshot
        final = files[0] if 0 in files else files[max(files)]
        lines = final.read_text(encoding="utf-8").splitlines()

    n_comp = 0
    with open(out_dir / "rules.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["rule", "support", "confidence", "predicted", "correctly_predicted"])
        for line in lines:
            cells = line.split("\t")
            if len(cells) < 4 or " <= " not in cells[3]:
                continue
            predicted, correct, conf = int(cells[0]), int(cells[1]), float(cells[2])
            head, body = cells[3].split(" <= ", 1)
            rule = convert_rule(head, body, back)
            n_comp += rule is not None
            w.writerow([rule or raw_rule(head, body, back), correct / n_subj if n_subj else None, conf, predicted, correct])
    print(f"AnyBURL: {n:,} triples, {n_subj:,} subjects, min correct predictions {min_correct}, "
          f"{len(lines):,} rules ({n_comp:,} comparable) from {final.name} in {elapsed:.1f}s -> {out_dir / 'rules.csv'}")


if __name__ == "__main__":
    main()
