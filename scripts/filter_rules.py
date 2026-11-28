#!/usr/bin/env python3
"""Drop rules over meta classes (Wikidata maintenance items, metaclasses) from a TSARM export.

See :mod:`src.mining.filters`. The class hierarchy comes from a two-column
``cls<TAB>parent`` TSV of ``subclass of`` edges, or straight from a Wikidata
snapshot written by ``scripts/extract_wikidata.py`` (best-rank P279 rows)::

    python3 scripts/filter_rules.py --report results/.../wikidata_temporal_rules_az_full.json \\
        --snapshot results/wikidata_azure/snapshots/2026-11.tsv.gz --tag az_full

Writes ``<out>/<report stem>_filtered<_tag>.json`` (kept rules, same format as
the input, with a ``filter`` block in ``params``) and ``..._removed.csv``
(the removed rules and the meta classes that caused each removal).
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.mining.filters import (  # noqa: E402
    WIKIDATA_META_ROOTS, filter_rules, load_edges_tsv, meta_classes, rule_classes,
)

P279 = "http://www.wikidata.org/prop/direct/P279"


def snapshot_edges(path: Path):
    """Best-rank ``subclass of`` edges of a TSARM Wikidata snapshot (.tsv.gz)."""
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        header = fh.readline().rstrip("\n").split("\t")
        i_s, i_p, i_o = header.index("subject"), header.index("predicate"), header.index("object")
        i_b = header.index("best_rank") if "best_rank" in header else None
        for line in fh:
            f = line.rstrip("\n").split("\t")
            if f[i_p] == P279 and (i_b is None or f[i_b] == "true"):
                yield f[i_s], f[i_o]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--report", type=Path, required=True, help="TSARM JSON export")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--edges", type=Path, help="cls<TAB>parent TSV (IRIs or bare Wikidata Q-ids)")
    src.add_argument("--snapshot", type=Path, help="Wikidata snapshot .tsv.gz (P279 rows are used)")
    ap.add_argument("--root", action="append", help="meta root IRI (repeatable; default: Wikidata roots)")
    ap.add_argument("--out", type=Path, help="output directory (default: next to the report)")
    ap.add_argument("--tag", default="")
    args = ap.parse_args()

    t0 = time.perf_counter()
    report = json.loads(args.report.read_text())
    rules = report["rules"]
    classes = set().union(*(rule_classes(r) for r in rules)) if rules else set()
    edges = load_edges_tsv(args.edges) if args.edges else snapshot_edges(args.snapshot)
    roots = args.root or list(WIKIDATA_META_ROOTS)
    meta = meta_classes(classes, edges, roots)
    kept, removed = filter_rules(rules, meta)
    seconds = time.perf_counter() - t0

    lifecycle = lambda rs: dict(Counter(r.get("lifecycle") for r in rs))  # noqa: E731
    block = {
        "source_report": str(args.report), "hierarchy": str(args.edges or args.snapshot),
        "roots": {r: WIKIDATA_META_ROOTS.get(r, "") for r in roots},
        "meta_classes": meta, "n_rules_in": len(rules), "n_kept": len(kept), "n_removed": len(removed),
        "lifecycle_in": lifecycle(rules), "lifecycle_kept": lifecycle(kept), "seconds": seconds,
    }
    out_dir = args.out or args.report.parent
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = args.report.stem + "_filtered" + (f"_{args.tag}" if args.tag else "")
    params = dict(report.get("params") or {})
    params["filter"] = block
    (out_dir / f"{stem}.json").write_text(json.dumps({**report, "params": params, "rules": kept}, indent=2))
    with open(out_dir / f"{stem}_removed.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["rule_key", "lifecycle", "meta_classes"])
        for r in removed:
            w.writerow([r["rule_key"], r.get("lifecycle", ""), " ".join(sorted(rule_classes(r) & set(meta)))])
    print(f"{len(rules)} rules -> kept {len(kept)}, removed {len(removed)} "
          f"({len(meta)} meta classes among {len(classes)}) in {seconds:.1f}s")
    for c, rs in sorted(meta.items()):
        print(f"  {c}  reaches {', '.join(WIKIDATA_META_ROOTS.get(x, x) for x in rs)}")
    print(f"wrote {out_dir / (stem + '.json')} and {stem}_removed.csv")


if __name__ == "__main__":
    main()
