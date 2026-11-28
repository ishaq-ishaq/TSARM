"""Rule filter for classes that describe the knowledge graph itself (meta classes).

Wikidata types its maintenance items with ordinary-looking classes: pages
outside the main knowledge tree (categories, templates, project pages),
MediaWiki pages, and metaclasses such as *type of chemical entity*, whose
instances are classes rather than things. Rules over such classes are true of
the data, but they describe how the graph is kept, not the domain. In the E3
judgements, no rule that contained one was judged valid.

The filter marks a class as a **meta class** when it, or one of its ancestors
through ``subclass of`` (P279), is one of a few *root* items of Wikidata's upper
ontology (:data:`WIKIDATA_META_ROOTS`). It then drops every rule that contains a
meta class. Only the ancestors of the classes that occur in the rules are
explored, so the cost depends on the rule set, not on the size of the hierarchy.

Two interfaces:

* :func:`meta_classes` + :func:`filter_rules` work on plain Python data (an
  iterable of ``(class, parent)`` edges and exported rule dicts); they back
  ``scripts/filter_rules.py``.
* :func:`meta_classes_spark` explores the ancestors with Spark frontier joins
  over the ``(cls, parent)`` edges of the loaded statements, for use inside a
  pipeline run.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

WD = "http://www.wikidata.org/entity/"

#: Root items of Wikidata's upper ontology whose subclasses describe the graph,
#: not the domain.
WIKIDATA_META_ROOTS: Dict[str, str] = {
    WD + "Q17379835": "Wikimedia page outside the main knowledge tree",
    WD + "Q15474042": "MediaWiki page",
    WD + "Q16889133": "class",
    WD + "Q19478619": "metaclass",
}

_IRI = re.compile(r"https?://[^\s,=>]+")


def rule_classes(rule: Mapping) -> Set[str]:
    """Class IRIs of an exported rule (class items, or the object of fact items)."""
    out = set()
    for item in list(rule.get("antecedent") or []) + list(rule.get("consequent") or []):
        iris = _IRI.findall(item)
        if iris:
            out.add(iris[-1])
    if not out and rule.get("rule_key"):
        out = set(_IRI.findall(rule["rule_key"]))
    return out


def ancestors(classes: Iterable[str], parents: Mapping[str, Iterable[str]]) -> Dict[str, Set[str]]:
    """Every class's ancestors through ``parents``, the class itself included (cycles are safe)."""
    out = {}
    for c in classes:
        seen = {c}
        stack = [c]
        while stack:
            for p in parents.get(stack.pop(), ()):
                if p not in seen:
                    seen.add(p)
                    stack.append(p)
        out[c] = seen
    return out


def meta_classes(
    classes: Iterable[str],
    edges: Iterable[Tuple[str, str]],
    roots: Iterable[str] = WIKIDATA_META_ROOTS,
) -> Dict[str, List[str]]:
    """``{class: [roots it reaches]}`` for the given classes that are meta classes."""
    classes = set(classes)
    parents = defaultdict(set)
    for c, p in edges:
        if c != p:
            parents[c].add(p)
    roots = set(roots)
    return {c: sorted(a & roots) for c, a in ancestors(classes, parents).items() if a & roots}


def filter_rules(rules: Sequence[Mapping], meta: Mapping[str, Sequence[str]]):
    """``(kept, removed)``: rules without, and with, a meta class."""
    kept, removed = [], []
    for r in rules:
        (removed if rule_classes(r) & set(meta) else kept).append(r)
    return kept, removed


def meta_classes_spark(
    edges,
    classes: Iterable[str],
    roots: Iterable[str] = WIKIDATA_META_ROOTS,
    max_depth: int = 64,
) -> Dict[str, List[str]]:
    """As :func:`meta_classes`, with the ancestor search run as Spark frontier joins.

    Args:
        edges: Spark DataFrame with columns ``cls`` and ``parent`` (extra
            columns such as ``window_id`` are ignored; edges are de-duplicated).
        classes: the classes to classify, normally those of the mined rules.

    Only ancestor edges reachable from ``classes`` are collected to the driver,
    so the result stays small even when the hierarchy has millions of edges.
    """
    from pyspark.sql import functions as F

    spark = edges.sparkSession
    e = edges.select("cls", "parent").where(F.col("cls") != F.col("parent")).distinct()
    classes = sorted(set(classes))
    frontier = spark.createDataFrame([(c,) for c in classes], "cls string")
    seen = set(classes)
    collected: List[Tuple[str, str]] = []
    for _ in range(max_depth):
        step = e.join(F.broadcast(frontier), "cls").collect()
        if not step:
            break
        collected.extend((r["cls"], r["parent"]) for r in step)
        new = {r["parent"] for r in step} - seen
        if not new:
            break
        seen |= new
        frontier = spark.createDataFrame([(c,) for c in sorted(new)], "cls string")
    return meta_classes(classes, collected, roots)


def load_edges_tsv(path, prefix: Optional[str] = WD) -> List[Tuple[str, str]]:
    """``(cls, parent)`` edges from a two-column TSV (bare Q-ids get ``prefix``)."""
    out = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 2:
                continue
            a, b = parts[0], parts[1]
            if prefix and not a.startswith("http"):
                a, b = prefix + a, prefix + b
            out.append((a, b))
    return out
