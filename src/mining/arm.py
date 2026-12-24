"""Distributed semantic association rule mining for TSARM.

This stage mines association rules independently within each sliding window
produced by :mod:`src.windowing`, using Spark MLlib's FP-Growth. The per-window
support/confidence it emits is the raw material the metrics stage aggregates
into temporal significance (temporal support, confidence drift, persistence).

Semantic item generation
-------------------------
Following the "semantic item generation" objective, RDF triples are turned into
a transactional model:

* **Transaction** = an *entity* (the triple ``subject``), scoped to one window.
* **Item** = a ``predicate=object`` assertion about that entity, e.g.
  ``http://ex.org/worksAt=http://ex.org/AcmeCorp`` or ``...#type=...Engineer``.

So an entity's transaction is the set of semantic facts asserted about it within
the window. FP-Growth then finds co-occurring fact-sets and rules such as
``{type=Engineer} => {worksAt=AcmeCorp}``.

By default literal-valued objects are excluded: literals such as dates are
typically near-unique and make poor association items. Pass
``include_literals=True`` to keep them.

Outputs
-------
``build_transactions`` -> DataFrame ``(window_id, subject, items: array<string>)``.

``mine_rules`` -> two DataFrames:

* *itemsets*: ``window_id, items, freq, support`` (support relative to the
  window's transaction count).
* *rules*: ``window_id, antecedent, consequent, confidence, lift, support,
  rule_key`` where ``rule_key`` is a stable, order-independent identifier so the
  same rule can be tracked across windows by the metrics stage.

``recount_candidates`` / ``mine_temporal`` -> the *candidate* table of proposal
Sec. 3.5.4: every rule frequent in at least one window, with its exact
support/confidence/lift recomputed in **every** window (an ``emitted`` flag
marks the windows where FP-Growth itself reported it). The temporal metrics are
defined over the full window set, so this dense table is what
:func:`src.metrics.temporal.compute_metrics` should consume.
"""

from __future__ import annotations

from typing import List, Optional, Sequence, Tuple

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

ITEM_SEP = "="  # joins predicate and object into a single item token

LITERAL_KIND = "literal"


def build_transactions(
    windowed_df: DataFrame, include_literals: bool = False
) -> DataFrame:
    """Generate per-window, per-entity transactions of semantic items.

    Args:
        windowed_df: Window-tagged triples (output of
            :func:`src.windowing.sliding_window.assign_windows`); must have
            ``window_id``, ``subject``, ``predicate``, ``object`` and
            ``object_kind`` columns.
        include_literals: If ``False`` (default), drop triples with literal
            objects before building items.

    Returns:
        DataFrame ``(window_id, subject, items)`` where ``items`` is a
        duplicate-free ``array<string>`` of ``predicate=object`` tokens. The
        de-duplication (via ``collect_set``) also satisfies FP-Growth's
        requirement that transactions contain no repeated items.
    """
    df = windowed_df
    if not include_literals:
        df = df.where(F.col("object_kind") != LITERAL_KIND)

    items = df.withColumn(
        "item", F.concat_ws(ITEM_SEP, F.col("predicate"), F.col("object"))
    )
    return items.groupBy("window_id", "subject").agg(
        F.collect_set("item").alias("items")
    )


def _rule_key(antecedent: Column, consequent: Column) -> Column:
    """Order-independent rule identifier: sorted(ante) '=>' sorted(cons)."""
    ante = F.concat_ws(",", F.array_sort(antecedent))
    cons = F.concat_ws(",", F.array_sort(consequent))
    return F.concat(ante, F.lit(" => "), cons)


def _window_ids(transactions: DataFrame) -> List[int]:
    rows = transactions.select("window_id").distinct().collect()
    return sorted(r["window_id"] for r in rows)


def mine_rules(
    transactions: DataFrame,
    min_support: float = 0.3,
    min_confidence: float = 0.6,
) -> Tuple[DataFrame, DataFrame]:
    """Mine frequent itemsets and association rules within each window.

    FP-Growth has no native "group by" mode, so each window is mined as an
    independent FP-Growth fit over that window's transactions. The window count
    equals the number of sliding windows (small), so the driver-side loop is
    cheap; each fit itself runs distributed.

    Args:
        transactions: Output of :func:`build_transactions`.
        min_support: Minimum *relative* support (fraction of the window's
            transactions) for an itemset to be frequent.
        min_confidence: Minimum confidence for a generated rule.

    Returns:
        ``(itemsets_df, rules_df)`` -- see module docstring for schemas. Both
        carry a ``window_id`` column. Windows yielding no frequent itemsets
        simply contribute no rows.

    Raises:
        ValueError: if ``transactions`` contains no windows.
    """
    window_ids = _window_ids(transactions)
    if not window_ids:
        raise ValueError("No windows to mine; `transactions` is empty.")

    itemset_frames: List[DataFrame] = []
    rule_frames: List[DataFrame] = []

    for wid in window_ids:
        window_tx = transactions.where(F.col("window_id") == wid).select("items")
        # Cache: FP-Growth makes multiple passes over the transactions.
        window_tx = window_tx.cache()

        fpgrowth = FPGrowth(
            itemsCol="items",
            minSupport=min_support,
            minConfidence=min_confidence,
        )
        model = fpgrowth.fit(window_tx)

        n_tx = window_tx.count()
        itemsets = model.freqItemsets.withColumn(
            "window_id", F.lit(wid)
        ).withColumn(
            "support", F.col("freq") / F.lit(float(n_tx))
        )
        rules = model.associationRules.withColumn("window_id", F.lit(wid))

        itemset_frames.append(itemsets)
        rule_frames.append(rules)
        window_tx.unpersist()

    itemsets_df = itemset_frames[0]
    for frame in itemset_frames[1:]:
        itemsets_df = itemsets_df.unionByName(frame)

    rules_df = rule_frames[0]
    for frame in rule_frames[1:]:
        rules_df = rules_df.unionByName(frame)

    rules_df = rules_df.withColumn(
        "rule_key", _rule_key(F.col("antecedent"), F.col("consequent"))
    )

    # Stable column order for downstream stages.
    itemsets_df = itemsets_df.select("window_id", "items", "freq", "support")
    rules_df = rules_df.select(
        "window_id",
        "rule_key",
        "antecedent",
        "consequent",
        "confidence",
        "lift",
        "support",
    )
    return itemsets_df, rules_df


def mine(
    windowed_df: DataFrame,
    min_support: float = 0.3,
    min_confidence: float = 0.6,
    include_literals: bool = False,
) -> Tuple[DataFrame, DataFrame]:
    """Convenience wrapper: build transactions then mine per-window rules."""
    transactions = build_transactions(windowed_df, include_literals=include_literals)
    return mine_rules(
        transactions, min_support=min_support, min_confidence=min_confidence
    )


# ---------------------------------------------------------------------------
# Candidate recount (proposal Sec. 3.5.4)
# ---------------------------------------------------------------------------

_KEY_SEP = "\u001f"  # unit separator: cannot occur inside an IRI-based item


def _itemset_key(col: Column) -> Column:
    return F.concat_ws(_KEY_SEP, col)


def recount_candidates(
    transactions: DataFrame,
    rules: DataFrame,
    window_ids: Sequence[int],
) -> DataFrame:
    """Exact per-window counts for every candidate rule in *every* window.

    Proposal Sec. 3.5.4 retains a rule as a *candidate temporal rule* if it is
    frequent (``supp_w(r) >= sigma``) in at least one window, and the temporal
    metrics of Sec. 3.5.5 are then defined over the full window set ``W``.
    FP-Growth only reports a rule in the windows where it clears the mining
    thresholds, so this function recomputes Eq. 3.2-3.4 for each candidate in
    each window directly from the transactions::

        supp_w(r) = n_w(X u Y) / N_w                    (Eq. 3.2)
        conf_w(r) = n_w(X u Y) / n_w(X)                 (Eq. 3.3)
        lift_w(r) = conf_w(r) / supp_w(Y)               (Eq. 3.4)

    A measure whose denominator is zero (empty window, or antecedent absent) is
    reported as ``0.0``: the rule makes no correct predictions there.

    Counting is distributed and needs no shuffle of the transactions: each
    candidate itemset (antecedent, consequent and full rule) is keyed by one
    of its items, its *anchor*; every transaction item is joined with the
    itemsets anchored on it (the candidate side is broadcast -- it is small),
    and the containment test ``iset ⊆ items`` is then evaluated on the joined
    row itself. As items are duplicate-free per transaction, each
    (transaction, itemset) pair is matched at most once, so a plain count per
    (window, itemset) -- combined map-side -- gives ``n_w``. The counts are
    computed once and shared by the three look-ups below.

    Args:
        transactions: ``(window_id, subject, items)`` from
            :func:`build_transactions` (items duplicate-free per transaction).
        rules: Per-window emitted rules from :func:`mine_rules` (the candidate
            set is their distinct ``rule_key``).
        window_ids: The complete ordered window index ``W`` (from the windowing
            stage), including windows that produced no transactions or rules.

    Returns:
        Dense DataFrame, one row per (candidate rule, window)::

            window_id, rule_key, antecedent, consequent, n_transactions,
            antecedent_count, consequent_count, rule_count,
            support, confidence, lift, emitted

        ``emitted`` is ``True`` where FP-Growth reported the rule in that
        window (it met ``min_support`` and ``min_confidence`` there).
    """
    window_ids = list(window_ids)
    if not window_ids:
        raise ValueError("window_ids must be non-empty.")
    spark = transactions.sparkSession

    cands = (
        rules.select("rule_key", "antecedent", "consequent")
        .dropDuplicates(["rule_key"])
        .withColumn("_ante", F.array_sort(F.array_distinct("antecedent")))
        .withColumn("_cons", F.array_sort(F.array_distinct("consequent")))
        .withColumn("_full", F.array_sort(F.array_union("antecedent", "consequent")))
        .withColumn("ante_key", _itemset_key(F.col("_ante")))
        .withColumn("cons_key", _itemset_key(F.col("_cons")))
        .withColumn("full_key", _itemset_key(F.col("_full")))
    )

    itemsets = (
        cands.select(F.col("ante_key").alias("iset_key"), F.col("_ante").alias("iset"))
        .unionByName(
            cands.select(F.col("cons_key").alias("iset_key"), F.col("_cons").alias("iset"))
        )
        .unionByName(
            cands.select(F.col("full_key").alias("iset_key"), F.col("_full").alias("iset"))
        )
        .dropDuplicates(["iset_key"])
    )
    # Anchor = the itemset's first (smallest) item; any item would do.
    anchors = itemsets.where(F.size("iset") > 0).select(
        "iset_key", "iset", F.col("iset")[0].alias("item")
    )

    tx_items = transactions.select(
        "window_id", F.array_distinct("items").alias("_items")
    ).select("window_id", "_items", F.explode("_items").alias("item"))
    itemset_counts = (
        tx_items.join(F.broadcast(anchors), "item")
        .where(F.size(F.array_except("iset", "_items")) == 0)
        .groupBy("window_id", "iset_key")
        .agg(F.count("*").alias("n"))
        .localCheckpoint()  # small; computed once, used for all three counts
    )

    n_tx = transactions.groupBy("window_id").agg(F.count("*").alias("n_transactions"))
    windows = spark.createDataFrame([(int(w),) for w in window_ids], "window_id int")

    def _count_for(key_col: str, alias: str) -> DataFrame:
        return itemset_counts.select(
            "window_id",
            F.col("iset_key").alias(key_col),
            F.col("n").alias(alias),
        )

    emitted = rules.select("window_id", "rule_key").distinct().withColumn(
        "emitted", F.lit(True)
    )

    dense = (
        cands.crossJoin(F.broadcast(windows))
        .join(n_tx, "window_id", "left")
        .join(_count_for("ante_key", "antecedent_count"), ["window_id", "ante_key"], "left")
        .join(_count_for("cons_key", "consequent_count"), ["window_id", "cons_key"], "left")
        .join(_count_for("full_key", "rule_count"), ["window_id", "full_key"], "left")
        .join(emitted, ["window_id", "rule_key"], "left")
        .fillna(0, subset=["n_transactions", "antecedent_count", "consequent_count", "rule_count"])
        .fillna(False, subset=["emitted"])
    )

    n = F.col("n_transactions").cast("double")
    n_x = F.col("antecedent_count").cast("double")
    n_y = F.col("consequent_count").cast("double")
    n_xy = F.col("rule_count").cast("double")
    support = F.when(n > 0, n_xy / n).otherwise(F.lit(0.0))
    confidence = F.when(n_x > 0, n_xy / n_x).otherwise(F.lit(0.0))
    # Guards keep every division ANSI-safe (Spark 4 errors on x/0).
    lift = F.when(
        (n > 0) & (n_x > 0) & (n_y > 0), (n_xy / n_x) / (n_y / n)
    ).otherwise(F.lit(0.0))

    return dense.select(
        "window_id",
        "rule_key",
        "antecedent",
        "consequent",
        F.col("n_transactions").cast("long").alias("n_transactions"),
        F.col("antecedent_count").cast("long").alias("antecedent_count"),
        F.col("consequent_count").cast("long").alias("consequent_count"),
        F.col("rule_count").cast("long").alias("rule_count"),
        support.alias("support"),
        confidence.alias("confidence"),
        lift.alias("lift"),
        "emitted",
    )


ITEM_MODES = ("fact", "class")


def mine_temporal(
    windowed_df: DataFrame,
    window_ids: Sequence[int],
    min_support: float = 0.3,
    min_confidence: float = 0.6,
    include_literals: bool = False,
    item_mode: str = "fact",
    include_superclasses: bool = True,
    superclass_depth: Optional[int] = None,
    miner: str = "auto",
    max_len: int = 3,
    min_count: Optional[int] = None,
    taxonomic_filter: str = "any",
) -> Tuple[DataFrame, DataFrame, DataFrame]:
    """Per-window mining plus the candidate recount the temporal metrics need.

    Args:
        item_mode: ``"fact"``: items are ``predicate=object`` facts
            (:func:`build_transactions`). ``"class"``: items are the entity's
            ontological classes plus, with ``include_superclasses``, all their
            ancestors (Algorithm 3.1; :mod:`src.mining.semantic_items`).
            Taxonomic rules implied by the hierarchy are then removed.
        superclass_depth: In class mode, how many ``subClassOf`` hops of
            ancestors to add (``1`` = direct parents only); ``None`` = the full
            closure. A large, deep hierarchy such as Wikidata's needs a limit:
            ancestors always co-occur with their subclass, so every subset of a
            long ancestor chain is a frequent itemset for FP-Growth.
        miner: ``"fpgrowth"`` (Spark MLlib), ``"bounded"`` (level-wise,
            itemsets of at most ``max_len`` items, ancestor-redundant itemsets
            pruned; :mod:`src.mining.generalized`), or ``"auto"``: bounded for
            class items with superclasses, FP-Growth otherwise.
        min_count: absolute minimum support (number of transactions) in place
            of ``min_support``; bounded miner only.
        taxonomic_filter: in class mode, ``"any"`` drops a rule that is
            taxonomic (its consequent an ancestor of its antecedent) in any
            window; ``"window"`` relies on the bounded miner's per-window
            ancestor pruning alone, so a rule that is taxonomic in some windows
            but frequent and non-taxonomic in another is kept (a change of the
            hierarchy). ``"window"`` requires the bounded miner.

    Returns:
        ``(itemsets, rules, candidates)``. ``itemsets`` and ``rules`` are as
        from :func:`mine_rules` (only windows where each rule was frequent);
        ``candidates`` is the dense per-window table from
        :func:`recount_candidates`, the input that
        :func:`src.metrics.temporal.compute_metrics` expects.
    """
    if item_mode not in ITEM_MODES:
        raise ValueError(f"item_mode must be one of {ITEM_MODES}, got {item_mode!r}")
    closure = None
    if item_mode == "class":
        from src.mining.semantic_items import (
            build_class_transactions,
            subclass_closure_spark,
            subclass_edges,
        )

        if include_superclasses:
            if superclass_depth is not None and superclass_depth < 1:
                raise ValueError("superclass_depth must be >= 1 (or None for the full closure)")
            rounds = 64 if superclass_depth is None else superclass_depth - 1
            closure = subclass_closure_spark(subclass_edges(windowed_df), max_depth=rounds)
        transactions = build_class_transactions(
            windowed_df, include_superclasses=include_superclasses, closure=closure
        ).localCheckpoint()
    else:
        transactions = build_transactions(
            windowed_df, include_literals=include_literals
        ).cache()
    if miner == "auto":
        miner = "bounded" if closure is not None else "fpgrowth"
    if min_count is not None and miner != "bounded":
        raise ValueError("min_count requires the bounded miner")
    if taxonomic_filter not in ("any", "window"):
        raise ValueError(f"taxonomic_filter must be 'any' or 'window', got {taxonomic_filter!r}")
    if taxonomic_filter == "window" and closure is not None and miner != "bounded":
        raise ValueError("taxonomic_filter='window' requires the bounded miner (per-window ancestor pruning)")
    if miner == "bounded":
        from src.mining.generalized import mine_generalized

        itemsets, rules = mine_generalized(
            transactions, min_support, min_confidence, max_len=max_len, closure=closure, min_count=min_count
        )
    elif miner == "fpgrowth":
        itemsets, rules = mine_rules(
            transactions, min_support=min_support, min_confidence=min_confidence
        )
    else:
        raise ValueError(f"miner must be 'auto', 'fpgrowth' or 'bounded', got {miner!r}")
    if closure is not None and taxonomic_filter == "any":
        from src.mining.semantic_items import drop_taxonomic_rules

        rules = drop_taxonomic_rules(rules, closure)
    candidates = recount_candidates(transactions, rules, window_ids)
    return itemsets, rules, candidates
