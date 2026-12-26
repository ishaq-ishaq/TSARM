"""Ground-truth benchmark for temporal rule lifecycle classification.

Plants rules with known *population* confidence trajectories in a sequence of
synthetic knowledge-graph snapshots, so that every method's lifecycle class
can be scored against the class of the trajectory that generated the data.

Data model (fact items, one window per snapshot)
------------------------------------------------
Every planted rule ``g`` has its own class ``C_g`` and its own object
``O_g``. In snapshot ``j``, the first ``size_g[j]`` entities of ``g``'s pool
carry ``rdf:type C_g``, and each of them independently carries
``ex:rel O_g`` with probability ``conf_g[j]``, otherwise ``ex:rel`` to one of
``n_noise_objects`` background objects. Background entities belong to one of
``n_noise_classes`` classes with a random background object. The planted rule
is ``{rdf:type=C_g} => {ex:rel=O_g}``; its observed confidence in snapshot
``j`` is a binomial estimate of ``conf_g[j]``, so small classes are noisy.

The true lifecycle class of a planted rule is the class of its population
trajectory ``conf_g`` under the lifecycle table. Trajectories are drawn by
rejection so that every value lies at least ``value_margin`` from ``tau`` and
the net change at least ``drift_margin`` from the band edge ``eps*(n-1)``; the
true class is then unambiguous for large classes, and misclassification can
only come from sampling noise (small classes) or from the method.

Class sizes follow a log-uniform distribution and may grow or shrink over the
snapshots, so a rule's support can cross the miner's minimum support while its
confidence does not change: the situation in which zero padding errs.
"""

from __future__ import annotations

import math
import random
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

LIFECYCLE = ("transient", "emerging", "decaying", "stable", "intermittent")
NS = "http://bench.tsarm.org/"
RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
REL = f"{NS}rel"
ITEM_SEP = "="


def classify(series: Sequence[float], tau: float = 0.70, epsilon: float = 0.05,
             rps_stable: float = 0.50, rps_transient: float = 0.20) -> str:
    """Lifecycle class of a confidence series (the table of the paper)."""
    n = len(series)
    rps = sum(1 for c in series if c >= tau) / n
    drift = (series[-1] - series[0]) / (n - 1) if n > 1 else 0.0
    if rps < rps_transient:
        return "transient"
    if drift > epsilon:
        return "emerging"
    if drift < -epsilon:
        return "decaying"
    if rps >= rps_stable:
        return "stable"
    return "intermittent"


@dataclass
class BenchConfig:
    n_snapshots: int = 7
    n_entities: int = 200_000
    rules_per_class: int = 20
    size_min: float = 0.001          # class size as a fraction of n_entities
    size_max: float = 0.015
    p_size_trend: float = 0.3        # share of planted classes that grow or shrink
    n_noise_classes: int = 20
    n_noise_objects: int = 200
    tau: float = 0.70
    epsilon: float = 0.05
    low: Tuple[float, float] = (0.15, 0.55)
    high: Tuple[float, float] = (0.78, 0.95)
    value_margin: float = 0.08
    drift_margin: float = 0.05
    seed: int = 1

    @property
    def tag(self) -> str:
        return f"n{self.n_snapshots}_s{self.seed}"


@dataclass
class Planted:
    group: int
    true_class: str
    shape: str
    conf: List[float]
    size: List[int]
    antecedent: str = ""
    consequent: str = ""
    observed_conf: List[float] = field(default_factory=list)

    @property
    def rule_key(self) -> str:
        return f"{self.antecedent} => {self.consequent}"


def _margins_ok(series: Sequence[float], cfg: BenchConfig) -> bool:
    n = len(series)
    if any(abs(c - cfg.tau) < cfg.value_margin for c in series):
        return False
    delta = series[-1] - series[0]
    edge = cfg.epsilon * (n - 1)
    return abs(abs(delta) - edge) >= cfg.drift_margin


def _draw(rng: random.Random, target: str, n: int, cfg: BenchConfig) -> Tuple[str, List[float]]:
    lo = lambda: rng.uniform(*cfg.low)    # noqa: E731
    hi = lambda: rng.uniform(*cfg.high)   # noqa: E731
    if target in ("emerging", "decaying"):
        a, b = lo(), hi()
        if rng.random() < 0.5:
            shape = "ramp"
            s = [a + (b - a) * i / (n - 1) for i in range(n)]
        else:
            shape = "step"
            k = rng.randint(1, n - 1)  # first high window
            s = [a if i < k else b for i in range(n)]
            s = [min(0.97, max(0.03, x + rng.uniform(-0.03, 0.03))) for x in s]
        if target == "decaying":
            s = s[::-1]
        return shape, s
    if target == "stable":
        h = rng.randint(math.ceil(n / 2), n)
        shape = "flat" if h == n else "dips"
    elif target == "intermittent":
        h = rng.randint(math.ceil(0.2 * n), max(math.ceil(0.2 * n), math.ceil(0.5 * n) - 1))
        shape = "spikes"
    else:  # transient
        h = rng.randint(0, max(0, math.ceil(0.2 * n) - 1))
        shape = "low" if h == 0 else "one_spike"
    pos = set(rng.sample(range(n), h))
    level_hi, level_lo = hi(), lo()
    s = [(level_hi if i in pos else level_lo) + rng.uniform(-0.03, 0.03) for i in range(n)]
    if target == "transient" and rng.random() < 0.5:  # transient rules may also trend
        a, b = lo(), lo()
        s = [(a + (b - a) * i / (n - 1)) if i not in pos else s[i] for i in range(n)]
        shape += "+trend"
    return shape, s


def _push(s: List[float], cfg: BenchConfig) -> List[float]:
    """Move values that lie within ``value_margin`` of ``tau`` to the margin's edge."""
    lo_edge, hi_edge = cfg.tau - cfg.value_margin - 0.005, cfg.tau + cfg.value_margin + 0.005
    return [x if abs(x - cfg.tau) >= cfg.value_margin else (lo_edge if x < cfg.tau else hi_edge) for x in s]


def planted_trajectory(rng: random.Random, target: str, n: int, cfg: BenchConfig,
                       max_tries: int = 10_000) -> Tuple[str, List[float]]:
    """Draw a confidence trajectory whose class is ``target``, with margins."""
    for _ in range(max_tries):
        shape, s = _draw(rng, target, n, cfg)
        s = _push(s, cfg)
        if classify(s, cfg.tau, cfg.epsilon) == target and _margins_ok(s, cfg):
            return shape, s
    raise RuntimeError(f"cannot draw a {target} trajectory for n={n}")


def _sizes(rng: random.Random, n: int, cfg: BenchConfig) -> List[int]:
    base = math.exp(rng.uniform(math.log(cfg.size_min), math.log(cfg.size_max))) * cfg.n_entities
    if rng.random() < cfg.p_size_trend:
        factor = rng.uniform(1.5, 3.0)
        if rng.random() < 0.5:
            factor = 1.0 / factor
        return [max(20, int(round(base * factor ** (i / (n - 1))))) for i in range(n)]
    return [max(20, int(round(base)))] * n


def plant(cfg: BenchConfig) -> List[Planted]:
    """The planted rules of a configuration (deterministic in ``cfg.seed``)."""
    rng = random.Random(cfg.seed * 1_000_003 + cfg.n_snapshots)
    out = []
    g = 0
    for cls in LIFECYCLE:
        for _ in range(cfg.rules_per_class):
            shape, conf = planted_trajectory(rng, cls, cfg.n_snapshots, cfg)
            p = Planted(group=g, true_class=cls, shape=shape, conf=conf, size=_sizes(rng, cfg.n_snapshots, cfg))
            p.antecedent = f"{RDF_TYPE}{ITEM_SEP}{NS}C{g}"
            p.consequent = f"{REL}{ITEM_SEP}{NS}O{g}"
            out.append(p)
            g += 1
    return out


def write_snapshots(cfg: BenchConfig, planted: List[Planted], out_dir: Path) -> List[Path]:
    """Write one N-Triples file per snapshot; fills ``observed_conf``.

    File names carry a ``YYYY-MM`` date (one year apart from 2010-01) so the
    TSARM and baseline drivers order them as snapshots.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(cfg.seed * 7_919 + cfg.n_snapshots)
    pool_sizes = [max(p.size) for p in planted]
    offsets, total = [], 0
    for s in pool_sizes:
        offsets.append(total)
        total += s
    if total > cfg.n_entities:
        raise ValueError(f"planted classes need {total} entities > n_entities {cfg.n_entities}")
    paths = []
    for p in planted:
        p.observed_conf = []
    for j in range(cfg.n_snapshots):
        path = out_dir / f"bench_{2010 + j}-01.nt"
        hits = [0] * len(planted)
        with open(path, "w") as fh:
            w = fh.write
            for gi, p in enumerate(planted):
                for e in range(offsets[gi], offsets[gi] + p.size[j]):
                    w(f"<{NS}e{e}> <{RDF_TYPE}> <{NS}C{p.group}> .\n")
                    if rng.random() < p.conf[j]:
                        hits[gi] += 1
                        w(f"<{NS}e{e}> <{REL}> <{NS}O{p.group}> .\n")
                    else:
                        w(f"<{NS}e{e}> <{REL}> <{NS}N{rng.randrange(cfg.n_noise_objects)}> .\n")
            for e in range(total, cfg.n_entities):
                w(f"<{NS}e{e}> <{RDF_TYPE}> <{NS}B{rng.randrange(cfg.n_noise_classes)}> .\n")
                w(f"<{NS}e{e}> <{REL}> <{NS}N{rng.randrange(cfg.n_noise_objects)}> .\n")
        for gi, p in enumerate(planted):
            p.observed_conf.append(hits[gi] / p.size[j])
        paths.append(path)
    return paths


def scores(truth: Dict[str, str], predicted: Dict[str, Optional[str]],
           classes: Sequence[str] = LIFECYCLE) -> Dict:
    """Per-class precision/recall/F1 and macro-F1 of a classifier on planted rules.

    ``predicted[k]`` is a class or ``None`` (rule not reported). A planted rule
    that was not reported counts against recall of its true class only.
    """
    per = {}
    for c in classes:
        tp = sum(1 for k, t in truth.items() if t == c and predicted.get(k) == c)
        fp = sum(1 for k, t in truth.items() if t != c and predicted.get(k) == c)
        fn = sum(1 for k, t in truth.items() if t == c and predicted.get(k) != c)
        prec = tp / (tp + fp) if tp + fp else None
        rec = tp / (tp + fn) if tp + fn else None
        f1 = (2 * prec * rec / (prec + rec)) if prec and rec else 0.0
        per[c] = {"tp": tp, "fp": fp, "fn": fn, "precision": prec, "recall": rec, "f1": f1}
    n = len(truth)
    found = sum(1 for k in truth if predicted.get(k) is not None)
    correct = sum(1 for k, t in truth.items() if predicted.get(k) == t)
    return {
        "per_class": per,
        "macro_f1": sum(per[c]["f1"] for c in classes) / len(classes),
        "accuracy": correct / n if n else None,
        "accuracy_found": correct / found if found else None,
        "found": found,
        "n": n,
    }


def config_dict(cfg: BenchConfig) -> Dict:
    d = asdict(cfg)
    d["tag"] = cfg.tag
    return d
