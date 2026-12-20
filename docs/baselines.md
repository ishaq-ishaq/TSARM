# Baseline comparison: feasibility notes (objective iv)

TSARM is evaluated against two systems named in the research proposal: **SANSA**
(Lehmann et al., 2017) and **RDFRules** (Zeman, Kliegr & Svatek, 2021). The
comparison harness ([`src/evaluation/`](../src/evaluation/)) provides a common
adapter interface; this note records the integration status and feasibility of
each baseline, which differs substantially.

## RDFRules — integrated and run ✅

RDFRules is actively maintained, ships a runnable release (a single 60 MB zip
with `bin/main`, `lib/`, `webapp/`), supports **batch processing** of JSON task
pipelines, and runs on Java 17.

Integration: [`scripts/rdfrules_mine.py`](../scripts/rdfrules_mine.py) builds the
pipeline `LoadGraph → Index → Mine → ComputeConfidence → ExportRules`, runs
`sh bin/main task.json result.json`, and writes a `rules.csv` for the harness.

Practical gotchas handled:

- **Workspace-relative paths.** RDFRules resolves every `path` against its
  workspace directory. The wrapper sets `RDFRULES_WORKSPACE` to a temp dir,
  symlinks the inputs in, and uses relative names.
- **Measure names.** Exported rules carry a `measures` *list*; confidence is
  `CwaConfidence` and the relative support proxy is `HeadCoverage` (RDFRules'
  `Support` is an absolute count).

Result (16 k-triple synthetic dataset, RDFRules 1.9.0, Java 17):

| System | Runtime | #Rules | Mean conf | Temporal metrics |
| --- | --- | --- | --- | --- |
| TSARM | 57.9 s | 4 | 0.81 | yes (persistence, drift) |
| RDFRules (AMIE+) | 82.3 s | 22 777 | 0.50 | no (snapshot-only) |

AMIE+ exhaustively enumerates logical Horn rules (many, lower mean confidence);
TSARM mines few focused transactional rules with temporal significance. Rule
**counts** are therefore not directly comparable, but **runtime** and **temporal
capability** are meaningful comparison axes.

## SANSA — integrated and run ✅

SANSA's association-rule miner is **AmieSpark**
(`net.sansa_stack.ml.spark.mining.amieSpark`), a distributed AMIE on Spark.

- It exists only in **SANSA 0.7.1** (Scala 2.11, Spark 2.x), the line
  contemporaneous with Lehmann et al. (2017); later releases (0.8.x–0.9.x)
  removed it.
- The **published 0.7.1 jar is on Maven Central**
  (`net.sansa-stack:sansa-ml-spark_2.11:0.7.1`, SHA-1
  `869e850ee97a3124e67724162f57269358cd8edb`), so no source build is needed.
  It runs unchanged in a separate runtime under `tools/sansa/` (git-ignored):
  Azul Zulu 8 (OpenJDK 8u492, Apple Silicon build; Temurin publishes no
  aarch64 macOS JDK 8) and Spark 2.4.8 for Hadoop 2.7, both checked against
  the publishers' checksums. TSARM's own Spark 4 environment is untouched.

Set-up (once)::

    mkdir -p tools/sansa/dl && cd tools/sansa/dl
    # https://repo1.maven.org/maven2/net/sansa-stack/sansa-ml-spark_2.11/0.7.1/sansa-ml-spark_2.11-0.7.1.jar
    # https://archive.apache.org/dist/spark/spark-2.4.8/spark-2.4.8-bin-hadoop2.7.tgz
    # https://cdn.azul.com/zulu/bin/zulu8.94.0.17-ca-jdk8.0.492-macosx_aarch64.tar.gz
    cd .. && tar xzf dl/zulu8.tar.gz && tar xzf dl/spark-2.4.8-bin-hadoop2.7.tgz
    export SANSA_HOME=$PWD
    export SANSA_CMD='python3 scripts/sansa_mine.py --input {input} --output {output} \
        --min-support {min_support} --min-confidence {min_confidence}'

Integration: [`scripts/sansa_mine.py`](../scripts/sansa_mine.py) pools the input
snapshots into one de-duplicated IRI graph (the same pooling as the AMIE
wrapper) and runs [`scripts/sansa/mine_rules.scala`](../scripts/sansa/mine_rules.scala)
through `spark-shell -i` (`local[15]`, 12 GB driver). AmieSpark has no `main`;
the driver follows the call sequence of the SANSA 0.7.1 example (`KB`,
`setKbGraph`, `setDFTable`, `Algorithm.ruleMining`). Thresholds: head coverage
≥ `--min-support`, PCA confidence ≥ `--min-confidence` (AmieSpark's own
pruning measure), at most 3 atoms.

Properties of AmieSpark 0.7.1 that shape the comparison (from its source):

- **No atoms with constants.** Only dangling and closing atoms are added
  (`KBObject.addDanglingAtom`, `addClosingAtom`); the "instantiated atom"
  operator named in its comments is not implemented. Rules of TSARM's form
  (`?a type C1 => ?a type C2`) cannot be expressed, so on class data its
  comparable-rule count is zero by construction.
- **Driver-side graph.** `KB.setKbGraph` collects every triple to the driver
  and builds six in-memory indexes plus relation-overlap tables.
- **Unconditioned joins.** Rule measures are evaluated with Spark SQL joins
  without join conditions, filtered afterwards
  (`spark.sql.crossJoin.enabled=true` is required).
- **Measures.** No body size is computed for rules with one body atom; for
  such a closed rule the body size equals the number of facts of the body
  relation, which the driver fills in to report standard confidence. Its PCA
  confidence for these rules is 1.0 (AMIE: 0.81 on the check below), so PCA
  values are not compared.

Correctness check (`results/sansa_baseline/validation/`): on a planted graph
(890 triples: `bornIn => livesIn` 0.81, `marriedTo` symmetric 0.97), AmieSpark
and AMIE 3.5.1 without constants return the same three rules with identical
support, head coverage and standard confidence.

Results (`results/sansa_baseline/`, details in `docs/experiment_records.md`):
on the class-membership data of all experiments (synthetic, DBpedia
`instance_types`, Wikidata P31) AmieSpark returns **0 rules**: none of TSARM's
rules is expressible without constants, and AMIE 3.5.1 without constants also
returns 0 rules on the same inputs. Runtime (pooled, mean of 3): 62.3 s on 16k
synthetic triples, 1,457.7 s on 160k, 12.9 s on DBpedia 5 %, 228.3 s on
Wikidata 0.1 %; on 1.6M synthetic triples and Wikidata 1 % (5.2M) the 12 GB
driver runs **out of memory** in every run. Run once per window it completes
synthetic, DBpedia and Wikidata 0.1 % (0 rules per window) and fails from the
second window of Wikidata 1 %.

Harness note: Spark 2.4's spark-shell driver can ignore SIGTERM; the harness
therefore SIGKILLs the whole process group when anything survives
(`src/evaluation/adapters.py`, `_kill_group`).

## AnyBURL — integrated and run ✅

AnyBURL-23-1x (Meilicke et al., VLDB Journal 2023; 3-clause BSD) from
<https://web.informatik.uni-mannheim.de/AnyBURL/>, jar in `tools/anyburl/download/`
(git-ignored; checksums in `tools/PROVENANCE_baselines_2026-12-20.txt`).
Wrapper: [`scripts/anyburl_mine.py`](../scripts/anyburl_mine.py), same contract as
the AMIE wrapper; run once per window with
`scripts/per_snapshot_baselines.py --systems anyburl`.

- IRIs are mapped to short ids before AnyBURL sees them (its rule syntax
  `r(X,c)` breaks on IRIs with commas or brackets) and mapped back afterwards.
- `THRESHOLD_CORRECT_PREDICTIONS = ceil(min_support * n_subjects)`: for rules
  `h(X,c) <= b(X,d)` the correct predictions are TSARM's absolute support.
- `SAMPLE_SIZE = n_subjects` (the only change from AnyBURL's defaults): with the
  default 2000, counts are capped at 2000 sampled groundings, a support
  threshold above that can never be met and confidences are estimates.
- Learning time 100 s per window (`--learn-seconds`); runtime therefore reflects
  the budget, not AnyBURL's speed.
- AnyBURL ends a normal run with exit code 1; success is judged by its rules file.

Results (`results/new_baselines/`): on synthetic 160k, DBpedia 5 %, Wikidata
0.1 % and 1 % it finds all of TSARM's rules with the same lifecycle class and
identical confidences where it reports a rule; its trajectories have gaps
(zero padding) where a rule is below the thresholds.

## gRosSo — integrated and run ✅

gRosSo (Tonon & Vandin, ICDM 2020; extended in KAIS 2022; GPL-3.0) from
<https://github.com/VandinLab/gRosSo>, sources in `tools/grosso/` (git-ignored).
The released code mines statistically robust *sequential* patterns (emerging
EP, descending DP, stable SP); its parameters are constants in the `main`
methods. [`scripts/grosso/GrossoRun.java`](../scripts/grosso/GrossoRun.java)
passes them as arguments and calls the authors' `executeThetaAll` unchanged.
Build: `javac -d tools/grosso/build -cp tools/grosso/src/gRosSo-master/lib/fastutil-8.3.1.jar tools/grosso/src/gRosSo-master/src/*.java scripts/grosso/GrossoRun.java`.

[`scripts/grosso_compare.py`](../scripts/grosso_compare.py) writes TSARM's fact
transactions of every window as SPMF sequences of one itemset (so patterns are
itemsets), runs EP/DP/SP with theta = TSARM's minimum support and the authors'
example parameters (delta 0.1, epsilon 0.01, alpha 0.1), maps each TSARM rule
`X => Y` to the itemset `X u Y`, and checks that gRosSo's frequencies equal
TSARM's support series (they do, exactly, on all four inputs).
