# Experiment records

Where the evidence for every reported result is kept. Result data live under
`results/` (git-ignored), one folder per experiment or dataset; this index is the
map. `results/REORGANISATION_LOG.txt` lists where each file was before the
folders were introduced (27 Nov 2026). Scripts still write new output to
`results/` itself. Every result JSON also embeds
its parameters, stage timings and a hardware fingerprint (CPU, memory, Python,
Java, Spark versions).

## E1: core scalability (development machine)

`results/E1_core_scaling/`: per-run CSV, summary CSV and JSON (with hardware) of each sweep, logs next to them.

## E2: multi-node scalability (8 cloud instances, eu-north-1)

`results/E2_cluster_scaling/`: `tsarm-aws-results.tgz` (as fetched from the
master node) and the unpacked `cluster_scaling_{strong,weak}_aws{.json,_runs.csv,_summary.csv}`;
node log `cluster_scaling_aws_e2-node.log`; the local standalone-cluster checks in
`local_cluster_checks/`. Every run records the number
of executors granted (0 mismatches in 30 runs). Gap: no instance-metadata
document was saved from the cloud provider; the node log and the hardware
fingerprint identify the instances.

## E3–E5 on synthetic data, DBpedia

Synthetic data and the bundled samples: `results/synthetic_and_samples/`
(`benchmark_*`, `quality_*`, `scale_test.csv`, `sample_temporal_rules.*`).
DBpedia: `results/dbpedia/` (`dbpedia_*` rules and logs, trajectory clusters
`clusters_dbpedia_*`, `dbpedia_sample5/` with three repeats and `timings.txt`,
`dbpedia_amie/OUTCOME.txt`: AMIE on the full releases, heap exhausted).

## Wikidata pilot on generated data

`results/wikidata_rehearsal/` (`wikidata_rehearsal.*`, trajectory clusters `clusters_rehearsal_*`).

## Wikidata (virtual machine, 4 vCPU / 28 GB, South Africa North)

All in `results/wikidata_azure/`, fetched from the VM and checked against the
VM's own checksums:

| File | Content | MD5 |
|---|---|---|
| `wikidata-results-run2.tgz` | final results: rules (1 %, 10 %, 10 % h=2, full), event candidates, sample exports, all step logs (incl. failed first attempts) | c846a7801b626ca60c5012be8e75ba54 |
| `wikidata-results-run1.tgz` | results as packed after the first chain run | e5ae4529e6e8514ad83624366dd9cd19 |
| `provenance-run2.tgz` | final provenance (below) | 08a76961737b4d378029a4040b024d86 |
| `provenance-run1.tgz` | provenance after the first chain run | 3874e360c2e56fc6c6ce6b10007e9e32 |
| `validation-records.tgz` | re-runs of the 1 % and 10 % samples with the anchored recount, comparison script and output (IDENTICAL) | 5364c78f1fdb4dc28582d792c315de59 |
| `vm-logs-final.tgz` | experiment, resource, download and extraction logs | e752309968f02bc6f35caf391e0d67b2 |
| `snapshots/*.tsv.gz` | the seven extracted snapshots (2.0 GB) | SHA-256 in `provenance/extracted.sha256` (all match) |

The provenance archive holds: the cloud provider's instance metadata (VM id,
size, region, image), `system.txt` (hardware, OS, Python, Java), `expected.tsv`
(the archive's published size and MD5 of every dump), `raw.md5` (MD5 of the
2021-01 and 2022-01 dumps on disk: MATCH), `extracted.sha256`, the git commit
and uncommitted diff of both checkouts, the crontab, copies of every log and
operational script, both code patches applied on the VM (`recount.patch`,
`dates.patch`) and `code-changes.log`, which states which run used which code.

Recorded limitations, stated rather than omitted:

* The raw dumps for 2017-01, 2018-01, 2019-01, 2020-09 and 2026-11 were deleted
  after extraction before checksums were recorded; for them only the size
  check of the download and the extraction logs exist.
* `pip-freeze.txt` lists the system Python, not the virtual environment the runs
  used; the Spark and Java versions of each run are in the result JSONs.
* The 1 % and 10 % (h = 1) sample runs used the first recount formulation;
  the later runs used the anchored recount. Both give identical output
  (`validation-records.tgz`).
* First chain run: three steps lost their JVM to the kernel's out-of-memory
  killer because a validation job ran alongside, and the full-data step failed
  on an impossible date (1973-04-31). All four were re-run (run 2); the failed
  logs are kept as `*.run1-failed.log`.

The VM was deallocated after the records were fetched; its disk is kept.

## Wikidata analysis (development machine)

`results/wikidata_analysis/`: trajectory clustering of the full-data rules
(`clusters_wikidata_full{,_shape}.{json,log}`) and the labels of the example
rules (`wikidata_full_example_labels.json`).

## Wikidata baseline comparison (development machine)

`results/wikidata_baselines/`: `run_e5_wikidata.sh` (exact procedure),
`e5_environment.txt`, `e5_progress.log`, `e5_s0001.log`, `e5_s001.log`,
`benchmark_wikidata_s0001{,_runs,_stats}.csv`, `benchmark_wikidata_s001{,_runs}.csv`,
inputs `in_s0001/`, `in_s001/` (with `sample.json`), the baselines' kept rule
files `amie_s0001/`, `rdfrules_s0001/` and TSARM's `tsarm_s0001_check.*`,
`tsarm_s001_check.*`.

## Rule judgements (E3) and reference events (E4) on Wikidata

Rule judgements, `results/annotation/`:

* `wikidata_full_sheet.csv` (299 of the 424 full-data rules) and
  `wikidata_s0001_sheet.csv` (the 3 comparable rules of the baseline
  comparison), each with `.meta.json`; filled by the researcher on 27 Nov 2026
  and kept exactly as saved. `RECORDS_NOTE.txt` records provenance notes on
  the filled sheets and a known gap in the sheet's labels column.
* First-pass scores: `wikidata_full_sheet.score.json` (first annotator alone,
  before the criterion was clarified: precision 0.438) and
  `wikidata_s0001_sheet.score.json`. Not the headline figure.
* Round 1, two annotators (protocol in `docs/annotation_guidelines.md`, Sec. 3C):
  `wikidata_full_second_annotator_sheet.csv` (blind 75-rule subsample, seed
  2026, second annotator) and `wikidata_full_sheet.second.score.json` (kappa
  0.067). The 34 disagreements were adjudicated jointly in
  `wikidata_full_adjudication_sheet.csv` (`.score.json`).
* Round 2, under the written criterion: `wikidata_round2_sheet_{researcher,second}.csv`
  (75 rules not in round 1, seed 20261128) and `wikidata_round2.score.json`
  (agreement 0.880, kappa 0.542, PABAK 0.76). The 9 disagreements were
  adjudicated in `wikidata_round2_adjudication_sheet.csv`.
* Final: `wikidata_final_precision.json` and `wikidata_final_labels.csv`
  (150 rules: precision 0.207, Wilson 95 % 0.150–0.278; 0.323 on rules over
  domain classes). The scoring scripts are in `scoring/`.
* The original sheets are kept exactly as saved. File origins and the
  annotators' statements are recorded in `RECORDS_NOTE.txt`.

Reference events, `results/events/`:

* `wikidata_candidates_{full,s010}.csv` (as proposed) and
  `..._review.csv` (as confirmed: `confirmed`, `source` = Wikidata revision,
  `note`); 93 of 139 and 14 of 19 confirmed.
* `event_rules_measured_full_w1.json`: `scripts/measure_event_rules.py`
  on the full data, one window per snapshot (per-window counts and confidence
  of every event rule, TS per sheet, timings, hardware); log and environment in
  `logs/measure_full_w1.log`, `logs/measure_full_env.txt` (83 min).
* `event_rules_measured_check_s001.json` + `logs/measure_check_s001.log`: the
  same procedure on the 1 % sample with two-snapshot windows reproduces the
  confidences of the mining run for 40 rules exactly (largest difference 0).
* `event_ts_summary.json`: TS 0.720 (67/93) full, 0.714 (10/14) 10 %; for each
  missed event, whether the consequent was a direct superclass of the
  antecedent in both snapshots (18 of 26), from
  `missed_event_classes_p279_edges.tsv` (best-rank P279 statements of the
  missed classes in every snapshot).
* `wikidata_full_ts.json`: scoring on the mining run itself (`propose_events.py score`) gives 0/93: 58
  events are at the first or last transition, and the others' rules are below
  the mining support threshold.

## Baselines run once per window (development machine)

`results/snapshot_baselines/`, driven by `run_all.sh` (environment in
`environment.txt`, progress in `progress.log`, logs in `logs/`):

* `scripts/per_snapshot_baselines.py` runs AMIE+ and RDFRules once on each of
  TSARM's windows (same snapshots, width, step and thresholds; 12 GB heap;
  1 h wall-clock limit per window) and compares the zero-padded trajectories
  with a TSARM export of the same inputs.
* `snapshot_baselines_<tag>.json` for `synthetic_160k` (4 windows, width 1;
  generated files `data/processed/synthetic_160k/`, md5 in `environment.txt`,
  TSARM export `tsarm_synthetic_160k.json`), `dbpedia_sample5` (2 windows),
  `wikidata_s0001` and `wikidata_s001` (6 windows each, inputs
  `results/wikidata_baselines/in_*`). Every window's raw output and command
  are kept in `snapshot_baselines_<tag>_runs/<system>/w<i>/`.
* Batch 2026-11-28 23:33Z to 2026-11-29 02:05Z, every step exit 0. Totals
  (AMIE+ / RDFRules / TSARM, seconds): synthetic 11.2 / 34.8 / 8.4,
  DBpedia 198.4 / 101.6 / 12.6, Wikidata s0001 116.8 / 82.5 / 19.2. On
  `wikidata_s001` both baselines finished windows 0 and 1 (AMIE+ 433.9 s and
  1,050.7 s; RDFRules 15.0 s and 18.7 s; 0 rules each, matching TSARM, whose
  three rules have confidence 0 there), then hit the 1 h limit in window 2
  (2019-01 + 2020-09, the first window where a TSARM rule appears); windows
  3 to 5 skipped (`--stop-after-timeout`). TSARM: 30.2 s for all six.

## Meta-class rule filter (development machine)

`results/wikidata_analysis/class_filter/`: `p279_2026-11.tsv` (best-rank
subclass-of edges of the 2026-11 snapshot), and the output of
`scripts/filter_rules.py` on the full-data export
(`..._filtered_p279_2026-11.json`: 332 of 424 rules kept;
`..._removed.csv`: 92 rules and the meta class behind each removal).
`results/annotation/wikidata_filter_precision.json`: on the 150 adjudicated
rules the filter removes 32, all judged not valid (precision of the rest
0.263).

## SANSA AmieSpark baseline (development machine)

`results/sansa_baseline/` (set-up and properties: `docs/baselines.md`). SANSA ML
0.7.1 (Maven Central jar, SHA-1 in `environment.txt`) on Spark 2.4.8 / Zulu 8,
`local[15]`, 12 GB driver, crossJoin on; same inputs, thresholds, widths, heap
and 1 h limit as the AMIE+/RDFRules runs. TSARM re-run alongside for paired
tests (warm-up + 3 rounds; `run_benchmark.py --repeats 3`). Every SANSA run's
output (failed ones from 2026-11-29 ~18:00Z on, suffix `-FAILED`) is kept in
`runs/<step>/<timestamp>/` (`SANSA_KEEP_DIR`).

* **Correctness check** (`validation/`): planted graph (890 triples); AmieSpark
  and AMIE 3.5.1 without constants return the same 3 rules with identical
  support, head coverage and standard confidence.
* **Runs.** Run 1 (`superseded_run1/`): side files counted as rules by the
  harness; counts wrong, discarded. Run 2 (`superseded_run2/`, `NOTE.txt`):
  after the 1.6M-synthetic SANSA warm-up timed out (12:58Z), its Spark 2.4
  driver JVM ignored SIGTERM and kept running as an orphan until killed at
  ~17:14Z, so every timing from ~13:58Z on ran next to a second Spark job;
  discarded. Harness fixed (SIGKILL of the whole process group, regression
  test). AMIE 3.5.1 and RDFRules 1.9.0 JVMs were checked with the old signal
  sequence and exit on SIGTERM, so earlier baseline runs are unaffected.
  Synthetic 16k/160k and the check are from run 2 before 12:58Z (clean);
  all other figures from run 3 (`run_sansa_rerun.sh`, 17:25Z to 19:49Z, a
  guard killing stray Spark 2.4 JVMs before each step; none found).
* **Pooled** (`benchmark_<input>{,_runs,_stats}.csv`; mean ± sd of 3 rounds):

  | Input | Triples | SANSA | TSARM | paired |
  |---|---|---|---|---|
  | synthetic n2000 | 16,000 | 62.3 ± 3.1 s, 0 rules | 3.7 ± 0.7 s, 4 | Wilcoxon p=0.25 (n=3) |
  | synthetic n20000 | 160,000 | 1,457.7 ± 28.2 s, 0 | 4.2 ± 0.3 s, 4 | t p=0.0001 |
  | synthetic n200000 | 1,600,000 | out of memory (303–430 s) | 7.6 ± 2.1 s, 4 | – |
  | DBpedia 5 % | 772,160 | 12.9 ± 0.5 s, 0 | 4.2 ± 0.3 s, 2 | t p=0.003 |
  | Wikidata 0.1 % | 519,164 | 228.3 ± 29.7 s, 0 | 6.4 ± 1.3 s, 3 | t p=0.005 |
  | Wikidata 1 % | 5,191,576 | out of memory (200–349 s) | 15.8 ± 1.2 s, 3 | – |

  Out of memory = `java.lang.OutOfMemoryError` (GC overhead limit / heap
  space) in the driver JVM, Spark exit 52 / ExecutorLostFailure, in the
  warm-up and all three rounds. TSARM times here are lower than in E5 on the
  same inputs (Wikidata 1 %: 53.8 s on 2026-11-27); each comparison uses its
  own paired runs.
* **Once per window** (`snapshot_baselines_<tag>.json`, `_runs/`): synthetic
  160k 4/4 windows (446.9–495.3 s each, 1,880.6 s total), DBpedia 5 % 2/2
  (22.9 s), Wikidata 0.1 % 6/6 (212.8 s); Wikidata 1 %: window 0 ok (843.6 s),
  windows 1–5 out of memory. 0 rules in every completed window; 0 of TSARM's
  rules found, so no lifecycle class recovered.
* **Controls** (`control/`, `run_control.py`, `control_results.json`):
  (a) SANSA alone on synthetic 1.6M (20:24Z): out of memory again at the same
  stage (86) after 2,832.6 s (log `control/sansa_keep/*-FAILED/`);
  (b) AMIE 3.5.1 without constants (AmieSpark's rule language), same pooled
  inputs and thresholds: 0 rules on all six inputs (0.4–7.7 s). SANSA's empty
  output follows from its rule language, not from a defect of the run.

## 2026-12-02 — Recount ablation and drift-versus-slope comparison

**Recount ablation** (`scripts/ablate_recount.py`; results `results/ablation_recount/`,
logs `logs/ablation_s001.log`, `logs/smoke_s0001.log`, environment `environment.txt`).
Apple M5 Pro, 15 cores, 12 GB driver heap, Spark 4.0.3, Java 17; main 6952407 plus the
new script. Wikidata 1 % sample of the 7 snapshots in `results/wikidata_azure/snapshots/`
(25,360,555 statements, 4,784,796 transactions, 6 windows of 2 snapshots), class items
h = 1, σ 0.01, γ 0.5, τ 0.70. Transactions materialised once; mining and recount repeated
after one discarded warm-up.

| Stage | Time (mean ± sd, 3 runs) |
|---|---|
| load | 145.7 s (once) |
| items | 98.1 s (once) |
| mining (bounded miner) | 140.9 ± 5.7 s |
| recount | 22.3 ± 2.4 s (5.5 % of the 407 s run) |

Recounted output identical to `results/wikidata_azure/run2/results/wikidata_temporal_rules_az_s001.json`
(426 rules, same classes, max confidence difference 0.0). Zero padding instead of the recount:
66/426 rules change class (padded transient → emerging 23, decaying 18, stable 7,
intermittent 2; stable → emerging 11, all with confidence ≥ τ but support < σ in the last
window; others 5), 91 drifts and 70 persistence scores differ; 326 of 2,556 rule-windows
padded with 0 although the confidence is positive. Smoke run on the 0.1 % sample (1 repeat):
mining 54.9 s, recount 3.3 s, 56/427 classes change.

**Drift versus least-squares slope** (`scripts/drift_vs_slope.py`; no Spark;
`results/drift_vs_slope/drift_vs_slope_wikidata_full.json`). Full-data rules (424): with the
slope in place of the drift and the same thresholds, 37 of the 199 non-transient rules change
class, none reverses direction, Pearson r = 0.94 (0.93 on non-transient rules); 30 of the 37
are below τ in the first and last windows. Of the 67 stable rules, 7 have confidence ≥ τ in
every window and 47 only in intermediate windows; volatility ≤ 0.061 for the 7 and ≥ 0.105
for the other 60.

## 2026-12-20 — AnyBURL and gRosSo baselines (development machine)

Apple M5 Pro, 15 cores, 24 GB, OpenJDK 17; `results/new_baselines/` (`run_all.sh`, `environment.txt` with
tool and input checksums, `progress.log`, `logs/`). Same inputs, windows and thresholds as the per-window
baselines above. Tools: AnyBURL-23-1x jar md5 35ad2ebdca808420b7d171409daf4fa3; gRosSo master
(commit 8877285e2c) zip md5 7b8eb88665b1303e7f83b5e688857076 (`tools/PROVENANCE_baselines_2026-12-20.txt`).

**AnyBURL, once per window** (learning time 100 s per window, `SAMPLE_SIZE` = number of subjects, threshold on
correct predictions = ceil(σ × subjects), confidence threshold γ; single run):

| Input (windows) | Total runtime | TSARM rules found / same class | Max confidence difference |
|---|---|---|---|
| Synthetic 160k (4) | 413.0 s | 4/4, 4/4 | 0.0 |
| DBpedia 5 % (2) | 209.1 s | 2/2, 2/2 | 0.0 |
| Wikidata 0.1 % (6) | 621.5 s | 3/3, 3/3 | 0.0 |
| Wikidata 1 % (6) | 642.9 s | 3/3, 3/3 | 0.0 |

Rules below the thresholds in a window are missing (zero padding): drift −0.333 instead of −0.266 (synthetic
Class1 ⇒ Org1), −0.208 instead of −0.124 (Org1 ⇒ Class1), +0.207 instead of +0.115 (DBpedia Person ⇒ owl:Thing).

**gRosSo** (EP/DP/SP via `executeThetaAll`, θ = σ, δ 0.1, ε 0.01, α 0.1; one itemset per sequence):

| Input | EP / DP / SP patterns | Runtime (3 modes) | Export | Support check |
|---|---|---|---|---|
| Synthetic 160k | 0 / 0 / 10 | 1.25 s | 0.27 s | max diff 0.0 (8 values) |
| DBpedia 5 % | 1 / 1 / 19 | 1.86 s | 2.10 s | max diff 0.0 (4 values) |
| Wikidata 0.1 % | 0 / 0 / 3 | 1.87 s | 1.50 s | no shared itemsets |
| Wikidata 1 % | 0 / 0 / 4 | 7.56 s | 16.21 s | no shared itemsets |

TSARM class vs gRosSo class of the itemset X ∪ Y: synthetic stable → SP, decaying → none (support 0.20, 0.20,
0.04, 0.04 does not fall at every step), transient → SP and none; DBpedia stable → SP, emerging → SP (support
0.011 → 0.020 while confidence 0.093 → 0.207); Wikidata (both samples) emerging → none, transient → none (not
frequent in the first two windows).

## 2026-12-20 — Drift tests, ground-truth benchmark, window width (development machine)

Apple M5 Pro, 15 cores, 24 GB, OpenJDK 17, PySpark 4.0.3; code on branch `drift-significance`
(base main 413ae7b; `src/metrics/significance.py`, `src/evaluation/lifecycle_benchmark.py`,
`scripts/drift_significance.py`, `scripts/benchmark_lifecycle.py`, `scripts/compare_widths.py`).

**Drift tests** (`results/drift_significance/`; Agresti–Caffo difference of c_1 and c_n, shifted null at
m = ε(n−1), TOST for stable/intermittent, Benjamini–Hochberg per family, α = 0.05). TSARM was re-run on the four
comparison inputs (`runs/`, same parameters as the published reports): rules and confidences identical
(max difference 0.0). Synthetic 160k: decaying and stable claims confirmed. DBpedia 5 %: emerging confirmed (drift
0.115, 95 % CI [0.109, 0.121]); stable Thing ⇒ Person not confirmed (q = 0.062; CI of drift up to 0.0525 > ε).
Wikidata 0.1 % / 1 %: the emerging rule is not testable (antecedent absent in w0, w1).
Full Wikidata: the 424 published rules recounted on the 7 snapshots (`logs/full.log`, `logs/full_env.txt`;
13:58–16:18 UTC, 140 min; scratch peak ≈ 160 GB); confidences identical to the published run (max difference 0.0).
Of 199 drift claims, 87 confirmed (emerging 34/84, decaying 29/31, stable 17/67, intermittent 7/17); 89 not
testable (antecedent absent at an end: 44 emerging, 2 decaying, 43 stable/intermittent), 23 testable but not
confirmed. Every claim with ≥ 6 antecedent entities in both end windows was confirmed; every unconfirmed claim has
≤ 5 at one end.

**Ground-truth benchmark** (`results/lifecycle_benchmark/`; `summary.json`, `config_*.json`, `logs/`). Planted
rules with known population trajectories (100 per dataset, 20 per class), width 1, σ 0.001, γ 0.3. Snapshot files
deleted after each configuration (md5 in each `config_*.json`; regenerated exactly from the configuration).
- Default (n = 4, 7, 10 × seeds 1–5; 200k entities; classes 200–3,000 entities; margins 0.08 / 0.05): 1,363 of
  1,500 found. True class among found: TSARM 1.000, TSARM with tests 0.994, per-window zero padding 0.953 (64
  errors, all among the 767 threshold-crossing rules), gRosSo 109 reported, 0 trend claims. Trend claims
  correct/made: 576/576, 568/568, 563/607. Mean |drift error|: 0.0035 vs 0.0238 (crossing rules 0.0038 vs 0.0399).
  Run 17:45–17:51 UTC.
- gRosSo grid (`grosso_grid/`, n4_s1 and n7_s1): ε 0 / α 0.005, ε 0 / α 0.02, ε 0.001 / α 0.005 — no EP or DP
  pattern in any. gRosSo's bound μ ≈ 0.0041 at ≈ 190k transactions (EP.java computeMaxDev).
- Large classes (`large_patterns/`; n = 4, 7 × seeds 1–5; 1M entities; 10 rules per dataset, classes 4–8 %;
  σ 0.005; gRosSo ε 0, α 0.01): 95 of 100 found; TSARM, tests and padding all 1.000; gRosSo 26 reported, trend
  claims 8/11; drift error 0.0005 vs 0.0103.
- Small classes (`hard_regime/`; as default with classes 20–200 entities, margins 0, σ 0.00005): 1,459 found;
  observed class = true class for 94.1 %. True class among found: TSARM 0.939, with tests 0.851, padding 0.921.
  Trend claims: 549/572, 400/400, 551/604; recall of true trends 0.915 / 0.667 / 0.918. gRosSo reported none.

**Window width** (`results/window_width/`; `run_all.sh`, `environment.txt`, `progress.log`,
`compare_widths_s001.json`): 1 % Wikidata sample, class items, h = 1, σ 0.01, γ 0.5. Width 1: 7 windows, 244 rules,
5.1 min; width 2: 426 rules (identical classes to the published s001 run), 5.3 min; width 3: 5 windows, 423 rules,
4.7 min. Shared with width 2 / same class: width 1 233 / 124 (53 %), width 3 395 / 117 (30 %). Ever reliable agrees
627/628; sign of net change agrees 412/416 (|net change| > 0.1 at both widths); net-change correlation 0.76 / 0.83.
196 of the 223 transient → emerging/decaying changes at width 3 are rules reliable in exactly one window at both
widths (RPS 1/6 vs 1/5).

**Lower support on the fact-item samples** (`results/lower_support/`): σ 0.005 / 0.002 give 4 / 6 rules on the
0.1 % sample and 4 / 7 on the 1 % sample (3 at σ 0.01), so a larger per-window baseline comparison on these inputs
was not run; the benchmark provides it.

**Check of the zero-padded variant against the real miners** (2026-12-21, `results/lifecycle_benchmark/anyburl_check/`;
benchmark dataset n7_s1 regenerated, md5 identical to the benchmark run). In the benchmark above, "per-window zero
padding" is computed from TSARM's own per-window rules, not by running the baselines. Run once per window on n7_s1:
AnyBURL (100 s per window, 7 windows of about 104 s) and AMIE+ (34-43 s per window) each found 184 of TSARM's 184 rules and
all 91 found planted rules, with the class of the zero-padded variant for 91/91 and the same drift (max difference 0.0 and
1.6e-10). Over the 184 rules, 161 have TSARM's class. RDFRules (143-170 s per window): 184/184 found, 161
with TSARM's class; 91/91 planted rules as the zero-padded variant, drift difference 0.0 (a first attempt failed because
RDFRULES_HOME was not set, `logs/rdfrules-nohome-failed.log`).

## 2026-12-21 — Release-level measurement of the mined rules (cloud VM)

`scripts/release_level.py` (commit 7dda087): rules mined in windows are recounted exactly in every single release;
class, drift and tests are computed on the release series with unchanged thresholds (τ 0.70, ε 0.05 per transition,
persistence as a fraction of the releases), fixed before the runs. Azure Standard_DS12_v2 (4 vCPU, 28 GB), Ubuntu,
OpenJDK 17.0.21, PySpark 4.0.3, 20 GB driver; `results/release_level/run/` (`env.txt` with input sha256, `go.sh`,
`progress.log`, logs, outputs; archive md5 c0c9ba7f..., identical on VM and development machine). A first attempt at the 1 %
run on the development machine was stopped before completion (memory exhausted by other programs;
`results/release_level/logs/s001-stopped-mac.log`); it gave no results.

**1 % sample** (12:21–13:06 UTC, recount 2,651 s; union of the width 1, 2 and 3 rules = 465). Check: width-1 export and
release series identical (max difference 0.0). Same class at window and release level: width 1 244/244 (by definition),
width 2 298/426, width 3 44/423. Candidates shared: 1&2 233, 1&3 220, 2&3 395. Reliable in at least one release: width 1
242/244, width 2 282/426, width 3 268/423. The rules that only a wider window proposes meet the support and confidence
thresholds in no single release (otherwise width 1 would have found them).

**Full data** (13:06–16:23 UTC, recount 11,850 s; the 424 published rules, width 2). Same class 272/424. Release-level classes:
transient 292, emerging 47, decaying 7, stable 9, intermittent 69 (window level 225 / 84 / 31 / 67 / 17). Window-level
emerging rules that are not reliable in the latest release: 45 of 84. Rules reliable in no release: 128 (window level: transient 112,
intermittent 10, decaying 3, emerging 3); for 107 of them the confidence is below 0.1 in every release. Drift tests at
release level: 38 confirmed of 132 claims (emerging 15/47, decaying 5/7, stable 4/9, intermittent 14/69). Class kept when one
release is left out: 86–95 %. Release-level class equal on the 1 % sample and the full data: 407/424.

## 2026-12-21/22 — Full Wikidata at width 1 (main setting from now on; cloud VM)

Decision (proposal amendment 7, local): width 1, step 1 is the main setting of the full Wikidata experiment; the published
width-2 run is kept as a comparison. Azure Standard_DS12_v2, same data (sha256 in `env.txt`), code 7dda087, 22 GB driver,
all other parameters as the published run (σ 0.01, γ 0.5, τ 0.7, h 1, best rank). `results/release_level/full_w1/run_w1/`
(`go.sh`, `env.txt`, `progress.log`, `full_w1.log`, export JSON/CSV; archive md5 7d230ba9..., identical on VM and
development machine). 17:54–22:02 UTC: load 1,370 s, mine + metrics 13,454 s, total 14,825 s (width 2: 19,867 s).
The automatic deallocation after the fetch timed out (Azure management API); the VM was deallocated by hand at about 02:00 UTC
on 22 Dec, then the disk returned to Standard_LRS.

264 rules: transient 123, emerging 45, decaying 25, stable 7, intermittent 64. Against the 424 width-2 rules: 233 shared
(124 with the same class), 31 only at width 1 (19 decaying, 10 transient, 2 stable), 191 only at width 2 (127 reliable in no
single release). On the shared rules the confidences equal the release-level recount (max difference 0.0) and all 233 have
its class. Emerging rules reliable in the latest release: 43/45; decaying rules reliable in the first: 25/25. Reliable in
no release: 6. 1 % sample at width 1 vs full: 244 shared of 264, 235 same class.
Drift tests (`results/drift_significance/drift_significance_wikidata_full_w1.json`): emerging 14 of 45 confirmed (18
testable), decaying 18/25 (20), stable 4/7 (4), intermittent 11/64 (16); 11 testable claims not confirmed, all with at most
5 antecedent entities at one end (9 with 1).

**E3 for width 1**: 79 of the 264 rules are among the 150 adjudicated rules (17 valid). The other 185 are judged in round 3
by both annotators independently (blind sheets `results/annotation/round3/`, `make_round3.py` in `scoring/`, seed
20261222, md5 8a4f8326... identical blank sheets; one missing English label, Q15978631, set to 'Homo sapiens' as in round 2), so that the precision of the width-1 output is a census of all 264.
Analyses of the width-1 run (`results/release_level/full_w1/analysis/`, development machine, no Spark): `analyse_w1.py`
(applied first to the published width-2 export, where it reproduces the published numbers: thresholds 93.6–100 % kept,
transient 213–246, emerging 78–88, 2,544 confidences 92 % outside [0.1, 0.9], stable 7 every window / 47 intermediate) →
width 1: 89.8–100 % kept, 1,848 confidences 93 % outside [0.1, 0.9], stable 1 every snapshot / 5 intermediate (volatility
0.024 vs ≥ 0.295), 1 % sample 244 shared, 235 same class, no event rule among the mined rules. `drift_vs_slope_full_w1.json`:
27 of 141 non-transient rules change class with the slope, all below τ at both ends, r = 0.92 (non-transient), no reversal.
Meta-class filter (`filter_rules.py`, same edges and roots): 223 of 264 kept. `labels_w1.json`: English labels (Wikidata API).
Figure 5 of the paper redrawn from the width-1 export (still waters ⇒ landform, scientific publication ⇒ article,
article ⇒ reference work entry, article ⇒ scholarly work, article ⇒ non-fiction).

## 2026-12-22/23 — Width-1 consistency runs and discovery test (cloud VM)

Reason: the main Wikidata setting is now width 1; the per-window baseline comparisons, the gRosSo comparison and the
recount ablation used width 2. They are re-run with windows of one snapshot, all systems on the same VM
(Standard_DS12_v2, 4 vCPU, 28 GB; disk StandardSSD while running). Tools and inputs copied from the development machine:
bundle `w1-baselines-bundle.tgz` md5 cf2046c5... (AMIE 3.5.1, RDFRules 1.9.0, AnyBURL 23-1x, gRosSo build, SANSA ML 0.7.1 +
Spark 2.4.8; DBpedia 5 % sample; Wikidata 0.1 % / 1 % N-Triples; md5 checked on the VM) and `w1-synth.tgz` (synthetic 160k).
SANSA's Java 8 is Ubuntu's OpenJDK 1.8.0_514 (the development machine used Zulu 8 for macOS). Script `go_w1b.sh`
(md5 a9eecaf0...) in `~/TSARM-rel` at 81a56df: TSARM width 1 on the four inputs, then AMIE+, RDFRules, AnyBURL, SANSA once
per snapshot (12 GB heap, 1 h per window, stop a system after its first time-out) and gRosSo, then the recount ablation at
width 1. Started 05:50 UTC. `env.txt` holds versions and input checksums.
First results: TSARM with windows of one snapshot finds no rule on the DBpedia 5 % sample (fewer than 0.7 % of its
entities have more than one type in any release: 861 / 1,587 / 1,621 of about 250,000), so the two DBpedia rules of the
width-2 runs exist only in windows that merge two releases. On the Wikidata 0.1 % and 1 % fact-item samples it finds one
rule (review article ⇒ scholarly article; intermittent on 0.1 %, where the antecedent has no instance in 2026-11, emerging
on 1 %); the other two width-2 rules do not hold in any single snapshot.
Discovery test (`go_disc.sh`, md5 bda836c8..., clone `~/TSARM-disc` at 5fe34b7 with the new `--min-count`/`--max-len`):
starts after `go_w1b.sh` finishes; class items, h = 1, width 1, γ 0.5, τ 0.7, rules of two items, absolute minimum support
of 10 entities on the 1 % sample, then (if that gives fewer than 30,000 rules) 1,000 entities on the full data.
Of the 93 confirmed events, all have at least 1,000 entities with the rule where it holds and 56 have confidence ≥ 0.5 there.
The VM's daily auto-shutdown was moved from 11:16 to 04:00 UTC for these runs. On this boot the old `@reboot` entries ran
the November experiment chain again; every step was skipped and `wikidata-results.tgz` kept md5 c846a780...
Trajectory clustering of the width-1 rules (`results/release_level/full_w1/analysis/clusters_full_w1*.json`, development
machine): best k = 8, silhouette 0.610 / ARI 0.292 (level and shape), 0.654 / 0.338 (shape only).
`go_w1b.sh` finished 22 Dec 16:45 UTC (ALL-DONE). Per-window results (sum over windows, single run, VM):
synthetic 160k (4 windows): TSARM 37.6 s, AMIE+ 88.3, RDFRules 187.7, SANSA 12,634.7 (0 rules), AnyBURL 411.7, gRosSo 2.4;
AMIE+/RDFRules/AnyBURL 4/4 rules, same classes, confidence differences < 1e-9; padded drift −0.333 vs −0.266 and −0.208 vs
−0.124 (same as the width-2 table). DBpedia 5 % (3): TSARM 40.0 s / 0 rules; AMIE+ 757.8 s, AnyBURL 316.2, SANSA 132.5:
0 rules; RDFRules 90.7 s, 3,831 / 5,399 / 5,448 rules, all with an entity constant, 0 comparable; gRosSo 7.0 s.
Wikidata 0.1 % (7): TSARM 44.7 s; AMIE+ 466.8, RDFRules 259.8, AnyBURL 724.1: TSARM's rule in 2020-09, 2021-01, 2022-01 with
identical confidence, same class (intermittent); SANSA 434.2 s, 0 rules; gRosSo 5.2 s (1 SP pattern; intermittent not comparable).
Wikidata 1 % (7): TSARM 86.0 s; AMIE+ 205 + 1,321 + 3,569 s (0 rules) then time-out in 2020-09; RDFRules 10 + 16 + 20 s then
time-out; SANSA 478 + 1,490 + 2,279 s (0 rules, no OOM on this machine) then time-out; AnyBURL 768.9 s, rule found in
2020-09/2021-01/2022-01 (conf 1.0 = TSARM) but not in 2026-11 (2 entities) → padded class intermittent vs TSARM emerging;
gRosSo 33.2 s, no EP/DP pattern (support 0, 0, 0, ~0.024 × 3, 1.7e-6).
Recount ablation, 1 % sample, width 1 (warm-up + 3 runs): 244 rules; mining 154.8 ± 1.5 s, recount 28.7 ± 0.6 s
(load 561.7 s, items 125.8 s; recount = 3.3 % of 872 s); 186 of 1,708 rule-window pairs padded with 0 had positive
confidence; 45 rules (18 %) change class (padded → recount: transient → emerging 17, intermittent 6, decaying 3, stable 3;
intermittent → emerging 9, stable 2; stable → emerging 3, decaying 2); emerging 16 padded vs 45 recount.
Discovery test: 1 % sample with minimum 10 entities: 8,419 rules (13 min). Full data with minimum 1,000 entities, run 1
(22 Dec 17:01–21:48 UTC) FAILED after mining, in `recount_candidates` (localCheckpoint of the counts):
SparkOutOfMemoryError 'No enough memory for aggregation' with 32 shuffle partitions, 22 GB driver; log renamed
`run_disc/logs/full_mc1000.run1-failed.log`. The development machine's watcher had stopped polling at 19:01 UTC (the
machine slept), so the failure was found only after the VM's 04:00 UTC auto-shutdown. VM restarted 23 Dec ~06:05 UTC;
run 2 (`go_disc2.sh`, md5 9b771979...; same command, `TSARM_SHUFFLE_PARTITIONS=256`; `progress2.log`, `env2.txt`) started
06:11 UTC. The watcher now runs under `caffeinate -i`.
Run 2 finished 23 Dec 11:27 UTC (exit 0): load 1,379.4 s, mine + metrics 17,538.7 s, total 18,926.8 s (5.3 h); 7,828 rules
(transient 5,095, emerging 1,195, decaying 336, stable 345, intermittent 857). The development machine's watcher fetched
`vm-runs-2026-12-22.tgz` (md5 2ba16f7ad683ab257098fb3755e20efd on the VM and the Mac; holds `run_w1b`, `go_w1b.sh`,
`run_disc`, `go_disc.sh`, `go_disc2.sh`) to `results/release_level/vm_2026-12-22/`, then deallocated the VM and set the OS disk
to Standard_LRS. Rules export md5 see below.
Scoring (`results/release_level/vm_2026-12-22/TSARM-disc/analysis/`, development machine): `match_disc_events.py` (same
scoring as `measure_event_rules.py`, ε 0.05; applied first to the main width-1 export, where it gives the known 0 of 93)
→ 34 of the 93 confirmed events among the mined rules (22 emergences, 12 decays), 32 detected (21 / 11); TS over all
93 = 0.344. Of the other 59: 29 never reach 1,000 entities with confidence ≥ 0.5 in any snapshot (from
`results/events/event_rules_measured_full_w1.json`); 30 events (28 distinct rules) do, but the two classes are related by a
direct best-rank P279 edge in at least one snapshot (27 rules: consequent a parent of the antecedent; 1 rule, Q19902850 ⇒
Q112765848: consequent a subclass of the antecedent in 2026-11), so the miner prunes the pair per window and drops rules
taxonomic in any window (`unmined_event_rules_hierarchy.json`; P279 scan of the extracted snapshots in `p279_scan/`).
Rules export wikidata_temporal_rules_full_mc1000.json md5 44aca3cbff13613a2182799736058a5f.

Discovery test, run 3 (24 Dec 2026; `results/release_level/vm_2026-12-24/`). Purpose: trade-off between events found and
rules returned. Offline check first (from `results/events/event_rules_measured_full_w1.json`): the number of event rules
reaching rule count ≥ m and confidence ≥ 0.5 in some snapshot is 62 for every m from 1,000 down to 5, so the 29 events that
mining never reaches fail on confidence, not support (support relative to the antecedent class would add none); at
confidence 0.3 / 0.2 / 0.1, 72–73 / 81 / 86 rules become feasible. New option (commit 429d7c5, branch drift-significance):
`mine_temporal(..., taxonomic_filter="window")` / `--taxonomic-filter window` keeps the bounded miner's per-window ancestor
pruning but does not drop a rule from all windows when it is taxonomic in one (test
`test_taxonomic_filter_window_keeps_rules_across_a_hierarchy_change`; 189 tests pass).
VM tsarm-data (DS12_v2, OS disk StandardSSD_LRS for the run), fresh clone `~/TSARM-disc3` at 429d7c5; `go_disc3.sh`
(md5 e000802713e04e875a036a2ad55a0b1b; `TSARM_DRIVER_MEMORY=22g`, `TSARM_SHUFFLE_PARTITIONS=256`; env + snapshot sha256 in
`run_disc3/env.txt`, identical to the provenance hashes) ran `run_wikidata_temporal.py --width 1 --min-count 1000 --max-len 2
--min-confidence 0.2 --taxonomic-filter window --tau 0.7 --tag full_mc1000_c02_win`, 06:20:29–12:41:35 UTC, exit 0:
load 1,519.7 s (539,113,217 statements), mine + metrics 21,272.9 s, total 22,803.2 s (6.3 h); 11,130 rules.
Exports: `wikidata_temporal_rules_full_mc1000_c02_win.json` md5 3f853011e95be40233d50743e2b5b664, `.csv` md5
a091d09e4f1183e910cb21424af9545d. Archive `vm-disc3-2026-12-24.tgz` md5 a545ae4a9392d592d114ff50fba105dc (VM and Mac).
Transfer: the development machine's watcher (`analysis/watcher_finish_disc3.sh`) uploaded to tsarmxfer2611 (HTTP 201) but
its download from southafricanorth timed out ("Read timed out"), so it left the VM running as designed; the archive was
copied server-side to tsarmxferfr2611 and fetched with resumable curl (md5 match), then the VM was deallocated
(~14:30 UTC) and the OS disk set to Standard_LRS.
Analysis (`analysis/discovery_curve.py`, md5 8686eb6c...; output `discovery_curve.json`, md5 5c594b9d...): stricter settings
derived exactly from the superset (lifecycle depends only on the confidence series): keep a rule if some window is emitted
with confidence ≥ c; "any" filter additionally drops rules whose pair is a direct best-rank P279 edge in any snapshot
(`p279_all/`, extracted locally from the published snapshots). VALIDATION: conf 0.5 + any vs run 2's 7,828-rule export:
identical rule set, 0 lifecycle and 0 emitted mismatches, max confidence difference 0.
Results (rules / events among rules of 93 / detected, ε 0.05), filter any | window:
0.5: 7,828 / 34 / 32 | 8,155 / 42 / 35;  0.4: 8,653 / 39 / 37 | 9,017 / 48 / 40;
0.3: 9,512 / 43 / 41 | 9,918 / 52 / 44;  0.2: 10,671 / 49 / 47 | 11,130 / 59 / 50 (TS 0.538; transient 8,094 of 11,130).
Misses at 0.2 + window (`analysis/miss_decomp.py`, output `miss_decomp_output.txt`): 9 events never reach 1,000 entities
with confidence ≥ 0.2; 25 relate the classes by the hierarchy in every snapshot where they reach the thresholds (19 direct
P279 parent; 6 consequent a transitive subclass of the antecedent, which the per-window ancestor pruning removes in both
directions). Recount-detected among these: 50 + 5 + 12 = 67 (matches TS 0.72). At the default setting the 30 hierarchy
misses split into 21 with a direct edge in every feasible snapshot, 8 in some, 1 reverse (Q19902850 ⇒ Q112765848).
Paper: Table tab:discovery + events paragraph (sec:sens), discussion "Measuring change versus discovering it" and
conclusion updated; framework sentence on the optional per-window filter.

## 2026-12-24/25: Wikidata scaling on real data (cluster and single machine)

Purpose: real-data evidence for scalability (paper sec:scaling). Main setting (width 1, σ 0.01, γ 0.5, τ 0.7, h 1, best
rank). Runtime = load_s + mine_and_metrics_s (export excluded). Results in `results/wikidata_scaling/` (git-ignored);
analysis `analysis/scaling_analysis.py` (md5 2199885e2219dde0ee0d09a959d1c801) -> `analysis/scaling_analysis.json`
(md5 d6a2041127d361cf45205a4ce50e6896).

**Cluster** (AWS eu-north-1): 8 x m7i-flex.large (2 vCPU, 8 GB; Intel Xeon Platinum 8488C), one master + 7 workers
(2 cores, 6 GB each), Spark 4.0.3 standalone, OpenJDK 17.0.21.1. Kit: `scripts/cluster/aws_wd_launch.sh`,
`aws_wd_node.sh`, `aws_wd_experiments.sh` (commits 4a0542e, 9030f5d). Snapshots downloaded from the published Zenodo
dataset (10.5281/zenodo.24782646) and sha256-verified on every node; cluster ready 22:04:38 UTC 24 Dec. Per run:
`TSARM_DRIVER_MEMORY=5g`, 256 shuffle partitions, `spark.executor.cores=2`, `spark.executor.memory=5g`,
`spark.cores.max=p`; env, instance metadata, cluster JSON and sha256 per run in `<run>/env.txt`, granted executors in
`<run>/executors.json` (every run got exactly p cores, 2.5 GB per core).
Run 1 (code 4a0542e, no repartition): pilot (10 %, 14 cores) exit 0, 764.1 s, 264 rules; full_p14 FAILED 22:45:09 UTC
(executor OOM / Java heap space in stage 26-27 during `localCheckpoint` in `mine_temporal`: the 7 compressed snapshots were
cached as 7 partitions); full_p8 stopped by operator. Kept as `full_p14.run1-failed/`, `full_p8.run1-stopped/`.
Fix: `--input-partitions` (commit 9030f5d) repartitions the loaded statements before caching; run 2 used 256.
Run 2 (master at 9030f5d; workers at 4a0542e, `src/` identical): pilot2 (10 %) 809.7 s, 264 rules, identical to the pilot
(same keys, classes and confidence series). Then (statements, load / mine / total s, rules, JSON md5):
full_p14: 539,113,217, 680.2 / 4,084.5 / 4,764.7, 264, 767deec4bd947e6784167e0ae61c3b9f
full_p8:  539,113,217, 877.3 / 7,011.4 / 7,888.7, 264, fb8751b6b08270e8e3136a29e729f6a7
full_p4:  539,113,217, 1,518.0 / 13,987.8 / 15,505.8, 264, 714ec6d5d47a7ff26a458ed539270eb3
s050: 279,656,736, 441.5 / 2,213.8 / 2,655.3, 264, 9fb019f4...;  s025: 149,880,099, 367.7 / 1,181.4 / 1,549.2, 264, 8c334987...
pilot2 (10 %): 72,072,411, 288.5 / 521.2 / 809.7, 264, 0c754d80...;  s001: 25,360,555, 223.7 / 166.1 / 389.8, 244, 881652bf...
Full-data rules identical at 4/8/14 cores and identical to the DS12_v2 width-1 run (`results/release_level/full_w1`);
s001 identical to the development machine's 1 % runs. Strong scaling vs 4 cores: speedup 1.97 / 3.25 (efficiency
0.98 / 0.93; Karp-Flatt 0.018 / 0.030); mining 2.00 / 3.43 (0.998 / 0.978); load 1.73 / 2.23. Data size at 14 cores:
log-log slope total 0.825, mining 1.054; throughput 65,066 -> 113,146 statements/s. One run per configuration.
Plan done 08:43:35 UTC 25 Dec; `wd-results.tgz` (md5 0b70b7dbb7c8a474d9e2cdc32f037b55, master and development machine
identical) fetched to `results/wikidata_scaling/aws/` and extracted; then all 8 instances terminated with
`aws_wd_launch.sh cleanup` (no volumes left).

**Development machine** (Apple M5 Pro, 15 cores, 24 GB; `results/wikidata_scaling/env_mac.txt`), `scripts/wikidata_core_scaling.py`,
local[p], 14 GB driver, 32 shuffle partitions, warm-up + 3 runs:
Strong, 1 % sample (25.4M statements; `mac_strong_s001/`): p 1/2/4/8/15 = 798.1±193.6 / 623.3±108.3 / 352.9±26.6 /
293.4±9.4 / 244.3±10.4 s; speedup 1.28 / 2.26 / 2.72 / 3.27; 244 identical rules in every run.
Weak, 1 % of instances per core, run 1 (no repartition; `mac_weak_s001.run1-oom/`, log `mac_sweep_run1.log`): p 1/2/4 ok,
p 8 warm-up ok then r1 Java heap OOM, p 15 OOM. Run 2 with `--input-partitions 64` (new driver option, recorded in
summary.json; `mac_weak_s001/`, log `mac_sweep_weak_run2.log`): throughput 34,367 / 50,802 / 61,585 / 49,976
statements/s at p 1/2/4/8 (per-worker efficiency 0.74 / 0.45 / 0.18); p 8 runs slowed from 876 to 1,402 s across
repeats; p 15 (15 %, 98,015,471 statements) failed again (UNABLE_TO_ACQUIRE_MEMORY). Rules identical per sample.
Samples keep the full P279 hierarchy (~20M statements), so the weak inputs grow less than p.

**Cluster, second session** (25 Dec 2026; same instance type, region, Spark settings and kit; code 4ecba67, which adds
an optional PLAN to `aws_wd_launch.sh`; `src/` unchanged since 9030f5d). Plan: pilot, weak_p4, weak_p8, full_p14_r2,
full_p14_r3, run in sequence 10:15:49-15:48:23 UTC; every run exit 0 and granted exactly p cores. Results in
`results/wikidata_scaling/aws_extra/` (`wd-results.tgz` md5 8c566f92930c274a2793b7b27dee2dca, master and development
machine identical); afterwards all 8 instances terminated (no volumes left). (statements, load / mine / total s, rules):
pilot (10 %, 14 cores): 72,072,411, 275.1 / 516.7 / 801.7 (log), 264; rules identical to session 1's pilot2.
weak_p4 (4/14 = 28.5714 % of instances, 4 cores): 168,426,655, 689.4 / 4,074.0 / 4,763.4, 264
weak_p8 (8/14 = 57.1429 %, 8 cores):               316,710,606, 636.6 / 4,170.4 / 4,807.0, 264
full_p14_r2: 539,113,217, 685.2 / 4,052.4 / 4,737.6, 264;  full_p14_r3: 539,113,217, 677.5 / 4,082.5 / 4,760.1, 264
(the run.log "Total" lines, 4,748.2 / 4,770.3 s, also include export.) Full data at 14 cores, three runs (session 1 +
r2 + r3): total 4,754.1 +- 14.5 s, mining 4,073.1 +- 18.0 s; rules identical in all three (key|class|series md5
6c329da3170c47e6cce7f5d608c3b113). Weak samples: same 264 rule keys as the full data (classes equal for 257 / 262).
The sampler keeps every P279 edge (~20.2M statements over the 7 snapshots, fitted from both weak runs), so instance
statements per core = 37.07M at p 4 / 8 / 14. Weak-scaling efficiency T4/Tp (total): 0.991 / 1.002; mining 0.977 /
1.000. Per-core statement throughput relative to p 4 (hierarchy included): 0.93 / 0.92.
Analysis rerun: `analysis/scaling_analysis.py` (md5 933928cfa841049f2573df5332c27dc0) -> `scaling_analysis.json`
(md5 a37daa2c6e32ae61bc4fe4a9ab4a3f22; previous version kept as `scaling_analysis.before_session2.json`). The paper and
thesis use the 3-run mean for the 14-core full point: strong speedup vs 4 cores 3.26 (efficiency 0.93, Karp-Flatt
0.029), data-size slope total 0.824, mining 1.054, throughput 113,398 statements/s.

## 2026-12-26: Robustness of the trend classes to the trend measure (Mann-Kendall)

`scripts/trend_robustness.py` (md5 320ff2be9186d8f548edf374bc84daee; no Spark) reclassifies every rule with the
two-sided Mann-Kendall test over all windows (exact permutation p-values with ties for n <= 8; alpha 0.05) in place of
the drift condition, persistence conditions unchanged; variant mk_sen also requires |Theil-Sen slope| > epsilon.
Inputs: `results/release_level/full_w1/run_w1/wikidata_temporal_rules_full_w1.json`,
`results/drift_significance/drift_significance_wikidata_full_w1.json`, `results/lifecycle_benchmark` (+ `hard_regime`).
Run 26 Dec 2026 08:29:06-08:29:21 UTC on the development machine, single core, `nice -n 19`, 15 s; it overlapped the
support sweep's sigma=0.002 runs of `scripts/wikidata_cost_drivers.py` (those timings are therefore marked; the
script uses <1 core of 15). Outputs `results/trend_robustness/trend_robustness.json` (md5 373da318630e47bca5061e57565e796c),
`trend_robustness_rules.json` (md5 5fd1d4d502816f78820c77276dea783a).
Wikidata full, width 1 (264 rules, 7 windows): recomputed drift classes = reported for 264/264. MK same class 208/264
(mk_sen 199); transient 123/123 and intermittent 64/64 unchanged, stable 6/7; of 70 emerging/decaying rules MK keeps 15
(mk_sen 5); of the 32 whose drift the Agresti-Caffo test confirmed, MK keeps 8. All 55 rejected have one transition
carrying >= half the net change; 44 non-monotone; for 16 no ordering of the observed values reaches p < 0.05 (ties).
Smallest attainable exact two-sided p: n 4/5/6/7 = 0.083 / 0.017 / 0.0028 / 0.0004.
Benchmark (found rules; true trend rules recovered, TSARM vs MK): default n 4: 193 vs 0; n 7: 193 vs 125; n 10: 190 vs
124. Hard regime n 4: 197 vs 0 of 200; n 7: 176 vs 114; n 10: 176 vs 144. True classes are defined by net change.
Overlap note (log times of the cost-driver sweep are local WAT = UTC+1): the trend-robustness run fell inside
support_s0.002_r2 (09:26:37-09:30:54 WAT), and three short LaTeX compilations and two document builds (each a few
seconds, single core) ran during support_s0.002_r3 (from 09:30:54 WAT). r1 (no overlap) 258.1 s vs r2 250.4 s.

## 2026-12-26: Cost drivers on one machine: number of snapshots and minimum support

Development machine (Apple M5 Pro, 15 cores, 24 GB; `results/wikidata_scaling/env_cost_drivers.txt`), plugged in,
under `caffeinate`. Driver `results/wikidata_scaling/run_cost_drivers.sh` (md5 a1e5ce6f61fd62add4b26088426b0682) calls
`scripts/wikidata_cost_drivers.py` (commit 19b3673, md5 66ba5e3bd3f3dd16cad0201ba17af4f3) on the 1 % sample, local[15],
windows of one snapshot, h = 1, warm-up + 3 runs per configuration, 1 h limit per run. Ran 06:16:18-08:52:50 UTC;
all 50 runs exit 0, no timeouts; log `cost_drivers.log`. Outputs `mac_snapshots_s001/`, `mac_support_s001/`
(runs.csv, summary.json, logs/, rules/; summary.json md5 68d85b139b667014ef753c7cac021aa6 / 5c63dfda14f08a681d55297865110312).
Snapshots (first k of the 7; sigma 0.01) -- statements, total s (mean +- sd), mining s, rules:
k2 4,016,036 47.7+-3.0 17.4 68 | k3 6,664,738 73.4+-5.6 28.5 102 | k4 10,597,579 109.8+-11.3 42.6 152 |
k5 14,605,928 144.1+-14.0 70.3 152 | k6 18,854,495 186.7+-12.0 103.3 193 | k7 25,360,555 255.0+-8.3 139.7 244.
Log-log slope vs statements: total 0.90, mining 1.15.
Support (all 7 snapshots, 25,360,555 statements) -- total s, mining s, rules: 0.05 221.0+-6.9 112.2 100 |
0.02 240.0+-8.0 128.8 142 | 0.01 239.2+-9.7 134.4 244 | 0.005 260.6+-16.7 148.0 400 | 0.002 264.1+-17.5 146.4 881 |
0.001 253.1+-10.0 141.6 1,625. Rules identical across repeats in every configuration. Overlaps: see the
trend-robustness entry above (sigma 0.002 r2/r3 shared the machine with short single-core jobs).
