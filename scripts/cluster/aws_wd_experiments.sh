#!/usr/bin/env bash
# Wikidata scaling plan on the AWS Spark cluster (run by aws_wd_node.sh on the
# master once all workers are alive). Every run is the main Wikidata setting
# (windows of one snapshot, default thresholds, h = 1) on the seven extracted
# snapshots, with a fixed executor shape (2 cores, 5 GB per executor) and a
# fixed number of shuffle partitions, so that only the cores or the data vary.
#
# PLAN is a list of tag:sample:cores entries, run in order; sample 1 = full data.
#   pilot  : 10% of the entities on 14 cores (memory check; the plan stops if it fails)
#   Run 1 (24 Dec) cached the 7 compressed snapshots as 7 partitions: the full data ran out of executor
#   memory, so the statements are now repartitioned before caching (--input-partitions).
#   full_pN: the full series on N cores (strong scaling on real data)
#   sXXX   : a sample on 14 cores (runtime against data size)
# A run whose result file exists is skipped, so the plan can be restarted.
# Results: ~/wd-results/<tag>/ (rules JSON/CSV, run.log, env.txt, executors.json);
# ~/wd-results/progress.log; ~/wd-results.tgz is refreshed after every run.
set -uo pipefail
source "$HOME/tsarm-env.sh"
cd "$HOME/TSARM"
DATA="${DATA:-$HOME/wd}"
R="$HOME/wd-results"
PLAN="${PLAN:-pilot:0.1:14 full_p14:1:14 full_p8:1:8 full_p4:1:4 s001:0.01:14 s025:0.25:14 s050:0.5:14}"
TIMEOUT_H="${TIMEOUT_H:-14}"
PARTITIONS="${PARTITIONS:-256}"
INPUT_PARTITIONS="${INPUT_PARTITIONS:-256}"   # spread the 7 compressed snapshots before caching (8 GB nodes)
mkdir -p "$R"
log() { echo "[$(date -u +%FT%TZ)] $*" | tee -a "$R/progress.log"; }

imds() {
    local tok
    tok=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 600")
    for k in instance-id instance-type placement/availability-zone ami-id; do
        echo "$k: $(curl -s -H "X-aws-ec2-metadata-token: $tok" "http://169.254.169.254/latest/meta-data/$k")"
    done
}

# resource monitor on the master (disk, memory, cluster state) every 5 minutes
( while :; do
    { date -u +%FT%TZ; free -m | sed -n 2p; df -h / | tail -1
      curl -s http://localhost:8080/json/ | python3 -c 'import json,sys; d=json.load(sys.stdin); print("workers", d.get("aliveworkers"), "cores", d.get("cores"), "coresused", d.get("coresused"), "memoryused", d.get("memoryused"))' 2>/dev/null
    } >> "$R/resources.log"; sleep 300
  done ) &
MON=$!

for entry in $PLAN; do
    IFS=: read -r tag sample cores <<< "$entry"
    out="$R/$tag"
    if ls "$out"/wikidata_temporal_rules_*.json >/dev/null 2>&1; then log "$tag exists; skipped"; continue; fi
    mkdir -p "$out"
    SAMPLE_ARG=(); [ "$sample" != 1 ] && SAMPLE_ARG=(--sample "$sample")
    export TSARM_DRIVER_MEMORY=5g TSARM_SHUFFLE_PARTITIONS="$PARTITIONS"
    export TSARM_SPARK_CONF="spark.cores.max=$cores;spark.executor.cores=2;spark.executor.memory=5g;spark.driver.maxResultSize=2g"
    { date -u; git rev-parse HEAD; git status --short | grep -v '^??'; echo "entry $entry"; env | grep '^TSARM_';
      echo "master $SPARK_MASTER_URL"; nproc; free -g; df -h /; python --version; java -version 2>&1 | head -1; imds
      curl -s http://localhost:8080/json/; echo; (cd "$DATA" && sha256sum *.tsv.gz); } > "$out/env.txt" 2>&1
    log "$tag start (sample $sample, $cores cores)"
    ( sleep 240; curl -s http://localhost:8080/json/ > "$out/executors.json" ) &
    timeout "${TIMEOUT_H}h" python scripts/run_wikidata_temporal.py --data-dir "$DATA" --width 1 "${SAMPLE_ARG[@]}" \
        --master "$SPARK_MASTER_URL" --input-partitions "$INPUT_PARTITIONS" --out "$out" --tag "$tag" > "$out/run.log" 2>&1
    rc=$?
    log "$tag exit $rc"
    (cd "$HOME" && tar czf wd-results.tgz wd-results wd-node.log TSARM/scripts/cluster/aws_wd_*.sh 2>/dev/null)
    if [[ "$tag" == pilot* ]] && [ "$rc" -ne 0 ]; then log "PILOT FAILED; plan stopped"; break; fi
done
kill "$MON" 2>/dev/null
(cd "$HOME" && tar czf wd-results.tgz wd-results wd-node.log TSARM/scripts/cluster/aws_wd_*.sh 2>/dev/null)
log "PLAN DONE"
