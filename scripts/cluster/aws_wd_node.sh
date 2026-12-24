#!/usr/bin/env bash
# Self-driving node for the Wikidata cluster experiments (scaling on real data).
# EC2 user data clones the repository and starts this script as user `ubuntu`:
#
#     ROLE=master WORKERS=7 bash aws_wd_node.sh               # Spark master + driver; runs the plan
#     ROLE=worker MASTER_IP=172.31.x.x bash aws_wd_node.sh    # one Spark worker (2 cores)
#
# Every node installs the software and downloads the seven extracted Wikidata
# snapshots from the published dataset (Zenodo, doi:10.5281/zenodo.24782646) to
# the same path, verifying their SHA-256 against the published checksums. A
# worker registers with the master only after its data is verified. The master
# then runs scripts/cluster/aws_wd_experiments.sh. Progress: ~/wd-node.log.
#
# Cost guards: every node powers off after GUARD_H hours whatever happens;
# workers power off (and are terminated) 10 minutes after the master stops
# answering; the master powers off (disk kept) 6 h after the plan finishes.
set -uo pipefail
ROLE="${ROLE:?ROLE=master or ROLE=worker}"
WORKERS="${WORKERS:-7}"
GUARD_H="${GUARD_H:-48}"
DATA="$HOME/wd"
ZENODO="https://zenodo.org/records/24782646/files"
log() { echo "[$(date -u +%FT%TZ)] $*"; }

sudo shutdown -h +$((GUARD_H * 60)) "TSARM Wikidata ${GUARD_H}-hour guard" || true

log "setup ($ROLE)"
SUBNET=172.31.0.0/16 bash "$HOME/TSARM/scripts/cluster/setup_node.sh" || { log "SETUP FAILED"; exit 1; }
source "$HOME/tsarm-env.sh"
cd "$HOME/TSARM"

log "downloading snapshots to $DATA"
mkdir -p "$DATA"
cat > "$DATA/extracted.sha256" <<'SUMS'
4afbf3eb52b60c2b331c88195735b01f6c301460142e45323844c4a6ab7af9e1  2017-01.tsv.gz
58d1411a4aa13a73403ad3fd6f3fab75066f7386307b1c478046cfb12465a5be  2018-01.tsv.gz
e820484f70cbe75bac3b00cceccd154af7f1616340fa11dc57a4d5982c0ef59b  2019-01.tsv.gz
e9d70715d90e11acb2bc29360934fe43bd15176a3962bc89d56e9d26a4c80abe  2020-09.tsv.gz
1b8a4558705efc4c6ae80bd8d67b7925e26665fd25f9fdb0b968a4ee60c9f1d5  2021-01.tsv.gz
9be72cd87cbf274996279309c0e00b31d7ff7afeb4d353d2f679cebb1438a603  2022-01.tsv.gz
4574388dd3366f851b7f86a79df0a2447468e5df61f8eac3ba17d124a8bf509f  2026-11.tsv.gz
SUMS
for attempt in 1 2 3 4 5; do
    for s in 2017-01 2018-01 2019-01 2020-09 2021-01 2022-01 2026-11; do
        f="$DATA/$s.tsv.gz"
        if [ ! -s "$f" ]; then
            curl -sSfL --retry 5 -o "$f.part" "$ZENODO/$s.tsv.gz?download=1" && mv "$f.part" "$f"
        fi
    done
    if (cd "$DATA" && sha256sum -c --quiet extracted.sha256); then break; fi
    log "checksum mismatch (attempt $attempt); re-downloading the bad files"
    (cd "$DATA" && sha256sum -c extracted.sha256 2>/dev/null | awk -F: '$2!~/OK/{print $1}' | xargs -r rm -f)
    [ "$attempt" -eq 5 ] && { log "DATA FAILED"; exit 1; }
done
log "snapshots verified"

alive_workers() {
    curl -s "http://$1:8080/json/" \
        | python3 -c 'import json,sys; print(json.load(sys.stdin).get("aliveworkers", 0))' 2>/dev/null \
        || echo 0
}

if [ "$ROLE" = worker ]; then
    : "${MASTER_IP:?MASTER_IP is required for a worker}"
    until curl -sf "http://$MASTER_IP:8080/json/" >/dev/null; do sleep 15; done
    WORKER_CORES=2 WORKER_MEMORY=6g bash scripts/cluster/start_worker.sh "spark://$MASTER_IP:7077"
    log "worker registered with $MASTER_IP"
    fails=0
    while :; do
        sleep 60
        if curl -sf "http://$MASTER_IP:8080/json/" >/dev/null; then fails=0; else fails=$((fails + 1)); fi
        if [ "$fails" -ge 10 ]; then log "master gone; powering off"; sudo shutdown -h now; exit 0; fi
    done
fi

# ---- master ----
IP="$(hostname -I | awk '{print $1}')"
export SPARK_MASTER_URL="spark://$IP:7077"
bash scripts/cluster/start_master.sh
log "waiting for $WORKERS workers at $SPARK_MASTER_URL"
waited=0
until [ "$(alive_workers localhost)" -ge "$WORKERS" ]; do
    sleep 30; waited=$((waited + 30))
    if [ "$waited" -ge 5400 ]; then log "only $(alive_workers localhost) of $WORKERS workers after 90 min; stopping"; exit 1; fi
done
log "$(alive_workers localhost) workers alive; CLUSTER READY"
WORKERS="$WORKERS" DATA="$DATA" bash scripts/cluster/aws_wd_experiments.sh
log "PLAN FINISHED"
sudo shutdown -c || true
sudo shutdown -h +360 "TSARM Wikidata plan finished; master powers off (disk kept)" || true
