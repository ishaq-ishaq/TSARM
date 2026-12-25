#!/usr/bin/env bash
# Launch, watch, collect and delete the AWS cluster for the Wikidata scaling
# experiments (scripts/cluster/aws_wd_node.sh, aws_wd_experiments.sh). Runs from
# any machine with the AWS CLI signed in to the account (e.g. AWS_PROFILE=...):
#
#     bash aws_wd_launch.sh launch    # key, firewall (SSH from this machine only), 1 master + 7 workers
#     bash aws_wd_launch.sh status    # nodes, the master's log and the plan's progress
#     bash aws_wd_launch.sh fetch DIR # copy ~/wd-results.tgz from the master into DIR
#     bash aws_wd_launch.sh cleanup   # terminate every node (disks are deleted with them)
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-eu-north-1}"
TYPE="${TYPE:-m7i-flex.large}"        # 2 vCPU, 8 GB, free-tier eligible
WORKERS="${WORKERS:-7}"
BRANCH="${BRANCH:-main}"
GUARD_H="${GUARD_H:-48}"
# PLAN (optional): tag:sample:cores entries passed to aws_wd_experiments.sh on the master.
REPO="https://github.com/ishaq-ishaq/TSARM.git"
KEY="$HOME/.ssh/tsarm-wd.pem"
SSH="ssh -i $KEY -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15"

ids() {  # ids <name-tag> <states>
    aws ec2 describe-instances --filters "Name=tag:Name,Values=$1" "Name=instance-state-name,Values=$2" \
        --query 'Reservations[].Instances[].InstanceId' --output text
}
master_public_ip() {
    aws ec2 describe-instances --filters Name=tag:Name,Values=tsarm-wd-master Name=instance-state-name,Values=running \
        --query 'Reservations[0].Instances[0].PublicIpAddress' --output text
}
user_data() {  # user_data <env assignments>
    cat <<EOF
#!/bin/bash
sudo -u ubuntu -H bash -c 'cd ~ && git clone -q -b $BRANCH $REPO && $1 bash TSARM/scripts/cluster/aws_wd_node.sh > ~/wd-node.log 2>&1'
EOF
}

case "${1:-}" in
launch)
    if [ -n "$(ids 'tsarm-wd-*' pending,running)" ]; then echo "nodes already running; use status, fetch or cleanup"; exit 1; fi
    echo "Region $AWS_DEFAULT_REGION, $((WORKERS + 1)) x $TYPE, branch $BRANCH, guard ${GUARD_H} h"
    aws ec2 describe-instance-types --instance-types "$TYPE" --query 'InstanceTypes[0].[InstanceType,FreeTierEligible]' --output text
    mkdir -p "$HOME/.ssh"
    if [ ! -s "$KEY" ]; then
        aws ec2 delete-key-pair --key-name tsarm-wd >/dev/null 2>&1 || true
        (umask 077; aws ec2 create-key-pair --key-name tsarm-wd --query KeyMaterial --output text > "$KEY")
    fi
    MYIP="$(curl -s https://checkip.amazonaws.com)/32"
    SG=$(aws ec2 describe-security-groups --filters Name=group-name,Values=tsarm-wd --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || true)
    if [ -z "$SG" ] || [ "$SG" = None ]; then
        SG=$(aws ec2 create-security-group --group-name tsarm-wd --description "TSARM Wikidata Spark cluster" --query GroupId --output text)
        aws ec2 authorize-security-group-ingress --group-id "$SG" --protocol -1 --source-group "$SG" >/dev/null
    fi
    aws ec2 authorize-security-group-ingress --group-id "$SG" --protocol tcp --port 22 --cidr "$MYIP" >/dev/null 2>&1 || true
    AMI=$(aws ssm get-parameter --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id \
        --query Parameter.Value --output text)
    echo "SG $SG (SSH from $MYIP), AMI $AMI"
    disk() { echo "[{\"DeviceName\":\"/dev/sda1\",\"Ebs\":{\"VolumeSize\":$1,\"VolumeType\":\"gp3\",\"DeleteOnTermination\":true}}]"; }

    user_data "ROLE=master WORKERS=$WORKERS GUARD_H=$GUARD_H${PLAN:+ PLAN=\"$PLAN\"}" > /tmp/tsarm-wd-master.sh
    M=$(aws ec2 run-instances --image-id "$AMI" --instance-type "$TYPE" --count 1 \
        --key-name tsarm-wd --security-group-ids "$SG" --block-device-mappings "$(disk 40)" \
        --user-data file:///tmp/tsarm-wd-master.sh \
        --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=tsarm-wd-master}]' \
        --query 'Instances[0].InstanceId' --output text)
    aws ec2 wait instance-running --instance-ids "$M"
    MIP=$(aws ec2 describe-instances --instance-ids "$M" --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)
    echo "master $M at $MIP"
    user_data "ROLE=worker MASTER_IP=$MIP GUARD_H=$GUARD_H" > /tmp/tsarm-wd-worker.sh
    aws ec2 run-instances --image-id "$AMI" --instance-type "$TYPE" --count "$WORKERS" \
        --key-name tsarm-wd --security-group-ids "$SG" --block-device-mappings "$(disk 80)" \
        --instance-initiated-shutdown-behavior terminate --user-data file:///tmp/tsarm-wd-worker.sh \
        --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=tsarm-wd-worker}]' \
        --query 'Instances[].InstanceId' --output text
    echo "Launched. Setup and data download take about 20-30 min; then the plan runs."
    ;;
status)
    aws ec2 describe-instances --filters 'Name=tag:Name,Values=tsarm-wd-*' Name=instance-state-name,Values=pending,running,stopping,stopped \
        --query 'Reservations[].Instances[].[Tags[?Key==`Name`]|[0].Value,InstanceId,State.Name,PrivateIpAddress]' --output text
    IP=$(master_public_ip)
    if [ "$IP" != None ] && [ -n "$IP" ]; then
        $SSH "ubuntu@$IP" 'tail -n 4 ~/wd-node.log; echo; tail -n 6 ~/wd-results/progress.log 2>/dev/null; tail -n 2 ~/wd-results/resources.log 2>/dev/null' || true
    fi
    ;;
fetch)
    DEST="${2:?usage: fetch DIR}"; mkdir -p "$DEST"
    IP=$(master_public_ip)
    $SSH "ubuntu@$IP" 'cd ~ && tar czf wd-results.tgz wd-results wd-node.log TSARM/scripts/cluster/aws_wd_*.sh 2>/dev/null; md5sum wd-results.tgz'
    scp -i "$KEY" -o StrictHostKeyChecking=accept-new "ubuntu@$IP:wd-results.tgz" "$DEST/wd-results.tgz"
    md5 -q "$DEST/wd-results.tgz" 2>/dev/null || md5sum "$DEST/wd-results.tgz"
    ;;
cleanup)
    ALL=$(ids 'tsarm-wd-*' pending,running,stopping,stopped)
    if [ -n "$ALL" ]; then aws ec2 terminate-instances --instance-ids $ALL --query 'TerminatingInstances[].InstanceId' --output text; fi
    echo "Terminated. Disks are deleted with the instances."
    ;;
*)
    sed -n 2,9p "$0"; exit 1 ;;
esac
