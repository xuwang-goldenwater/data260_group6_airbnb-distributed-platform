#!/usr/bin/env bash
# Runs on YOUR laptop with a working AWS CLI (`aws sts get-caller-identity` must succeed).
#
#   bash deploy/aws/launch.sh up [--type t3.medium] [--branch main] [--ollama] [--profile NAME]
#   bash deploy/aws/launch.sh allow 203.0.113.7/32   # open the app ports to another IP (demo room)
#   bash deploy/aws/launch.sh info                   # public IP, state, URLs
#   bash deploy/aws/launch.sh stop | start           # pause billing for compute / resume (IP changes)
#   bash deploy/aws/launch.sh down                   # terminate the instance (data is lost)
#
# --profile NAME  attach an existing instance profile and ship logs to CloudWatch (/airbnb-group6).
#                 In AWS Academy use LabInstanceProfile.
set -euo pipefail
cd "$(dirname "$0")"
NAME=airbnb-group6
KEY=${KEY:-airbnb-group6}
KEY_FILE=$HOME/.ssh/$KEY.pem
SG_NAME=airbnb-group6-sg
PORTS="22 80 8001 8002 8003 8004 8005 8006"
REGION=${AWS_REGION:-$(aws configure get region || true)}
REGION=${REGION:-us-east-1}
AWS="aws --region $REGION --output text"

instance_id() {
  $AWS ec2 describe-instances --filters "Name=tag:Name,Values=$NAME" \
    "Name=instance-state-name,Values=pending,running,stopping,stopped" --query 'Reservations[].Instances[0].InstanceId' | head -1
}
sg_id() { $AWS ec2 describe-security-groups --filters "Name=group-name,Values=$SG_NAME" --query 'SecurityGroups[0].GroupId' 2>/dev/null | grep -v None || true; }
allow() {
  for p in $PORTS; do
    $AWS ec2 authorize-security-group-ingress --group-id "$1" --protocol tcp --port "$p" --cidr "$2" >/dev/null 2>&1 \
      && echo "opened tcp/$p for $2" || echo "tcp/$p for $2 already open"
  done
}
info() {
  local id ip state
  id=$(instance_id); [ -n "$id" ] && [ "$id" != None ] || { echo "no $NAME instance in $REGION"; return 1; }
  read -r ip state <<<"$($AWS ec2 describe-instances --instance-ids "$id" --query 'Reservations[0].Instances[0].[PublicIpAddress,State.Name]')"
  cat <<EOF
instance  $id ($state) in $REGION
ssh       ssh -i $KEY_FILE ubuntu@$ip
progress  ssh -i $KEY_FILE ubuntu@$ip tail -f /var/log/airbnb-bootstrap.log   (first boot: ~10 min)
website   http://$ip/   (Roam: guest + host site)
UIs       http://$ip:8002/ui (booking)   http://$ip:8004/reviews/ui   http://$ip:8005/ai/panel
          http://$ip:8005/ai/dashboard   http://$ip:8006/platform    API docs: http://$ip:800[1-6]/docs
client    ssh -i $KEY_FILE -N -L 8007:127.0.0.1:8007 ubuntu@$ip   then open http://127.0.0.1:8007
EOF
}

cmd=${1:-info}; shift || true
case "$cmd" in
  up)
    TYPE=${INSTANCE_TYPE:-t3.medium} BRANCH=main OLLAMA=0 PROFILE=""   # the course account allows t3.medium only
    while [ $# -gt 0 ]; do case "$1" in
      --type) TYPE=$2; shift 2 ;; --branch) BRANCH=$2; shift 2 ;;
      --ollama) OLLAMA=1; shift ;; --profile) PROFILE=$2; shift 2 ;;
      *) echo "unknown option $1"; exit 1 ;; esac; done
    $AWS sts get-caller-identity --query Account >/dev/null || { echo "AWS credentials are not working"; exit 1; }
    existing=$(instance_id); if [ -n "$existing" ] && [ "$existing" != None ]; then info; exit 0; fi

    if ! $AWS ec2 describe-key-pairs --key-names "$KEY" >/dev/null 2>&1; then
      [ -e "$KEY_FILE" ] && { echo "$KEY_FILE exists but key pair $KEY is not in $REGION; set KEY=another-name"; exit 1; }
      mkdir -p "$(dirname "$KEY_FILE")" && chmod 700 "$(dirname "$KEY_FILE")"
      $AWS ec2 create-key-pair --key-name "$KEY" --query KeyMaterial > "$KEY_FILE"; chmod 400 "$KEY_FILE"
      echo "created key pair $KEY -> $KEY_FILE (share it privately with whoever demos)"
    fi

    SG=$(sg_id)
    if [ -z "$SG" ]; then
      VPC=$($AWS ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId')
      SG=$($AWS ec2 create-security-group --group-name "$SG_NAME" --vpc-id "$VPC" \
        --description "Airbnb group 6 demo: SSH + service ports" --query GroupId)
    fi
    MYIP=$(curl -s https://checkip.amazonaws.com)/32
    allow "$SG" "$MYIP"

    AMI=$($AWS ssm get-parameter --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id \
      --query Parameter.Value 2>/dev/null || true)
    [ -n "$AMI" ] || AMI=$($AWS ec2 describe-images --owners 099720109477 \
      --filters 'Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*' \
      --query 'sort_by(Images,&CreationDate)[-1].ImageId')

    USERDATA=$(mktemp)
    { echo '#!/usr/bin/env bash'
      echo "BRANCH=$BRANCH INSTALL_OLLAMA=$OLLAMA CLOUDWATCH=$([ -n "$PROFILE" ] && echo 1 || echo 0)"
      echo "export BRANCH INSTALL_OLLAMA CLOUDWATCH"
      tail -n +2 bootstrap.sh; } > "$USERDATA"
    PROFILE_ARG=(); [ -n "$PROFILE" ] && PROFILE_ARG=(--iam-instance-profile "Name=$PROFILE")
    ID=$($AWS ec2 run-instances --image-id "$AMI" --instance-type "$TYPE" --key-name "$KEY" \
      --security-group-ids "$SG" --user-data "file://$USERDATA" ${PROFILE_ARG[@]+"${PROFILE_ARG[@]}"} \
      --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=40,VolumeType=gp3}' \
      --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$NAME}]" --query 'Instances[0].InstanceId')
    rm -f "$USERDATA"
    echo "launched $ID ($TYPE, $AMI); waiting for it to run..."
    $AWS ec2 wait instance-running --instance-ids "$ID"
    info ;;
  allow) allow "$(sg_id)" "${1:?CIDR, e.g. 203.0.113.7/32}" ;;
  info)  info ;;
  stop)  $AWS ec2 stop-instances --instance-ids "$(instance_id)" >/dev/null && echo "stopping (disk is kept; start again with: launch.sh start)" ;;
  start) $AWS ec2 start-instances --instance-ids "$(instance_id)" >/dev/null
         $AWS ec2 wait instance-running --instance-ids "$(instance_id)"; info ;;
  down)  read -r -p "Terminate $(instance_id)? All data on it is deleted. [y/N] " a
         [ "$a" = y ] && $AWS ec2 terminate-instances --instance-ids "$(instance_id)" >/dev/null && echo terminating ;;
  *) sed -n 2,11p "$0"; exit 1 ;;
esac
