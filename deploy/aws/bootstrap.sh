#!/usr/bin/env bash
# EC2 user-data (runs once as root on first boot of Ubuntu 24.04). launch.sh prepends the
# variables below. Progress: ssh in and run `tail -f /var/log/airbnb-bootstrap.log`.
set -euo pipefail
exec > >(tee -a /var/log/airbnb-bootstrap.log) 2>&1
REPO_URL=${REPO_URL:-https://github.com/xuwang-goldenwater/data260_group6_airbnb-distributed-platform.git}
BRANCH=${BRANCH:-main}
INSTALL_OLLAMA=${INSTALL_OLLAMA:-0}
CLOUDWATCH=${CLOUDWATCH:-0}
LOG_GROUP=${LOG_GROUP:-/airbnb-group6}
APP=/home/ubuntu/app
echo "bootstrap start $(date -u +%FT%TZ) branch=$BRANCH ollama=$INSTALL_OLLAMA cloudwatch=$CLOUDWATCH"

# Swap so the whole stack also fits on a 4 GB t3.medium (Kafka + MongoDB + MySQL + 18 processes).
if [ ! -f /swapfile ]; then
  fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q docker.io docker-compose-v2 git make curl openssl python3 jq
systemctl enable --now docker
usermod -aG docker ubuntu

if [ ! -d "$APP/.git" ]; then
  sudo -u ubuntu git clone --branch "$BRANCH" "$REPO_URL" "$APP"
fi

if [ "$INSTALL_OLLAMA" = 1 ]; then
  curl -fsSL https://ollama.com/install.sh | sh
  systemctl enable --now ollama                       # the installer may not start it before the pull
  for _ in $(seq 1 30); do curl -sf http://localhost:11434/api/tags >/dev/null && break; sleep 2; done
  sudo -u ubuntu ollama pull qwen2.5:3b || echo "ollama pull failed; AI parser uses its cache only"
fi
# Explanations stay on templates: on a 4 GB t3.medium a second model call per request makes the AI planner too slow.
# Use AI_EXPLAIN_MODE=llm on a larger instance.

# Login shell for ubuntu so the new docker group membership applies.
sudo -iu ubuntu env AI_EXPLAIN_MODE="${AI_EXPLAIN_MODE:-template}" bash "$APP/deploy/aws/setup.sh"
bash "$APP/deploy/aws/services.sh"

if [ "$CLOUDWATCH" = 1 ]; then
  # Needs an instance profile that allows logs:CreateLogStream/PutLogEvents (e.g. CloudWatchAgentServerPolicy).
  curl -fsSL -o /tmp/cwagent.deb https://s3.amazonaws.com/amazoncloudwatch-agent/ubuntu/amd64/latest/amazon-cloudwatch-agent.deb
  dpkg -i /tmp/cwagent.deb
  # One stream per service log (a wildcard path would only follow the newest file).
  ls /var/log/airbnb/*.log /var/log/airbnb-bootstrap.log | jq -R --arg g "$LOG_GROUP" \
    '{file_path: ., log_group_name: $g, log_stream_name: (. | split("/") | last | rtrimstr(".log"))}' \
    | jq -s '{logs: {logs_collected: {files: {collect_list: .}}}}' > /opt/aws/amazon-cloudwatch-agent/etc/airbnb.json
  /opt/aws/amazon-cloudwatch-agent/bin/amazon-cloudwatch-agent-ctl -a fetch-config -m ec2 -s \
    -c file:/opt/aws/amazon-cloudwatch-agent/etc/airbnb.json || echo "CloudWatch agent failed to start (check the instance role)"
fi

echo "bootstrap done $(date -u +%FT%TZ)"
touch /var/log/airbnb-bootstrap.done
