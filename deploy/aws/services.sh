#!/usr/bin/env bash
# Runs ON the EC2 instance (needs sudo). Writes one systemd unit per process, then enables and
# starts them. Each unit restarts on failure and logs to /var/log/airbnb/<unit>.log.
#
#   sudo bash deploy/aws/services.sh            # install + (re)start everything
set -euo pipefail
cd "$(dirname "$0")/../.."
REPO=$(pwd)
RUN_USER=${RUN_USER:-ubuntu}
ENV_FILE=${AIRBNB_ENV_FILE:-/home/$RUN_USER/airbnb.env}
ROOT_PY=$REPO/.venv/bin/python
USER_PY=$REPO/services/user/.venv/bin/python
LOG_DIR=/var/log/airbnb
install -d -o "$RUN_USER" -g "$RUN_USER" "$LOG_DIR"

# name | working dir (relative to repo) | PYTHONPATH | command
UNITS=$(cat <<EOF
airbnb-user-api|.|services/user:services/property|$USER_PY -m uvicorn user_api.app:app --host 0.0.0.0 --port 8001
airbnb-property-api|.|services/user:services/property|$USER_PY -m uvicorn property_api.app:app --host 0.0.0.0 --port 8003
airbnb-property-outbox|.|services/user:services/property|$USER_PY services/property/scripts/publish_events.py
airbnb-property-ratings|.|services/user:services/property|$USER_PY services/property/scripts/consume_reviews.py
airbnb-property-cache|.|services/user:services/property|$USER_PY services/property/scripts/consume_cache_events.py
airbnb-ui|.|services/user:services/property|$USER_PY frontend/user-property/server.py --port 8007
airbnb-booking-api|services/booking-api|.:../booking-worker|$ROOT_PY -m uvicorn booking_api.app:app --host 0.0.0.0 --port 8002
airbnb-booking-worker@|.|.:services/booking-api:services/booking-worker|$ROOT_PY -m booking_worker.worker
airbnb-review-api|services/review|.|$ROOT_PY -m uvicorn review_api.app:app --host 0.0.0.0 --port 8004
airbnb-platform-api|.|.:services/platform|$ROOT_PY -m uvicorn platform_service.app:app --host 0.0.0.0 --port 8006
airbnb-platform-worker|.|.:services/platform|$ROOT_PY -m platform_service.worker
airbnb-ai-api|.|services/ai|$ROOT_PY -m uvicorn ai_api.app:app --host 0.0.0.0 --port 8005
airbnb-ai-chair|.|services/ai|$ROOT_PY -m ai_workers.chair_worker
airbnb-ai-agent@|.|services/ai|$ROOT_PY -m ai_workers.agent_worker %i
airbnb-web|.|.|$ROOT_PY frontend/web/server.py --host 0.0.0.0 --port 80
EOF
)

# Kafka/MySQL/MongoDB/Redis containers have no restart policy, so bring them up on every boot.
cat > /etc/systemd/system/airbnb-infra.service <<EOF
[Unit]
Description=Airbnb group 6: Kafka, MySQL, MongoDB, Redis (docker compose)
After=docker.service
Requires=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=$REPO
ExecStart=/usr/bin/docker compose -f infra/docker-compose.yml up -d --wait kafka mysql mongodb redis
ExecStop=/usr/bin/docker compose -f infra/docker-compose.yml stop
TimeoutStartSec=300

[Install]
WantedBy=multi-user.target
EOF

while IFS='|' read -r name dir pypath cmd; do
  logname=${name%@}; logname=${logname#airbnb-}; extra=""
  case "$name" in
    *@) logname="$logname-%i" ;;
  esac
  [ "$name" = "airbnb-booking-worker@" ] && extra="Environment=WORKER_ID=worker-%i"
  [ "$name" = "airbnb-web" ] && extra="AmbientCapabilities=CAP_NET_BIND_SERVICE"   # port 80 without running as root
  cat > "/etc/systemd/system/$name.service" <<EOF
[Unit]
Description=Airbnb group 6: $name
After=airbnb-infra.service network-online.target
Requires=airbnb-infra.service
Wants=network-online.target

[Service]
User=$RUN_USER
WorkingDirectory=$REPO/$dir
EnvironmentFile=$ENV_FILE
Environment=PYTHONPATH=$pypath
$extra
ExecStart=$cmd
Restart=always
RestartSec=3
StandardOutput=append:$LOG_DIR/$logname.log
StandardError=append:$LOG_DIR/$logname.log

[Install]
WantedBy=multi-user.target
EOF
done <<< "$UNITS"

# Rotate the logs daily so the disk cannot fill during load tests.
cat > /etc/logrotate.d/airbnb <<EOF
$LOG_DIR/*.log {
  daily
  rotate 5
  compress
  missingok
  copytruncate
}
EOF

INSTANCES="airbnb-user-api airbnb-property-api airbnb-property-outbox airbnb-property-ratings airbnb-property-cache
airbnb-ui airbnb-booking-api airbnb-booking-worker@1 airbnb-booking-worker@2 airbnb-review-api airbnb-platform-api
airbnb-platform-worker airbnb-ai-api airbnb-ai-chair airbnb-ai-agent@parser airbnb-ai-agent@matching
airbnb-ai-agent@risk airbnb-ai-agent@fairness airbnb-web"
systemctl daemon-reload
systemctl enable --now airbnb-infra >/dev/null 2>&1
# shellcheck disable=SC2086
systemctl enable $INSTANCES >/dev/null 2>&1
# shellcheck disable=SC2086
systemctl restart $INSTANCES
sleep 5
# shellcheck disable=SC2086
systemctl --no-pager --plain list-units $INSTANCES --all | head -25
