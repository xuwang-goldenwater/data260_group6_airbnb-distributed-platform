#!/usr/bin/env bash
# Demo helper, run ON the EC2 instance from the repository root.
#
#   bash deploy/aws/ctl.sh status                 # every service + /ready checks
#   bash deploy/aws/ctl.sh logs booking-worker-1  # follow one log (names: ls /var/log/airbnb)
#   bash deploy/aws/ctl.sh logs-all               # follow every log, prefixed by file
#   bash deploy/aws/ctl.sh topics                 # list topics + describe partitions
#   bash deploy/aws/ctl.sh groups                 # consumer groups with lag
#   bash deploy/aws/ctl.sh tail booking.updated   # print new events on a topic
#   bash deploy/aws/ctl.sh token guest-1001 [guest|host|service]
#   bash deploy/aws/ctl.sh tokens-csv 120 > guest_tokens.csv   # JMeter input, guest-1001..
#   bash deploy/aws/ctl.sh stop|start booking-worker@2         # consumer-failure demo
set -euo pipefail
cd "$(dirname "$0")/../.."
ENV_FILE=${AIRBNB_ENV_FILE:-$HOME/airbnb.env}
set -a; . "$ENV_FILE"; set +a
KAFKA="docker compose -f infra/docker-compose.yml exec -T kafka /opt/kafka/bin"
BOOT="--bootstrap-server localhost:9092"
mint() { PYTHONPATH=.:services/booking-api .venv/bin/python services/booking-api/scripts/dev_token.py "$@"; }

case "${1:-status}" in
  status)
    systemctl --no-pager --plain list-units 'airbnb-*' --all
    docker compose -f infra/docker-compose.yml ps --format 'table {{.Service}}\t{{.Status}}'
    for u in 80/ 8001/ready 8002/health 8003/ready 8004/health 8005/ai/health 8006/docs 8007/; do
      printf ':%-12s -> ' "$u"; curl -s -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:$u" || echo down
    done ;;
  logs)     tail -n 50 -F "/var/log/airbnb/${2:?log name, e.g. booking-api}.log" ;;
  logs-all) tail -n 5 -F /var/log/airbnb/*.log ;;
  topics)   $KAFKA/kafka-topics.sh $BOOT --list
            $KAFKA/kafka-topics.sh $BOOT --describe --topic "${2:-booking.requested}" ;;
  groups)   $KAFKA/kafka-consumer-groups.sh $BOOT --describe --all-groups ;;
  tail)     $KAFKA/kafka-console-consumer.sh $BOOT --topic "${2:?topic}" --property print.key=true \
              --property print.partition=true ;;
  token)    mint "${2:?subject}" --role "${3:-$( [[ $2 == host-* ]] && echo host || echo guest )}" ;;
  tokens-csv)
    echo "guest_id,token"
    for i in $(seq 1001 $((1000 + ${2:-120}))); do echo "guest-$i,$(mint "guest-$i" --role guest)"; done ;;
  stop|start|restart) sudo systemctl "$1" "airbnb-${2:?unit, e.g. booking-worker@2}" ;;
  *) sed -n 2,14p "$0"; exit 1 ;;
esac
