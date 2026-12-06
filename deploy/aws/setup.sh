#!/usr/bin/env bash
# Runs ON the EC2 instance as user "ubuntu", from the repository root. Safe to re-run:
# every step skips work that is already done. Called by bootstrap.sh on first boot.
#
#   bash deploy/aws/setup.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
REPO=$(pwd)
ENV_FILE=${AIRBNB_ENV_FILE:-$HOME/airbnb.env}
COMPOSE="docker compose -f infra/docker-compose.yml"
MYSQL_APP="$COMPOSE exec -T -e MYSQL_PWD=airbnb mysql mysql -uairbnb airbnb"
step() { printf '\n==> %s\n' "$*"; }

# ---------------------------------------------------------------- 1. shared environment
step "environment file $ENV_FILE"
if [ ! -f "$ENV_FILE" ]; then
  umask 077
  cat > "$ENV_FILE" <<EOF
# Shared by every service on this instance (systemd EnvironmentFile). Not in git.
JWT_SECRET=$(openssl rand -hex 32)
JWT_ALGORITHM=HS256
JWT_ISSUER=
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3306
MYSQL_USER=airbnb
MYSQL_PASSWORD=airbnb
MYSQL_DATABASE=airbnb
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_BOOTSTRAP=localhost:9092
MONGO_URI=mongodb://localhost:27017
PROPERTY_SOURCE=http
PROPERTY_SERVICE_URL=http://127.0.0.1:8003
USER_SERVICE_URL=http://127.0.0.1:8001
BOOKING_SERVICE_URL=http://127.0.0.1:8002
BOOKING_URL=http://127.0.0.1:8002
ANALYTICS_SERVICE_URL=http://127.0.0.1:8006
AI_SERVICE_URL=http://127.0.0.1:8005
PROPERTY_CACHE_ENABLED=true
PROPERTY_REDIS_URL=redis://localhost:6379/0
AI_EXPLAIN_MODE=${AI_EXPLAIN_MODE:-template}
OLLAMA_URL=http://localhost:11434
PYTHONUNBUFFERED=1
EOF
  echo "created (new random JWT_SECRET)"
else
  echo "kept existing file"
fi
set -a; . "$ENV_FILE"; set +a

# ---------------------------------------------------------------- 2. Python environments
step "Python 3.11 virtual environments (uv)"
command -v uv >/dev/null || { curl -LsSf https://astral.sh/uv/install.sh | sh; }
export PATH="$HOME/.local/bin:$PATH"
# Booking, Platform, AI and Review share one environment (as in `make test-venv`);
# User/Property keep their own pinned environment, as in their README.
[ -x .venv/bin/python ] || uv venv --python 3.11 .venv
uv pip install --quiet --python .venv/bin/python -r services/booking-api/requirements.txt \
  -r services/platform/requirements.txt -r services/ai/requirements.txt -r services/review/requirements.txt
[ -x services/user/.venv/bin/python ] || uv venv --python 3.11 services/user/.venv
uv pip install --quiet --python services/user/.venv/bin/python -r services/user/requirements.txt

# ---------------------------------------------------------------- 3. infrastructure
step "Kafka, MySQL, MongoDB, Redis (infra/docker-compose.yml)"
$COMPOSE up -d kafka mysql mongodb redis
for i in $(seq 1 60); do
  s=$($COMPOSE ps --format '{{.Service}}={{.Health}}')
  if [ "$(echo "$s" | grep -c '=healthy')" -ge 4 ]; then echo "$s"; break; fi
  [ "$i" = 60 ] && { echo "infra not healthy:"; echo "$s"; exit 1; }
  sleep 3
done

# ---------------------------------------------------------------- 4. Kafka topics
step "Kafka topics (3 partitions each)"
PYTHONPATH=.:services/platform .venv/bin/python -m platform_service.cli topics >/dev/null   # all shared topics + platform.dlq
for t in booking.requested booking.updated property.availability.updated platform.dlq; do   # same as make booking-topics
  $COMPOSE exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1 >/dev/null
done
bash services/property/scripts/create_topics.sh >/dev/null
bash services/property/scripts/create_review_topics.sh >/dev/null
bash services/property/scripts/create_cache_topics.sh >/dev/null
$COMPOSE exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | tr '\n' ' '; echo

# ---------------------------------------------------------------- 5. MySQL schema + seed
# Every schema file uses CREATE TABLE IF NOT EXISTS, so re-applying is a no-op.
step "MySQL: users and properties (Role A)"
$MYSQL_APP < db/mysql/01_users_properties.sql
if [ "$($MYSQL_APP -N -e 'SELECT COUNT(*) FROM properties')" = 0 ]; then
  python3 scripts/import_user_property_seed.py --apply      # refuses non-empty tables, so only on a fresh DB
fi
$MYSQL_APP < db/mysql/03_property_operations.sql
$MYSQL_APP < db/mysql/04_user_operations.sql
$MYSQL_APP < db/mysql/05_property_ratings.sql
services/user/.venv/bin/python services/property/scripts/initialize_review_ratings.py --apply   # no-op when already done

step "MySQL: bookings (Role B)"
$MYSQL_APP < db/mysql/02_bookings.sql
PYTHONPATH=.:services/booking-api:services/booking-worker .venv/bin/python services/booking-api/scripts/migrate_schema.py
PYTHONPATH=.:services/booking-api:services/booking-worker .venv/bin/python services/booking-api/scripts/import_seed.py

# ---------------------------------------------------------------- 6. MongoDB
step "MongoDB: platform indexes + seed (Role C), reviews (Role E)"
PYTHONPATH=.:services/platform .venv/bin/python -m platform_service.cli seed
.venv/bin/python services/review/scripts/import_reviews.py

step "setup finished in $REPO"
