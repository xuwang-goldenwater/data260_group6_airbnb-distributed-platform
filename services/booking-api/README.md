# Booking & Availability service (Role B)

Owner: Ayushi Shringi. Contract: [`docs/api/booking.md`](../../docs/api/booking.md). Shared rules: [`docs/api/00_conventions.md`](../../docs/api/00_conventions.md).

```text
Browser ──POST /bookings/create──▶ booking-api ──booking.requested (key=property_id)──▶ Kafka ──▶ booking-worker ×2
   ▲                                  │  (MySQL: reservation + history + idempotency key, then publish)       │
   │                                  │                                     MySQL: FOR UPDATE + availability_blocks
   └──── WebSocket /bookings/stream ◀─┴── booking.updated / property.availability.updated ◀── Kafka ◀───────┘
```

| Path | What |
|---|---|
| `booking_core/` | shared by API and worker: config, DB pool, `dao/` (all SQL), envelope + DLQ, events, producer, outbox, `cancellation_policy.py`, cross-service clients |
| `booking_api/` | FastAPI app: REST endpoints, WebSocket gateway, outbox publisher, completion job |
| `../booking-worker/booking_worker/` | separate worker process (`worker.py`) and `consumer_utils.py` (retry / DLQ helpers) |
| `scripts/` | `import_seed.py`, `migrate_schema.py`, `dev_token.py`, `complete_stays.py`, ★ `double_booking.py`, ★ `consumer_recovery.py`, `availability_conflict.py`, `perf_booking.py` |
| `../../db/mysql/02_bookings.sql` | schema |
| `../../frontend/booking/index.html` | standalone console, served at `http://localhost:8002/ui` |

## Run it (from the repository root)

Requirements: Docker, Python 3.11 (`uv` installs it automatically), `make`.

```bash
make booking-venv                 # .venv + dependencies; creates services/booking-api/.env from .env.example
#   edit services/booking-api/.env: set JWT_SECRET to a long random value (and see "Ports" below)
make booking-infra-up             # Kafka + MySQL from infra/docker-compose.yml, waits until healthy
make booking-topics               # booking.requested / booking.updated / property.availability.updated / platform.dlq (3 partitions)
make booking-db booking-seed      # apply 02_bookings.sql (+ in-place upgrade), import data/seed/generated (idempotent, verified against manifest.json)

make booking-api                                  # terminal 1 → http://localhost:8002  (docs at /docs, UI at /ui)
make booking-worker WORKER_ID=worker-1            # terminal 2
make booking-worker WORKER_ID=worker-2            # terminal 3 (same consumer group "booking-worker")
```

**Ports.** If host port 3306 is already in use (for example a Homebrew MySQL), start the infra with
`make booking-infra-up BOOKING_MYSQL_3307=1` and set `MYSQL_PORT=3307` in `.env`. The override file is
`services/booking-api/infra/compose.mysql-3307.yml`; the shared compose file is unchanged. The booking service does not use Redis.

## Demo commands

```bash
# tokens (dev only, signed with JWT_SECRET)
G=$(make -s booking-token SUB=guest-1001)
H=$(make -s booking-token SUB=host-501 ROLE=host)

# 1. async booking: 202 now, worker decides, WebSocket/poll shows pending_host
curl -s -X POST localhost:8002/bookings/create -H "Authorization: Bearer $G" -H "Idempotency-Key: $(uuidgen)" \
  -d '{"property_id":"property-2001","check_in":"2027-02-10","check_out":"2027-02-12","guest_count":2}'
curl -s -X POST localhost:8002/bookings/get -H "Authorization: Bearer $G" -d '{"reservation_id":"<id>"}'

# 2. host approves (expected_version from /bookings/get)
curl -s -X POST localhost:8002/bookings/approve -H "Authorization: Bearer $H" -H "Idempotency-Key: $(uuidgen)" \
  -d '{"reservation_id":"<id>","expected_version":2}'

# ★ 3.4 double booking (starts its own API + 2 workers; stop your manual workers first)
make test-double-booking            # N=20 by default; evidence → reports/perf/booking/double_booking/

# ★ 4.3 consumer recovery (stop your manual workers first)
make consumer-recovery              # evidence → reports/perf/booking/consumer_recovery/

# spec 13.3 availability conflict: concurrent host blocks + bookings on the same nights (stop manual workers first)
make availability-conflict          # evidence → reports/perf/booking/availability_conflict/

# spec 13.4: latency of the "dates taken" push to a second viewer, and stale bookings refused
make calendar-push                  # evidence → reports/perf/booking/calendar_push/

make complete-stays                 # confirmed → completed after check_out (BOOKING_CLOCK_DATE=... to move "today")
make test-booking                   # pytest (uses the isolated database airbnb_booking_test)
make booking-perf                   # task 5.2 evidence → reports/perf/booking/
make booking-db                     # also upgrades an older database in place (adds host blocks; keeps data)
make booking-reset                  # local only: drop + recreate the 6 booking tables and re-import the seed
```

The UI: open `http://localhost:8002/ui`. Set `BOOKING_DEV_TOKEN_ENDPOINT=true` in `.env` to use the
"Get dev token" button, or paste a token from `make booking-token`. Sign in as `guest-1001` in one tab and
`host-501` in another to watch a request go requested → pending_host → confirmed live. As `host-501`, "Manage
availability" blocks and releases nights; the guest tab's calendar marks them taken/free as soon as the push arrives.

## Integrations with other services

Each integration is optional: with the URL empty or the service unreachable, Booking falls back as shown, so
it runs on its own for tests and demos. Use the same `JWT_SECRET` (and `JWT_ISSUER`, if set) on every service.

| Service | Booking calls | Default (URL empty) | To use the real service |
|---|---|---|---|
| Property (A), `services/property`, port 8003 | `POST /properties/get` | `data/seed/generated/properties.json` | `PROPERTY_SOURCE=http`, `PROPERTY_SERVICE_URL=http://127.0.0.1:8003` |
| User (A), `services/user`, port 8001 | `POST /guests/get` (saved-properties count) | seed `guests.json` | `USER_SERVICE_URL=http://127.0.0.1:8001` |
| Analytics (C), `services/platform`, port 8006 | `GET /analytics/host/{host_id}` (views/saves) | `null` in the host dashboard | `ANALYTICS_SERVICE_URL=http://127.0.0.1:8006` |
| AI (D), `services/ai`, port 8005 | `GET /ai/guests/{guest_id}/summary` (match score, approvals) | `null` in the guest dashboard | `AI_SERVICE_URL=http://127.0.0.1:8005` |

Host property lists always come from the fixed 200-property seed pool.

The retry policy (200 ms / 1 s / 5 s) comes from the shared consumer helper `shared/consumer.py` (C, task 3.5);
`booking_worker/consumer_utils.py` keeps the Booking-specific decode, payload validation and DLQ envelope.

Other services call Booking's internal endpoints with a service JWT: `/internal/availability/check` (Property
search), `/internal/properties/{property_id}/active-reservations` (Property archive guard) and
`/internal/reservations/{reservation_id}` (Review). See [`docs/api/booking.md`](../../docs/api/booking.md).
