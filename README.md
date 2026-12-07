# Group 6 · Airbnb Distributed Platform (DATA 260)

An Airbnb-style rental platform built as separate services that communicate through Kafka.
Bookings are stored in MySQL, while reviews, messages and AI records are stored in MongoDB. AI recommendations come from three agents
that debate each request, and a person approves the final pick. The demo runs on one AWS EC2 instance
([deploy/aws](deploy/aws/README.md)).

| Role | Member | Owns |
|---|---|---|
| A | Xuanhua Li | Users, properties, seed data, MySQL schema → [services/user](services/user/README.md), [services/property](services/property/WRITES.md) |
| B | Ayushi Shringi | Booking API, booking worker, availability → [services/booking-api](services/booking-api/README.md) |
| C | Jietian (Matthew) Chen | Kafka platform, Messaging, Analytics, CI → [services/platform](services/platform/README.md) |
| D | Haozhe Wang | AI service, Kafka Chair, debate panel → [services/ai](services/ai/README.md) |
| E | Xu Wang | Agents, evaluation, semantic cache, Review service → [services/agents](services/agents/), [services/review](services/review/), [benchmarks](benchmarks/) |

How we work: one branch per task, merged by pull request ([CONTRIBUTING.md](CONTRIBUTING.md)).

## Architecture

```text
 Roam website :80 (guest + host) ─┐
 Browser ──REST/WebSocket──▶ User 8001 · Property 8003 · Booking 8002 · Review 8004 · AI 8005 · Platform 8006
                                   │ each service writes its own store, then publishes an event
                                   ▼
                      Kafka (key = property_id / conversation_id / trace_id)
       booking.* · property.* · review.* · message.created · ai.* · debate.round.0/1/2 · platform.dlq
                                   │
            ┌──────────────────────┼──────────────────────────┬─────────────────────┐
     booking worker ×2       Analytics worker           AI Chair + agents       other consumers
     (MySQL transaction)     (Mongo event log)          (Parser, Matching,
                                                         Risk, Fairness)
  MySQL: users, properties, reservations, availability_blocks      MongoDB: reviews, messages, ai_*
  Redis: property search cache                                      Ollama: qwen2.5:3b (local LLM)
```

Every event uses the shared envelope ([shared/envelope.schema.json](shared/envelope.schema.json)) with an
`idempotency_key`. Consumers skip duplicates, retry 3 times (0.2 s / 1 s / 5 s) and then send to
`platform.dlq`. Topic list and rules: [docs/api/00_conventions.md](docs/api/00_conventions.md).

## Repository layout

| Path | What |
|---|---|
| `services/user`, `services/property` | User and Property APIs (A) |
| `services/booking-api`, `services/booking-worker` | Booking API and worker (B) |
| `services/platform` | Messaging, Analytics, platform dashboard (C) |
| `services/ai` | AI API, Chair, agent workers, debate panel and AI dashboard (D, E) |
| `services/agents` | Parser, semantic cache, Matching, Risk, Fairness, Reflection, Chair rule (E) |
| `services/review` | Review service (E) |
| `services/pipeline_perf` | Slide 5 four-configuration benchmark (E) |
| `shared/` | event envelope schema and shared Kafka consumer (retry, DLQ) |
| `db/mysql`, `db/mongo` | MySQL schema (01–05) and Mongo collections/indexes |
| `data/seed` | reproducible synthetic seed (random seed 260) |
| `benchmarks/` | 50 benchmark requests, human labels, runs and evaluation results |
| `reports/` | measured performance evidence |
| `docs/` | API document ([api_design.md](docs/api_design.md)), per-service contracts in `docs/api/`, [entities.md](docs/entities.md) |
| `frontend/` | Roam guest and host website (`frontend/web`), Booking console (`frontend/booking`), User/Property client (`frontend/user-property`) |
| `deploy/aws` | AWS deployment: one EC2 instance, systemd units, demo helper, JMeter plan |

## Run on AWS

The whole platform runs on one EC2 instance (Ubuntu 24.04): Kafka, MySQL, MongoDB and Redis in Docker, and every
service and worker as a `systemd` unit that restarts on failure and logs to `/var/log/airbnb/<unit>.log`.
Full guide: [deploy/aws/README.md](deploy/aws/README.md).

```sh
bash deploy/aws/launch.sh up --ollama              # laptop: key pair, security group, instance (~10 min first boot)
bash deploy/aws/launch.sh info                     # public IP, ssh command, URLs
# on the instance (ssh, then cd app):
bash deploy/aws/ctl.sh status                      # units, containers, health of every API
bash deploy/aws/ctl.sh topics | groups | tail booking.updated   # Kafka
bash deploy/aws/ctl.sh logs-all                    # application logs
bash deploy/aws/ctl.sh token guest-1001            # dev JWT
```

| Page | URL |
|---|---|
| Roam website (guest + host) | `http://<ip>/` |
| Booking console, Reviews, AI panel, AI dashboard, Platform | `:8002/ui`, `:8004/reviews/ui`, `:8005/ai/panel`, `:8005/ai/dashboard`, `:8006/platform` |
| User/Property client | SSH tunnel to `127.0.0.1:8007` (loopback only) |

Load test against the instance: [deploy/aws/jmeter/aws_load.jmx](deploy/aws/jmeter/aws_load.jmx) (property search plus
booking create → get). Run `bash deploy/aws/launch.sh down` when finished.

## Run locally

Requirements: Docker, Python 3.11, and (optional, for the AI parser and explanation) [Ollama](https://ollama.com) with `qwen2.5:3b`.
Use the **same `JWT_SECRET`** for every service.

**1. Infrastructure, topics and data**

```sh
docker compose -f infra/docker-compose.yml up -d kafka mysql mongodb redis
make booking-venv booking-topics booking-db booking-seed    # MySQL booking tables + seed
make platform-venv platform-topics platform-init platform-seed   # remaining topics, Mongo indexes + seed
python3 scripts/import_user_property_seed.py --verify-only  # users/properties (see data/seed/IMPORT_MYSQL.md for an empty DB)
```

**2. Services** (one terminal each, from the repo root)

| Service | Command | URL |
|---|---|---|
| User (A) | `PYTHONPATH=services/user:services/property services/user/.venv/bin/python -m uvicorn user_api.app:app --port 8001` | :8001/docs |
| Property (A) | same, with `property_api.app:app --port 8003` | :8003/docs |
| Booking API (B) | `make booking-api` | :8002/docs, UI at :8002/ui |
| Booking worker (B) | `make booking-worker` (start 2 with different `WORKER_ID`) | |
| Review (E) | `cd services/review && uvicorn review_api.app:app --port 8004` | :8004/reviews/ui, :8004/docs |
| User/Property client (A) | `services/user/.venv/bin/python frontend/user-property/server.py` (needs User 8001 and Property 8003) | :8007 |
| Roam website (B) | `set -a; . ~/airbnb.env; set +a; PYTHONPATH=. .venv/bin/python frontend/web/server.py --port 8000` ([frontend/web](frontend/web/README.md)) | :8000 |
| Platform (C) | `make platform-api` and `make platform-worker` | :8006/platform |
| AI (D) | `PYTHONPATH=services/ai uvicorn ai_api.app:app --port 8005`, plus `python -m ai_workers.chair_worker` and `python -m ai_workers.agent_worker <parser\|matching\|risk\|fairness>` | :8005/ai/panel, :8005/ai/dashboard |

Optional: Redis caching for property search, plus its invalidator, is described in [services/property/CACHE.md](services/property/CACHE.md).
AI agents can run the reflection step live with `AGENT_REFLECT=on` (default `off`); see [services/ai/README.md](services/ai/README.md).

Details and environment variables are in each service's README. Dev tokens: `make booking-token SUB=guest-1001 ROLE=guest`
or `python services/ai/scripts/dev_token.py guest-demo guest`.

## Tests

```sh
make test-venv test     # Platform, seed/importer, AI and Booking tests (Booking uses airbnb_booking_test: make booking-test-db)
services/user/.venv/bin/python -m unittest discover -s tests/user_property -p 'test_*.py'
cd services/review && python -m pytest -q tests
```

CI runs the same checks in [.github/workflows/platform.yml](.github/workflows/platform.yml).

## AI evaluation (benchmarks/)

50 fixed requests (`benchmarks/requests.json`) were labeled independently by two people and then adjudicated
(`benchmarks/labeling/`). Each configuration is scored with `benchmarks/eval.py`, and all results
are in [benchmarks/results/summary.csv](benchmarks/results/summary.csv).

| Configuration | Mean rank of human top pick (lower is better) |
|---|---|
| Baseline (filter count) | 3.30 |
| Single agent (matcher-v1) | 2.86 |
| Debate without Auditor | 2.84 |
| Full debate | 2.94 |
| Human agreement ceiling | 1.95 |

Other results: semantic cache 50/50 paraphrase hits with 0 wrong reuses in 89 trap pairs
(`semantic_cache_eval.json`); human approval of 30 recommendations (`approval_summary.json`);
matcher-v2/v3 were tested and rejected (3.34, 3.28), and explanation-v2 was adopted (`explanation_v2_eval.json`).

```sh
python3 benchmarks/run_debate.py      # rerun the debate on all 50 requests
python3 benchmarks/eval.py benchmarks/results/full_debate.csv \
  --labels benchmarks/labeling/labels_xu.csv benchmarks/labeling/labels_xuanhua.csv \
  --final benchmarks/labeling/labels_final.csv
```

## Performance evidence

Summary: [reports/performance.md](reports/performance.md)

- Booking (B): 107.3 / 164.3 / 187.7 / 136.7 bookings/s at concurrency 1 / 10 / 25 / 50, zero double bookings → `reports/perf/booking/`
- Kafka → Mongo (C): 471.5 records/s with 1 consumer, 585.1 with 3 (3 partitions) → `reports/perf/kafka/`
- AI (D): debate latency, agent timeout, invalid output, three concurrent debates → `reports/perf/ai/`
- AI live reflection (`AGENT_REFLECT=on`): 50/50 live rankings equal the committed benchmark run, p50 5.29 s, p95 5.55 s and three concurrent debates matched the offline benchmark → `reports/perf/ai/all-requests_reflect.json`, `three-debates_reflect.json`
- Property search, JMeter (A): index on vs off, 1–50 threads, about 36–38 req/s either way, cache off → `reports/perf/property/`
- Property search cache (A): 100 threads, cache off 36.7 req/s → on 100.7 req/s, p95 3.0 s → 1.1 s, 0 errors → `reports/perf/property/jmeter_cache_*`
- AI timing breakdown (D): first agent update p50 14 ms, challenge 23 ms, verdict 25 ms, verdict on screen 525 ms (0.5 s stream poll) → `reports/perf/ai/timings.json`
- **Four-configuration comparison (slide 5)**: one workflow (guest free text → parse → property search on the 25,370-row fixture → result stored), 100 threads × 2 loops = 200 requests per configuration, cold caches, all runs COMPLETE with 0 failures → `reports/perf/pipeline/` (harness: [services/pipeline_perf](services/pipeline_perf/README.md))

| Configuration | Completed req/s | Model calls | Parse cache hit rate | API reply p50 |
|---|---|---|---|---|
| B: model on every request | 0.169 | 200 | – | 433 s |
| B+S: + semantic cache | 0.193 | 130 | 35% | 262 s |
| B+S+K: + Kafka worker group | 0.459 | 55 | 73% | 0.14 s |
| B+S+K+Other: + Redis search cache | 0.477 | 53 | 74% | 0.12 s |

The local model is the bottleneck (about 3.4 s per parse). Kafka gives the largest gain because the worker processes requests in order, so earlier parses are cached before their paraphrases arrive; the Redis search cache adds little once parsing dominates.
