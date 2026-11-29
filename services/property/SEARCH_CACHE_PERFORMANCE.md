# 100-thread search cache OFF/ON comparison

This supplements the index experiment; it does not replace it. Both API processes
use the isolated `airbnb_search_perf` fixture. Production User/Property processes,
shared `airbnb` database, fixed AI evaluation pool and existing result files are
unchanged. No new dependencies or SQL migrations are needed.

## Dataset size

The default fixture is **200 source properties × 25 copies = 5,000 properties**.
The six fixture tables contain **25,370 rows**, excluding the one metadata row:

| Table | Rows |
|---|---:|
| guests | 120 |
| hosts | 60 |
| properties | 5,000 |
| amenities | 5 |
| property_amenities | 19,825 |
| saved_properties | 360 |
| Total | 25,370 |

These are deterministic replicated synthetic fixtures derived from seed v1.2,
not 25,370 independent random listings. The total exceeds 10,000 database rows;
this count alone does not prove a requirement for independently random data points.
The generated report records actual table counts, source manifest and content hashes.
The AI quality benchmark still uses its original 200-property pool.

## Setup

Run from repository root; the existing ignored `services/user/.env` supplies
MySQL/Redis settings. On Carol's Mac, MySQL should remain `::1` to reach Docker.
Use the existing User virtual environment; no activation is necessary.

```bash
docker compose -f infra/docker-compose.yml up -d mysql redis
services/user/.venv/bin/python services/property/scripts/prepare_search_perf.py --apply
services/user/.venv/bin/python -m unittest discover -s tests/user_property -p 'test_search*performance.py' -v
```

`ALREADY_PREPARED` means the existing fixture was verified and reused. Do not
reset it. If the previous experiment was interrupted with its index invisible:

```bash
services/user/.venv/bin/python services/property/scripts/run_search_jmeter.py --restore-index
```

Start two **fresh** processes in separate terminals. Stop an old performance API
on port 8014 with Ctrl+C before replacing it. Both processes use the same server
options; only the cache flag and listening port differ. Each process uses one
Uvicorn worker, as in the prior experiment.

Terminal 1 — OFF:

```bash
cd ~/Desktop/data260_group6_airbnb-distributed-platform
services/user/.venv/bin/python services/property/scripts/search_perf_api.py --port 8014 --cache off
```

Terminal 2 — ON:

```bash
cd ~/Desktop/data260_group6_airbnb-distributed-platform
services/user/.venv/bin/python services/property/scripts/search_perf_api.py --port 8015 --cache on
```

Terminal 3 — smoke, then formal run if the smoke reports `MEASURED`:

```bash
cd ~/Desktop/data260_group6_airbnb-distributed-platform
services/user/.venv/bin/python services/property/scripts/run_search_cache_jmeter.py --threads 1 --loops 2 --rounds 1 --ramp 0
services/user/.venv/bin/python services/property/scripts/run_search_cache_jmeter.py
```

Default formal run: **100 threads × 20 loops × 2 modes × 2 rounds = 8,000 measured
requests**, plus 10 unmeasured warm-up requests per case. Mode order alternates
OFF/ON then ON/OFF. Do not run competing benchmarks during the measurement.
The default ramp is one second. A one-time barrier releases the first search
only after all threads arrive, making 100-thread overlap explicit. The startup
barrier is excluded from request timing; raw JTL must show 100 peak active threads. This is a finite-loop closed workload, not a
five-minute steady-state test. Peak active threads are retained in raw JTL.

## Validation and evidence

- Both API info endpoints must match the same owned fixture, mode and read-only
  guard. ON must reach Redis; a fallback cannot stand in for an enabled cache.
- The search index remains visible in both modes. This runner does not alter it.
- Every sample must return HTTP 200 and the same JSON content; object key order
  is ignored. Array order and field values must match. Warm-up must be nonempty.
- JMeter records the actual `X-Search-Cache` header as `cacheOutcome` in JTL.
  OFF requires BYPASS. ON allows HIT/MISS, must include hits, and rejects
  FALLBACK/RACE/BYPASS/missing headers. Expiry misses are counted, not hidden.
- The ON process uses a 300-second TTL. The report records it. This is a warm,
  repeated-query cache experiment; its hit rate is not a production estimate.
- A checksum verifies fixture rows before/after the complete run. No fixture
  writes or Redis flushes are performed. Keys include the isolated database.
- Raw JTL, commands, runtime versions, warm-up, EXPLAIN, summary CSV/JSON and a
  self-contained README go under `reports/perf/property/jmeter_cache_<run-id>`.
  Failures keep a FAILED report and raw files. CSV output uses LF newlines.
- Report mean/p50/p95/p99, errors, requests/s and cache hit rate. Keep results even
  if Redis provides no benefit. Shorter/failed cases are not clean measurements.

## Slide 5 scope

Label these cases **Search cache OFF** and **Search cache ON**, with throughput in
**completed search requests/s**. This measures actual Property HTTP, MySQL,
validation, hydration/filtering/sorting/pagination and application Redis caching.
It uses undated, public searches and excludes Booking availability, authentication,
AI model calls, semantic caching, Kafka processing and human decision time.

Therefore this pair alone does not establish the required B / B+S / B+S+K /
B+S+K+Other comparison. The team must measure those four configurations on the
same complete workload and completion boundary. Do not mix AI workflows/s,
Kafka records/s, accepted asynchronous requests/s and completed searches/s in one
comparison. The semantic cache and this exact listing search cache are distinct.

After measurements finish, Ctrl+C the two dedicated performance API processes.
Leave existing application services and databases intact.
