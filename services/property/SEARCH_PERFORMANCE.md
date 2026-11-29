# Isolated search index/JMeter experiment

Role A experiment: compare the existing `idx_properties_search_city_price`
secondary index when visible and invisible, using the actual Property public
search implementation. The normal application DB, original 200-property fixed
pool and other services' data/indexes are untouched. This adds a harness, not
an application feature or a precomputed performance claim.

## Requirements and scope

- Existing Role A Python environment and ignored local config (including
  MYSQL_HOST=::1 on Carol's Mac), Docker MySQL 8.4 and working JMeter 5.6.3.
- If `jmeter --version` works, a failing shell `java -version` alone is not a
  blocker: Homebrew's wrapper can select its own runtime. Actual Java version
  and vendor are logged by the test plan in each case's jmeter.log.
- The benchmark is an **undated public HTTP search with cache explicitly off**.
  It includes request validation, production SELECT/EXISTS filters, MySQL row and
  amenity hydration, Python sort/pagination and HTTP serialization. Booking,
  Redis, Kafka delivery and JWT authentication latency are excluded.
- Default fixture is 25 copies of the 200 synthetic seed listings: 5,000 listings
  and 19,825 property/amenity links, plus the original synthetic user/host/save
  fixtures. Replicas reuse listing templates/aggregate values; they are not new
  review evidence and never enter the AI benchmark labeling pool.

## 1. Validate and prepare the dedicated database

From the repository root:

```bash
services/user/.venv/bin/python services/property/scripts/prepare_search_perf.py
services/user/.venv/bin/python services/property/scripts/prepare_search_perf.py --apply
```

Default is checksum-validated dry-run with no Docker/database call. `--apply`
creates only `airbnb_search_perf`, grants the existing local service account
access to that DB, creates the six Role A tables plus an ownership marker, inserts
the derived fixture in one transaction and verifies every stored field through
a canonical content fingerprint. Root credentials stay inside the existing
MySQL container environment. No root password is printed or passed in argv.

Rerunning identical preparation verifies and returns ALREADY_PREPARED, with no
duplicate inserts. A conflicting/unmarked nonempty DB is refused, never reset.
An interrupted first insert can leave empty tables, which may safely be resumed.
Only `airbnb_search_perf` or `airbnb_search_perf_<1-20 lowercase letters/digits>`
names are accepted. Main `airbnb`, booking/test DBs and arbitrary names are
rejected before mutation. There is no DROP/TRUNCATE/reset option.

For another dataset size, select a **new** allowed DB, e.g.:

```bash
services/user/.venv/bin/python services/property/scripts/prepare_search_perf.py --database airbnb_search_perf_20k --copies 100 --apply
```

Pass that same --database to subsequent API/runner commands. Do not replace a
previous run's fixture or silently describe a 5,000-row run as a 200-row run.

## 2. Tests

```bash
services/user/.venv/bin/python -m unittest discover -s tests/user_property -p 'test_*.py' -v
LISTINGS_SEARCH_PERF_TEST=1 services/user/.venv/bin/python -m unittest discover -s tests/user_property -p 'test_search_performance.py' -v
```

The new opt-in test requires the prepared fixture. It toggles/restores only that
DB's target index, verifies identical actual SQL results and checks that the
invisible index is not selected. Default tests validate DB/URL restrictions,
fixture integrity/canonicalization, read-only routing, the JMX workload and
assertions, result parsing and distinction between possible/selected indexes.
Other optional MySQL tests retain their existing flags; no old flags are needed
for the dedicated performance test. No new Python packages are required.

## 3. Start a dedicated read-only API

In an additional terminal:

```bash
cd ~/Desktop/data260_group6_airbnb-distributed-platform
services/user/.venv/bin/python services/property/scripts/search_perf_api.py
```

This binds to 127.0.0.1:8014, forces the dedicated DB, disables cache regardless
of exported PROPERTY_CACHE_ENABLED, and uses the same Property search code.
Only POST /properties/search and GET /health, /ready, /internal/perf/info are
allowed. Mutation/other routes return 403 before handlers run. Existing services
do not need restart. Avoid simultaneous unrelated heavy tasks while measuring.

## 4. Validate the pipeline, then run measurements

In an operations terminal, first run a small plumbing check:

```bash
services/user/.venv/bin/python services/property/scripts/run_search_jmeter.py --threads 1 --loops 2 --rounds 1 --ramp 0
```

This small run proves the workflow, not meaningful performance. After checking
that it reports MEASURED, zero errors, and index_restored=true, run:

```bash
services/user/.venv/bin/python services/property/scripts/run_search_jmeter.py
```

Defaults: threads 1/10/25/50, 20 loops per thread, two rounds, one-second ramp,
ten separate HTTP warm-ups before each case. Index-on/off order alternates by
round and thread level. It runs JMeter in CLI/non-GUI mode with no automatic
HTTP retries. Every sample must have HTTP 200, cache BYPASS and the same response
SHA-256 as warm-up. Failed assertions count as errors even if HTTP status is 200.
No new samples/results are invented or inferred from unit tests.

`--html` optionally asks JMeter to generate its native HTML report per case.
`--jmeter /path/to/jmeter` selects a specific installation. Each case has a
bounded process timeout; raw logs remain available on failure.

## Index method and safeguards

MySQL invisible indexes stay defined/maintained but are normally unavailable to
the optimizer. Only the target search index is toggled; primary, relationship,
unique and other indexes stay unchanged. Every harness SQL connection explicitly
sets `use_invisible_indexes=off`. This is a comparison with/without that specific
index available, not a database with all indexes removed.

The runner checks the API's ownership marker, exact fixture fingerprint, DB name,
cache mode and loopback URL **before** changing visibility. It saves EXPLAIN JSON
for the production SELECT plus session optimizer settings and MySQL version.
Index-on does not FORCE the target index: possible_keys is not proof of use.
`search_index_used` is based on the selected key for table p. Report an unchanged
plan honestly if the optimizer prefers another access path.

The original visibility is restored in finally after success, errors, timeouts
or normal Ctrl+C. SIGKILL/power loss cannot run cleanup. Inspect the retained
summary, then restore the dedicated index if necessary:

```bash
services/user/.venv/bin/python services/property/scripts/run_search_jmeter.py --restore-index
```

That command makes only the dedicated performance DB's search index visible.
It never operates on the shared application DB.

## Evidence and interpretation

Each invocation creates a unique `reports/perf/property/jmeter_<UTC>_<id>/`:

- summary.json, summary.csv and generated README.md with case results/error rates;
- raw case results.jtl, JMeter stdout/jmeter logs, workload command and EXPLAIN;
- separate warmup.json with matching result hash and count;
- JMeter version text, machine/Python info, git HEAD/dirty state, harness/plan hashes, dataset source,
  copy count, full fixture fingerprint and index restoration outcome.

JMeter latency is recorded in milliseconds. Successful-only mean/p50/p95/p99
are explicit; errors, missing samples and failed runs cannot be reported as clean
measurements. Throughput is all measured requests divided by first-start to
last-end time, including ramp-up but excluding JVM startup/HTML generation.
Warm-up is not included. Repeated trials are retained separately; the script does
not claim statistical significance or guaranteed index improvements.

Inspect results before committing. Keep the actual JMX, raw JTL/EXPLAIN and notes
with the summary. Native HTML output is optional/reproducible and may be bulky.
Do not mix this workload/size with the earlier 200-property cache comparison.
Stop the extra 8014 API after measurements; the dedicated DB is retained as
reproducible evidence. No source data or main DB cleanup is needed.

Primary method references:
- https://jmeter.apache.org/usermanual/get-started.html (CLI load testing)
- https://dev.mysql.com/doc/refman/8.4/en/invisible-indexes.html (index visibility)

## Follow-up: 100 threads and Redis search cache

See [SEARCH_CACHE_PERFORMANCE.md](SEARCH_CACHE_PERFORMANCE.md) for the paired
cache OFF/ON harness. The original index comparison still defaults to cache OFF.
The default isolated fixture has 5,000 properties (200 × 25) and 25,370 rows across
six data tables; the metadata row is excluded. These are replicated synthetic
fixtures, not 25,370 independently random properties.
