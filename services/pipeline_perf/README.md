# Slide 5: B / B+S / B+S+K / B+S+K+Other on one workflow

Owner: Xu (E). Kafka worker and completion timing to be reviewed by Matthew (C). Search API, fixture and Redis cache: Carol (A).

## What is measured

**Workflow (same for all four):** a guest's free-text search → **parse** (Parser agent logic, `qwen2.5:3b`, schema validation and one retry) → **search** (`POST /properties/search` on Carol's isolated search API, 25,370-row fixture) → result written to MongoDB `perf_pipeline`.

| Config | What changes |
|---|---|
| **B** | Synchronous HTTP. Every request calls the model. Search API with cache **OFF** (:8014). |
| **B+S** | + parse cache: exact text, then the semantic cache (hard-token gate + similarity ≥ 0.90). Starts empty for each run. |
| **B+S+K** | + Kafka: the API validates the shared envelope, publishes to `perf.search.requested` (3 partitions, acks=all) and returns **202**. Worker: consumer group `perf-pipeline`, 3 consumers, shared retry/DLQ helper, commit after the store write. |
| **B+S+K+Other** | + Redis listing-search cache: the worker searches the cache **ON** API (:8015). |

**Workload (fixed count, agreed with Carol in #53):** `workload.tsv` = the 50 benchmark requests + their 50 paraphrases, fixed order (seed 260). 100 threads × 2 loops = **200 requests per configuration**, all threads start together. We use a fixed count instead of a fixed duration because B completes well under 1 request/s: a fixed duration would give B a few dozen samples and the cached setups thousands, so the bars would not compare the same work.

**Cold start for every run:** each configuration starts with an empty parse cache (restart `api.py`, and `worker.py` for K) **and** an empty Redis search cache (`python services/pipeline_perf/cold_start.py`, which deletes only `property-search:v1:*` keys). Restarting the search API does not clear Redis.

**A run counts only if `report.py` marks it COMPLETE:** no pending or missing requests, no stored failures, no client HTTP errors, and the cache outcomes match the configuration (B, B+S, B+S+K: search `BYPASS` only; B+S+K+Other: at least one `MISS` and one `HIT`; B: parse `off`). Otherwise the run is `INCOMPLETE` or `INVALID` with the reasons, and `--chart` refuses to draw it.

**Completion metric (the bar):** completed requests / (last completion − first acceptance). This counts results written to the store, not HTTP replies, so a 202 does not count as done. Also reported: end-to-end p50/p95/p99 (completion − acceptance), error rate, model calls, parse-cache hit rate, search-cache outcomes, and client HTTP latency.

## Setup (once)

```bash
docker compose -f infra/docker-compose.yml up -d kafka mongodb mysql redis
ollama pull qwen2.5:3b && ollama pull nomic-embed-text
pip install fastapi uvicorn pymongo confluent-kafka jsonschema matplotlib redis
# Carol's isolated search APIs (see services/property/SEARCH_CACHE_PERFORMANCE.md):
services/user/.venv/bin/python services/property/scripts/search_perf_api.py --port 8014 --cache off   # terminal A
services/user/.venv/bin/python services/property/scripts/search_perf_api.py --port 8015 --cache on    # terminal B
```

Don't run the Platform worker or other load on the machine during runs.

## Runs (one configuration at a time, from the repo root)

```bash
# before EVERY run: (re)start api.py / worker.py with the flags below, then
python services/pipeline_perf/cold_start.py

# B
python services/pipeline_perf/api.py --config B --mode sync --semantic-cache off --search-url http://127.0.0.1:8014
python services/pipeline_perf/load.py --run-id B-1

# B+S   (restart api.py so the parse cache starts empty)
python services/pipeline_perf/api.py --config B+S --mode sync --semantic-cache on --search-url http://127.0.0.1:8014
python services/pipeline_perf/load.py --run-id BS-1

# B+S+K
python services/pipeline_perf/api.py --config B+S+K --mode kafka
python services/pipeline_perf/worker.py --semantic-cache on --search-url http://127.0.0.1:8014
python services/pipeline_perf/load.py --run-id BSK-1          # waits until the queue drains

# B+S+K+Other   (restart api.py and worker.py, run cold_start.py; worker uses the cache-ON search API)
python services/pipeline_perf/api.py --config B+S+K+Other --mode kafka
python services/pipeline_perf/worker.py --semantic-cache on --search-url http://127.0.0.1:8015
python services/pipeline_perf/load.py --run-id BSKO-1

python services/pipeline_perf/report.py --chart B-1 BS-1 BSK-1 BSKO-1    # refuses if any run is not COMPLETE
```

Failures are always terminal: invalid model output (including non-object JSON such as `[]`) → `failed INVALID_AGENT_OUTPUT`; any other permanent error → `failed INTERNAL`; transient errors → HTTP 503 (sync) or shared retries 0.2/1/5 s then `platform.dlq`, and the DLQ'd request is marked `failed`. A request never stays `accepted` after its handler returns.

Results go to `reports/perf/pipeline/<run_id>/` (`client.csv`, `summary.json`), plus `summary.csv` and `throughput.png`.
JMeter alternative to `load.py`: `jmeter -n -t services/pipeline_perf/pipeline.jmx -Jrun_id=B-1 -Jport=8020 -l reports/perf/pipeline/B-1/results.jtl`, then `report.py`.

## What to expect

- **B is slow on purpose:** 200 model calls through one local Ollama, about 3 s each, so roughly 10 minutes and well under 1 request/s. It shows why caching matters.
- **S** removes repeated and paraphrased parses. All 100 threads start at once, so many first-loop requests miss before any parse is cached. The reported hit rate is what this workload really got.
- **K** makes the API reply immediately (202, low client latency), but the model is still the bottleneck. Completed throughput may stay close to B+S, and end-to-end latency includes the Kafka queue. Report it as measured.
- **Other** shortens only the search step, so its gain is largest when parses are cached.

Model calls use a 1800 s timeout (`PERF_MODEL_TIMEOUT_S`), not the agent's 120 s: with 100 queued requests on one local Ollama the last request waits several minutes, and a short timeout would cancel it (Ollama logs `stop: cancel task`) and count queueing as failure. Record the machine (CPU, RAM), `OLLAMA_NUM_PARALLEL` and the run date in the report. Run each configuration twice if time allows.

## Tests

```bash
python3 -m pytest -q services/pipeline_perf/tests      # no Ollama/Kafka/Mongo needed
```
