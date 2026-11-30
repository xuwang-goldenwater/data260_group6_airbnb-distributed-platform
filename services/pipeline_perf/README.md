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

**Workload:** `workload.tsv` = the 50 benchmark requests + their 50 paraphrases, fixed order (seed 260). 100 threads × 2 loops = 200 requests, all threads start together.

**Completion metric (the bar):** completed requests / (last completion − first acceptance). This counts results written to the store, not HTTP replies, so a 202 does not count as done. Also reported: end-to-end p50/p95/p99 (completion − acceptance), error rate, model calls, parse-cache hit rate, search-cache outcomes, and client HTTP latency.

## Setup (once)

```bash
docker compose -f infra/docker-compose.yml up -d kafka mongodb mysql redis
ollama pull qwen2.5:3b && ollama pull nomic-embed-text
pip install fastapi uvicorn pymongo confluent-kafka jsonschema matplotlib
# Carol's isolated search APIs (see services/property/SEARCH_CACHE_PERFORMANCE.md):
services/user/.venv/bin/python services/property/scripts/search_perf_api.py --port 8014 --cache off   # terminal A
services/user/.venv/bin/python services/property/scripts/search_perf_api.py --port 8015 --cache on    # terminal B
```

Restart the search APIs between configurations so each run starts with a cold Redis/search state. Don't run the Platform worker or other load on the machine during runs.

## Runs (one configuration at a time, from the repo root)

```bash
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

# B+S+K+Other   (restart worker.py: empty parse cache, cache-ON search API)
python services/pipeline_perf/api.py --config B+S+K+Other --mode kafka
python services/pipeline_perf/worker.py --semantic-cache on --search-url http://127.0.0.1:8015
python services/pipeline_perf/load.py --run-id BSKO-1

python services/pipeline_perf/report.py --chart B-1 BS-1 BSK-1 BSKO-1
```

Results go to `reports/perf/pipeline/<run_id>/` (`client.csv`, `summary.json`), plus `summary.csv` and `throughput.png`.
JMeter alternative to `load.py`: `jmeter -n -t services/pipeline_perf/pipeline.jmx -Jrun_id=B-1 -Jport=8020 -l reports/perf/pipeline/B-1/results.jtl`, then `report.py`.

## What to expect

- **B is slow on purpose:** 200 model calls through one local Ollama, about 3 s each, so roughly 10 minutes and well under 1 request/s. It shows why caching matters.
- **S** removes repeated and paraphrased parses. All 100 threads start at once, so many first-loop requests miss before any parse is cached. The reported hit rate is what this workload really got.
- **K** makes the API reply immediately (202, low client latency), but the model is still the bottleneck. Completed throughput may stay close to B+S, and end-to-end latency includes the Kafka queue. Report it as measured.
- **Other** shortens only the search step, so its gain is largest when parses are cached.

Record the machine (CPU, RAM), `OLLAMA_NUM_PARALLEL` and the run date in the report. Run each configuration twice if time allows.

## Tests

```bash
python3 -m pytest -q services/pipeline_perf/tests      # no Ollama/Kafka/Mongo needed
```
