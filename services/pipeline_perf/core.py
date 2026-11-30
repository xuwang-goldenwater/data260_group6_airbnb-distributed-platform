"""Common workflow for the slide 5 comparison: guest free text -> parse -> property search.

One request = parse the guest's sentence into a structured search (Parser agent, qwen2.5:3b)
and run that search against the isolated Property search API. The four configurations only
switch layers on or off around this same work:

  B            sync HTTP; every request calls the model; search cache OFF API
  B+S          + parse cache (exact text, then semantic_cache.SemanticCache gates)
  B+S+K        + API publishes to Kafka and returns 202; a worker consumer group does the work
  B+S+K+Other  + Redis listing-search cache (point SEARCH_URL at the cache ON search API)

Completion = the result is written to the store (MongoDB collection perf_pipeline). The
parse cache lives in memory and starts empty for every run, so no run reuses another's work,
and nothing is written to the benchmark cache files.
"""
import importlib.util
import json
import os
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
AGENTS = ROOT / "services" / "agents"


def _load(name, filename):
    spec = importlib.util.spec_from_file_location(name, AGENTS / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


agent_parser = _load("perf_agent_parser", "parser.py")
semantic_cache = _load("perf_semantic_cache", "semantic_cache.py")

TOPIC = "perf.search.requested"
SEARCH_CACHE_KEY_PATTERN = "property-search:v1:*"     # Carol's Redis search cache keys (listings_core/search_cache.py)
TRANSIENT = (urllib.error.URLError, TimeoutError, ConnectionError)
# Under load every request queues behind the same local Ollama (about 3 s per parse). With 100
# concurrent requests the last one waits ~5 minutes, so the agent's 120 s timeout would cancel
# queued requests and count them as failures. The benchmark measures queueing, so it waits.
MODEL_TIMEOUT_S = float(os.environ.get("PERF_MODEL_TIMEOUT_S", "1800"))


def call_model(messages, timeout=None):
    """Same request as parser.call_ollama (model, schema, temperature 0, seed 260), longer timeout."""
    body = json.dumps({"model": agent_parser.MODEL, "messages": messages, "format": agent_parser.SCHEMA,
                       "stream": False, "options": {"temperature": 0, "seed": 260}}).encode()
    req = urllib.request.Request(f"{agent_parser.OLLAMA_URL}/api/chat", data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout or MODEL_TIMEOUT_S) as resp:
        return json.loads(resp.read())["message"]["content"]


class ParseFailed(Exception):
    """The model did not produce a valid parse after one retry (permanent for this request)."""


# ---------------------------------------------------------------- parse cache (S)
class ParseCache:
    """Exact text first, then the semantic cache (hard-token gate + similarity gate).
    enabled=False means every request goes to the model (configuration B)."""

    def __init__(self, enabled, semantic=None):
        self.enabled = enabled
        self.exact = {}
        self.semantic = semantic if semantic is not None else (
            semantic_cache.SemanticCache(path=Path("/nonexistent/perf-semantic.json")) if enabled else None)
        self.lock = threading.Lock()

    def lookup(self, text):
        """Return (request or None, outcome exact|semantic|miss|off, vector for add())."""
        if not self.enabled:
            return None, "off", None
        with self.lock:
            if text in self.exact:
                return self.exact[text], "exact", None
        try:
            q, diag = self.semantic.lookup(text)
        except TRANSIENT:
            return None, "miss", None                  # embedding model down: parse normally
        if q is not None:
            return q, "semantic", None
        return None, "miss", diag.get("vector")

    def add(self, text, q, vector):
        if not self.enabled:
            return
        with self.lock:
            self.exact[text] = q
            if vector is not None:
                self.semantic.add(text, q, vector)


def parse_with_model(text, call=None):
    """Parser agent logic (validate, one retry with the errors). Returns (request, model_calls)."""
    call = call or call_model
    messages = [{"role": "system", "content": agent_parser.SYSTEM_PROMPT},
                {"role": "user", "content": f"Message: {text}"}]
    for attempt in (1, 2):
        content = call(messages)                        # URLError propagates: transient
        try:
            raw = json.loads(content)
            if not isinstance(raw, dict):
                raise TypeError(f"expected a JSON object, got {type(raw).__name__}")
            q = agent_parser.normalize(raw)
            problems = agent_parser.validate(q)
        except (ValueError, KeyError, TypeError, AttributeError) as e:   # JSONDecodeError is a ValueError
            problems = [f"output was not a valid JSON object: {e}"]
        if not problems:
            return q, attempt
        messages += [{"role": "assistant", "content": content},
                     {"role": "user", "content": f"Invalid: {'; '.join(problems)}. Return corrected JSON."}]
    raise ParseFailed("; ".join(problems))


# ---------------------------------------------------------------- search
def search_body(q):
    body = {"location": q["city"], "guest_count": q["guests"],
            "maximum_nightly_price": float(q["max_nightly_price"]),
            "required_amenities": list(q["required_amenities"] or []),
            "sort": "rating_desc", "page_size": 10}
    if q.get("min_rating"):
        body["minimum_rating"] = float(q["min_rating"])
    return body


def http_search(url, q, timeout=120):
    """POST {url}/properties/search (undated public search, as in the cache experiment)."""
    req = urllib.request.Request(f"{url.rstrip('/')}/properties/search", data=json.dumps(search_body(q)).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read())
        return {"total": data.get("total"), "top": [i["property_id"] for i in data.get("items", [])],
                "search_cache": resp.headers.get("X-Search-Cache", "unknown")}


# ---------------------------------------------------------------- pipeline
class Pipeline:
    def __init__(self, cache, search_url=None, search=None, model_call=None):
        self.cache = cache
        self.search = search or (lambda q: http_search(search_url, q))
        self.model_call = model_call

    def process(self, text):
        t0 = time.perf_counter()
        q, outcome, vector = self.cache.lookup(text)
        calls = 0
        if q is None:
            q, calls = parse_with_model(text, self.model_call)
            self.cache.add(text, q, vector)
        t1 = time.perf_counter()
        found = self.search(q)
        t2 = time.perf_counter()
        return {"parse_cache": outcome, "model_calls": calls, "parse_ms": round((t1 - t0) * 1000, 1),
                "search_ms": round((t2 - t1) * 1000, 1), "search_cache": found["search_cache"],
                "result_total": found["total"], "top_property_ids": found["top"], "request": q}


# ---------------------------------------------------------------- store
class MongoStore:
    """One document per (run_id, request_id). complete() only succeeds once: duplicate Kafka
    deliveries or retries never overwrite the first completion time."""

    def __init__(self, uri=None, db=None):
        from pymongo import MongoClient
        self.col = MongoClient(uri or os.environ.get("MONGO_URI", "mongodb://localhost:27017"),
                               serverSelectionTimeoutMS=30000, socketTimeoutMS=60000)[db or os.environ.get("MONGO_DB", "airbnb")]["perf_pipeline"]
        self.col.create_index([("run_id", 1), ("completed_at", 1)])

    def accept(self, run_id, request_id, text, config, when):
        from pymongo.errors import DuplicateKeyError
        try:
            self.col.insert_one({"_id": f"{run_id}:{request_id}", "run_id": run_id, "request_id": request_id,
                                 "text": text, "config": config, "accepted_at": when, "status": "accepted"})
            return True
        except DuplicateKeyError:
            return False

    def is_done(self, run_id, request_id):
        d = self.col.find_one({"_id": f"{run_id}:{request_id}"}, {"status": 1})
        return bool(d and d["status"] in ("completed", "failed"))

    def finish(self, run_id, request_id, status, fields, when):
        res = self.col.update_one({"_id": f"{run_id}:{request_id}", "status": "accepted"},
                                  {"$set": dict(fields, status=status, completed_at=when)})
        return res.modified_count == 1

    def docs(self, run_id):
        return list(self.col.find({"run_id": run_id}, {"_id": 0, "request": 0, "top_property_ids": 0}))


class MemoryStore:
    def __init__(self):
        self.d, self.lock = {}, threading.Lock()

    def accept(self, run_id, request_id, text, config, when):
        with self.lock:
            key = (run_id, request_id)
            if key in self.d:
                return False
            self.d[key] = {"run_id": run_id, "request_id": request_id, "text": text, "config": config,
                           "accepted_at": when, "status": "accepted"}
            return True

    def is_done(self, run_id, request_id):
        d = self.d.get((run_id, request_id))
        return bool(d and d["status"] in ("completed", "failed"))

    def finish(self, run_id, request_id, status, fields, when):
        with self.lock:
            d = self.d.get((run_id, request_id))
            if not d or d["status"] != "accepted":
                return False
            d.update(fields, status=status, completed_at=when)
            return True

    def docs(self, run_id):
        return [dict(v) for (r, _), v in self.d.items() if r == run_id]


def run_and_record(pipeline, store, run_id, request_id, text, clock=time.time):
    """Do the work and write a terminal status. Every request ends completed or failed:
      ParseFailed           -> failed INVALID_AGENT_OUTPUT (permanent, not retried)
      any other non-transient error -> failed INTERNAL (permanent)
      TRANSIENT errors      -> propagate; the caller retries or records the failure
    Returns the result dict, or None when the request failed."""
    try:
        out = pipeline.process(text)
    except ParseFailed as e:
        store.finish(run_id, request_id, "failed", {"error": f"INVALID_AGENT_OUTPUT: {e}"}, clock())
        return None
    except TRANSIENT:
        raise
    except Exception as e:                                        # noqa: BLE001 - must never stay pending
        store.finish(run_id, request_id, "failed", {"error": f"INTERNAL: {type(e).__name__}: {e}"[:300]}, clock())
        return None
    store.finish(run_id, request_id, "completed", out, clock())
    return out
