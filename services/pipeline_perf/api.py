"""Pipeline benchmark API. One process per configuration.

  python services/pipeline_perf/api.py --config B           --mode sync  --semantic-cache off --search-url http://127.0.0.1:8014
  python services/pipeline_perf/api.py --config B+S         --mode sync  --semantic-cache on  --search-url http://127.0.0.1:8014
  python services/pipeline_perf/api.py --config B+S+K       --mode kafka   (+ worker.py --semantic-cache on --search-url :8014)
  python services/pipeline_perf/api.py --config B+S+K+Other --mode kafka   (+ worker.py --semantic-cache on --search-url :8015, cache ON)

POST /perf/search  {"text": "...", "request_id": "..."}  header X-Run-Id
  sync : does the work, writes the completion, returns 200 with the result
  kafka: validates, publishes the shared envelope to perf.search.requested, returns 202
GET  /perf/progress?run_id=   accepted / completed / failed counts (poll until the queue drains)
"""
import argparse
import secrets
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fastapi import FastAPI, Header  # noqa: E402
from fastapi.responses import JSONResponse  # noqa: E402
from pydantic import BaseModel, Field  # noqa: E402

from core import TRANSIENT, ParseCache, Pipeline, run_and_record  # noqa: E402


class Req(BaseModel):
    text: str = Field(min_length=5, max_length=2000)
    request_id: str | None = Field(default=None, max_length=60)


def create_app(config, mode, store, pipeline=None, publisher=None, clock=time.time):
    app = FastAPI(title=f"pipeline perf {config}")

    @app.on_event("startup")
    async def more_threads():
        # 100 concurrent sync requests: let all of them run instead of the default 40 worker threads
        import anyio.to_thread
        anyio.to_thread.current_default_thread_limiter().total_tokens = 120

    @app.post("/perf/search")
    def perf_search(body: Req, x_run_id: str = Header("run")):
        rid = body.request_id or secrets.token_hex(8)
        if not store.accept(x_run_id, rid, body.text, config, clock()):
            return JSONResponse({"error": {"code": "DUPLICATE_REQUEST", "request_id": rid}}, status_code=409)
        if mode == "kafka":
            from kafka_io import TOPIC, request_event
            ev = request_event(x_run_id, rid, body.text, config)
            try:
                publisher.publish(TOPIC, ev["trace_id"], ev)
            except Exception as e:
                store.finish(x_run_id, rid, "failed", {"error": f"PUBLISH_FAILED: {e}"}, clock())
                return JSONResponse({"error": {"code": "PUBLISH_FAILED", "retryable": True}}, status_code=503)
            return JSONResponse({"request_id": rid, "status": "accepted", "trace_id": ev["trace_id"]}, status_code=202)
        try:
            out = run_and_record(pipeline, store, x_run_id, rid, body.text, clock)
        except TRANSIENT as e:
            store.finish(x_run_id, rid, "failed", {"error": f"DEPENDENCY_UNAVAILABLE: {e}"[:300]}, clock())
            return JSONResponse({"error": {"code": "DEPENDENCY_UNAVAILABLE", "retryable": True}}, status_code=503)
        if out is None:
            err = next((d.get("error", "") for d in store.docs(x_run_id) if d["request_id"] == rid), "")
            code = err.split(":", 1)[0] or "FAILED"
            return JSONResponse({"error": {"code": code, "request_id": rid}},
                                status_code=422 if code == "INVALID_AGENT_OUTPUT" else 500)
        return {"request_id": rid, "status": "completed", "parse_cache": out["parse_cache"],
                "search_cache": out["search_cache"], "top_property_ids": out["top_property_ids"]}

    @app.get("/perf/progress")
    def progress(run_id: str):
        docs = store.docs(run_id)
        count = lambda s: sum(d["status"] == s for d in docs)  # noqa: E731
        return {"run_id": run_id, "config": config, "accepted": len(docs), "completed": count("completed"),
                "failed": count("failed"), "pending": count("accepted")}

    @app.get("/perf/info")
    def info():
        return {"config": config, "mode": mode,
                "semantic_cache": bool(pipeline and pipeline.cache.enabled)}

    return app


if __name__ == "__main__":
    import uvicorn
    from core import MongoStore
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--config", required=True, choices=["B", "B+S", "B+S+K", "B+S+K+Other"])
    a.add_argument("--mode", required=True, choices=["sync", "kafka"])
    a.add_argument("--semantic-cache", choices=["on", "off"], default="off")
    a.add_argument("--search-url", default="http://127.0.0.1:8014")
    a.add_argument("--port", type=int, default=8020)
    args = a.parse_args()
    store, pipe, pub = MongoStore(), None, None
    if args.mode == "sync":
        pipe = Pipeline(ParseCache(args.semantic_cache == "on"), args.search_url)
    else:
        from kafka_io import Publisher, ensure_topics
        ensure_topics()
        pub = Publisher("pipeline-perf-api")
    uvicorn.run(create_app(args.config, args.mode, store, pipe, pub), host="127.0.0.1", port=args.port,
                access_log=False)
