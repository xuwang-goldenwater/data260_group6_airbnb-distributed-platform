"""Pipeline benchmark worker for B+S+K and B+S+K+Other.

One process, N consumer threads in consumer group perf-pipeline (one per partition, default 3),
sharing one in-memory parse cache. Each record goes through the shared envelope check, bounded
retries (0.2/1/5 s) and platform.dlq (shared/consumer.process_record). The offset is committed
only after the completion is stored. A redelivered record whose request is already finished is
skipped, so the completion time is never written twice.

  python services/pipeline_perf/worker.py --semantic-cache on --search-url http://127.0.0.1:8014
"""
import argparse
import json
import logging
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from core import TOPIC, TRANSIENT, MongoStore, ParseCache, Pipeline, run_and_record  # noqa: E402
from kafka_io import BOOTSTRAP, Publisher, ensure_topics, shared  # noqa: E402

GROUP = "perf-pipeline"


def is_transient(exc):
    """Network trouble with Ollama, the search API or MongoDB is retried (0.2/1/5 s), then DLQ."""
    try:
        from pymongo.errors import AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError
        mongo = (AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError)
    except ImportError:
        mongo = ()
    return isinstance(exc, TRANSIENT + mongo)
LAST_ERROR = {}          # request_id -> last transient error, so a DLQ'd request records the real cause
log = logging.getLogger("pipeline-worker")


def make_handler(pipeline, store):
    def handle(event):
        p = event["payload"]
        if not all(isinstance(p.get(k), str) and p.get(k) for k in ("run_id", "request_id", "text")):
            raise shared.PermanentError("INVALID_PAYLOAD", "run_id, request_id and text are required")
        if store.is_done(p["run_id"], p["request_id"]):
            return "duplicate"
        # transient errors propagate -> shared retry 0.2/1/5 s -> platform.dlq (recorded by record_dlq)
        try:
            out = run_and_record(pipeline, store, p["run_id"], p["request_id"], p["text"])
        except Exception as e:
            if is_transient(e):
                LAST_ERROR[p["request_id"]] = f"{type(e).__name__}: {e}"[:200]
            raise
        LAST_ERROR.pop(p["request_id"], None)
        return "done" if out is not None else "failed"
    return handle


def record_dlq(store, value, reason=None):
    """A record sent to platform.dlq must not leave its request pending: mark it failed if it can be identified."""
    try:
        p = json.loads(value)["payload"]
        run_id, request_id = p["run_id"], p["request_id"]
    except Exception:                                             # noqa: BLE001 - unidentifiable: nothing to mark
        return False
    cause = LAST_ERROR.pop(request_id, None)
    reason = reason or (f"DLQ after retries: {cause}" if cause else "DLQ: invalid record")
    return store.finish(run_id, request_id, "failed", {"error": reason}, time.time())


def consume(index, handler, stop, store):
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP, "client.id": f"perf-worker-{index}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    c.subscribe([TOPIC])
    pub = Publisher(f"perf-worker-{index}-dlq")
    while not stop.is_set():
        msg = c.poll(0.5)
        if msg is None or msg.error():
            continue
        meta = shared.RecordMeta(msg.topic(), msg.partition(), msg.offset(),
                                 msg.key().decode() if msg.key() else None)
        try:
            result = shared.process_record(msg.value(), meta, handler, pub.publish,
                                           lambda: c.commit(message=msg, asynchronous=False),
                                           group=GROUP, is_transient=is_transient)
        except Exception as e:                                     # noqa: BLE001 - never let a consumer die
            log.exception("record %s:%s:%s failed unexpectedly", meta.topic, meta.partition, meta.offset)
            try:
                record_dlq(store, msg.value(), reason=f"WORKER_ERROR: {type(e).__name__}: {e}"[:300])
                c.commit(message=msg, asynchronous=False)
            except Exception:                                      # noqa: BLE001 - store/broker down: retry later
                log.exception("could not record the failure; record will be redelivered after restart")
                time.sleep(5)
            continue
        if result == "dlq":
            record_dlq(store, msg.value())
            log.warning("record %s:%s:%s sent to platform.dlq; request marked failed", meta.topic, meta.partition, meta.offset)
    c.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--semantic-cache", choices=["on", "off"], default="on")
    a.add_argument("--search-url", default="http://127.0.0.1:8014")
    a.add_argument("--consumers", type=int, default=3)
    args = a.parse_args()
    ensure_topics()
    pipeline = Pipeline(ParseCache(args.semantic_cache == "on"), args.search_url)
    store = MongoStore()
    handler, stop = make_handler(pipeline, store), threading.Event()
    threads = [threading.Thread(target=consume, args=(i, handler, stop, store), daemon=True) for i in range(args.consumers)]
    for t in threads:
        t.start()
    log.info("worker up: %d consumers, group %s, semantic cache %s, search %s",
             args.consumers, GROUP, args.semantic_cache, args.search_url)
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        stop.set()
