"""Pipeline benchmark worker for B+S+K and B+S+K+Other.

One process, N consumer threads in consumer group perf-pipeline (one per partition, default 3),
sharing one in-memory parse cache. Each record goes through the shared envelope check, bounded
retries (0.2/1/5 s) and platform.dlq (shared/consumer.process_record). The offset is committed
only after the completion is stored. A redelivered record whose request is already finished is
skipped, so the completion time is never written twice.

  python services/pipeline_perf/worker.py --semantic-cache on --search-url http://127.0.0.1:8014
"""
import argparse
import logging
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from core import TOPIC, TRANSIENT, MongoStore, ParseCache, Pipeline, run_and_record  # noqa: E402
from kafka_io import BOOTSTRAP, Publisher, ensure_topics, shared  # noqa: E402

GROUP = "perf-pipeline"
log = logging.getLogger("pipeline-worker")


def make_handler(pipeline, store):
    def handle(event):
        p = event["payload"]
        if store.is_done(p["run_id"], p["request_id"]):
            return "duplicate"
        run_and_record(pipeline, store, p["run_id"], p["request_id"], p["text"])
        return "done"
    return handle


def consume(index, handler, stop):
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
        result = shared.process_record(msg.value(), meta, handler, pub.publish,
                                       lambda: c.commit(message=msg, asynchronous=False),
                                       group=GROUP, is_transient=lambda e: isinstance(e, TRANSIENT))
        if result == "dlq":
            log.warning("record %s:%s:%s sent to platform.dlq", meta.topic, meta.partition, meta.offset)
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
    handler, stop = make_handler(pipeline, MongoStore()), threading.Event()
    threads = [threading.Thread(target=consume, args=(i, handler, stop), daemon=True) for i in range(args.consumers)]
    for t in threads:
        t.start()
    log.info("worker up: %d consumers, group %s, semantic cache %s, search %s",
             args.consumers, GROUP, args.semantic_cache, args.search_url)
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        stop.set()
