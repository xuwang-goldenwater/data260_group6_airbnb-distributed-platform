"""Kafka helpers for the pipeline benchmark (shared envelope, acks=all, 3 partitions)."""
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from shared import consumer as shared  # noqa: E402

from core import TOPIC  # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

# Register the benchmark topic for THIS process only. It is deliberately not added to the shared
# TOPICS list, so the Platform worker (which subscribes to every shared topic) never consumes
# benchmark traffic and cannot distort the measurement. Validation rules are otherwise unchanged:
# key must equal trace_id, envelope schema, timestamp, and unknown topics are still rejected.
if TOPIC not in shared.TOPICS:
    shared.TOPICS = tuple(shared.TOPICS) + (TOPIC,)


def ensure_topics(partitions=3):
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    existing = admin.list_topics(timeout=10).topics
    new = [NewTopic(t, num_partitions=partitions, replication_factor=1)
           for t in (TOPIC, "platform.dlq") if t not in existing]
    for f in admin.create_topics(new).values() if new else []:
        try:
            f.result()
        except Exception as e:                       # created by another process meanwhile
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise


class Publisher:
    def __init__(self, client_id):
        from confluent_kafka import Producer
        self.p = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": client_id, "acks": "all",
                           "enable.idempotence": True, "linger.ms": 2})

    def publish(self, topic, key, event):
        """Wait for the broker acknowledgement or raise."""
        errors = []
        self.p.produce(topic, key=key, value=json.dumps(event).encode(),
                       on_delivery=lambda err, msg: errors.append(err) if err else None)
        if self.p.flush(10) > 0 or errors:
            raise RuntimeError(f"kafka delivery failed: {errors or 'timeout'}")


def request_event(run_id, request_id, text, config):
    trace = f"tr-perf-{request_id}"[:40]
    ev = shared.build(TOPIC, "perf-load", "perf_request", request_id,
                      {"run_id": run_id, "request_id": request_id, "text": text, "config": config},
                      f"perf:{run_id}:{request_id}", trace)
    ev["producer"] = "pipeline-perf-api"
    return shared.validate(ev, key=trace, check_key=True)      # validate before publishing
