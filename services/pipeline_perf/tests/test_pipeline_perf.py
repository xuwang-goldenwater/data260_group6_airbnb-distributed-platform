"""Pipeline benchmark tests. No Ollama, Kafka, MongoDB or search API needed.
Run from the repo root:  python3 -m pytest -q services/pipeline_perf/tests"""
import json
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import core  # noqa: E402
import report  # noqa: E402

GOOD = {"city": "San Jose", "check_in": "2026-11-29", "check_out": "2026-12-01", "guests": 2,
        "max_nightly_price": 250, "required_amenities": ["parking", "kitchen"], "min_rating": 4.5,
        "preferred_property_type": "none"}


class Model:
    def __init__(self, outputs=None):
        self.calls, self.outputs = 0, list(outputs or [])

    def __call__(self, messages):
        self.calls += 1
        return self.outputs.pop(0) if self.outputs else json.dumps(GOOD)


class StubSemantic:
    """Hit when the text starts with 'para:' and the original was added before."""
    def __init__(self):
        self.added = {}

    def lookup(self, text):
        orig = text.removeprefix("para:")
        if text.startswith("para:") and orig in self.added:
            return self.added[orig], {"vector": None}
        return None, {"vector": [1.0]}

    def add(self, text, q, vector):
        self.added[text] = q


def search(q):
    return {"total": 3, "top": ["property-1", "property-2", "property-3"], "search_cache": "BYPASS"}


def test_b_calls_the_model_every_time():
    m = Model()
    p = core.Pipeline(core.ParseCache(False), search=search, model_call=m)
    outs = [p.process("two nights in San Jose") for _ in range(3)]
    assert m.calls == 3 and {o["parse_cache"] for o in outs} == {"off"}
    assert core.search_body(outs[0]["request"])["maximum_nightly_price"] == 250.0


def test_s_exact_then_semantic_hits():
    m = Model()
    p = core.Pipeline(core.ParseCache(True, semantic=StubSemantic()), search=search, model_call=m)
    assert p.process("trip A")["parse_cache"] == "miss"
    assert p.process("trip A")["parse_cache"] == "exact"
    assert p.process("para:trip A")["parse_cache"] == "semantic"
    assert m.calls == 1


def test_invalid_output_retried_once_then_recorded_as_failed():
    bad = json.dumps(dict(GOOD, city="Paris"))
    m = Model([bad])                                      # first invalid, second valid
    assert core.parse_with_model("x", m)[1] == 2
    store = core.MemoryStore()
    store.accept("r", "1", "x", "B", 0.0)
    p = core.Pipeline(core.ParseCache(False), search=search, model_call=Model([bad, bad]))
    assert core.run_and_record(p, store, "r", "1", "x", clock=lambda: 1.0) is None
    assert store.docs("r")[0]["status"] == "failed"


def test_completion_is_written_once():
    store = core.MemoryStore()
    assert store.accept("r", "1", "x", "B", 0.0) and not store.accept("r", "1", "x", "B", 0.5)
    assert store.finish("r", "1", "completed", {}, 2.0)
    assert not store.finish("r", "1", "completed", {}, 9.0)          # redelivery: first time kept
    assert store.docs("r")[0]["completed_at"] == 2.0


def test_report_math():
    docs = [{"config": "B+S", "status": "completed", "request_id": str(i), "accepted_at": 0.0, "completed_at": 2.0 + i,
             "parse_cache": "miss" if i < 2 else "exact", "model_calls": 1 if i < 2 else 0,
             "search_cache": "BYPASS"} for i in range(4)]
    docs.append({"config": "B+S", "status": "failed", "request_id": "9", "accepted_at": 1.0, "completed_at": 1.5})
    s = report.summarize("r", docs)
    assert s["completed"] == 4 and s["failed"] == 1 and s["window_s"] == 5.0
    assert s["completed_per_s"] == 0.8 and s["model_calls"] == 2 and s["parse_cache_hit_rate"] == 0.5
    assert s["error_rate"] == 0.2 and s["e2e_p50_ms"] == 3500.0
    assert s["status"] == "INCOMPLETE"                       # one stored failure


def test_api_sync_and_kafka_modes():
    pytest.importorskip("fastapi")
    pytest.importorskip("jsonschema")
    from fastapi.testclient import TestClient
    import api
    store = core.MemoryStore()
    pipe = core.Pipeline(core.ParseCache(True, semantic=StubSemantic()), search=search, model_call=Model())
    c = TestClient(api.create_app("B+S", "sync", store, pipe))
    r = c.post("/perf/search", json={"text": "two nights in San Jose", "request_id": "a1"}, headers={"X-Run-Id": "t"})
    assert r.status_code == 200 and r.json()["top_property_ids"][0] == "property-1"
    assert c.post("/perf/search", json={"text": "again please", "request_id": "a1"},
                  headers={"X-Run-Id": "t"}).status_code == 409
    assert c.get("/perf/progress", params={"run_id": "t"}).json()["completed"] == 1

    sent = []

    class Pub:
        def publish(self, topic, key, event):
            sent.append((topic, key, event))
    k = TestClient(api.create_app("B+S+K", "kafka", core.MemoryStore(), publisher=Pub()))
    r = k.post("/perf/search", json={"text": "two nights in San Jose", "request_id": "b1"}, headers={"X-Run-Id": "t"})
    assert r.status_code == 202
    topic, key, ev = sent[0]
    assert topic == "perf.search.requested" and key == ev["trace_id"] and ev["payload"]["request_id"] == "b1"


def test_worker_skips_a_redelivered_request():
    pytest.importorskip("jsonschema")
    import worker
    store = core.MemoryStore()
    m = Model()
    handle = worker.make_handler(core.Pipeline(core.ParseCache(False), search=search, model_call=m), store)
    store.accept("r", "1", "trip", "B+S+K", 0.0)
    ev = {"payload": {"run_id": "r", "request_id": "1", "text": "trip"}}
    assert handle(ev) == "done" and handle(ev) == "duplicate" and m.calls == 1


def test_workload_is_fixed():
    lines = (HERE / "workload.tsv").read_text().splitlines()
    ids = [line.split("\t")[0] for line in lines]
    assert len(lines) == 100 and sum(i.endswith("-para") for i in ids) == 50
    import make_workload
    assert [cid for cid, _ in make_workload.build()] == ids


# ---------------------------------------------------------------- review fixes (#53)
def _sync_client(store, model=None, search_fn=search):
    from fastapi.testclient import TestClient
    import api
    pipe = core.Pipeline(core.ParseCache(False), search=search_fn, model_call=model or Model())
    return TestClient(api.create_app("B", "sync", store, pipe))


def test_non_object_model_output_is_a_recorded_failure_not_a_500():
    pytest.importorskip("fastapi")
    store = core.MemoryStore()
    r = _sync_client(store, Model(["[]", "[]"])).post(
        "/perf/search", json={"text": "two nights", "request_id": "x1"}, headers={"X-Run-Id": "t"})
    assert r.status_code == 422 and r.json()["error"]["code"] == "INVALID_AGENT_OUTPUT"
    d = store.docs("t")[0]
    assert d["status"] == "failed" and d["error"].startswith("INVALID_AGENT_OUTPUT")


def test_unexpected_error_is_recorded_before_the_500():
    pytest.importorskip("fastapi")
    store = core.MemoryStore()

    def broken(q):
        raise ValueError("bad search response")
    r = _sync_client(store, search_fn=broken).post(
        "/perf/search", json={"text": "two nights", "request_id": "x2"}, headers={"X-Run-Id": "t"})
    assert r.status_code == 500
    assert store.docs("t")[0]["status"] == "failed" and store.docs("t")[0]["error"].startswith("INTERNAL")


def test_worker_records_permanent_errors_and_dlq():
    pytest.importorskip("jsonschema")
    import worker
    store = core.MemoryStore()

    def broken(q):
        raise ValueError("boom")
    handle = worker.make_handler(core.Pipeline(core.ParseCache(False), search=broken, model_call=Model()), store)
    store.accept("r", "1", "trip", "B+S+K", 0.0)
    assert handle({"payload": {"run_id": "r", "request_id": "1", "text": "trip"}}) == "failed"
    assert store.docs("r")[0]["status"] == "failed"
    with pytest.raises(worker.shared.PermanentError):
        handle({"payload": {"run_id": "r"}})
    store.accept("r", "2", "trip", "B+S+K", 0.0)                 # retries exhausted -> DLQ -> failed
    assert worker.record_dlq(store, json.dumps({"payload": {"run_id": "r", "request_id": "2"}}).encode())
    assert {d["request_id"]: d["status"] for d in store.docs("r")}["2"] == "failed"
    assert not worker.record_dlq(store, b"not json")


def _doc(i, config="B+S+K+Other", search_cache="HIT", status="completed"):
    return {"config": config, "status": status, "request_id": str(i), "accepted_at": 0.0, "completed_at": 1.0 + i,
            "parse_cache": "miss", "model_calls": 1, "search_cache": search_cache}


def test_report_marks_incomplete_and_invalid_runs_and_refuses_to_chart(tmp_path):
    complete = report.summarize("ok", [_doc(0, search_cache="MISS"), _doc(1)])
    assert complete["status"] == "COMPLETE"
    pending = report.summarize("p", [_doc(0, search_cache="MISS"), _doc(1), dict(_doc(2), status="accepted")])
    assert pending["status"] == "INCOMPLETE" and "pending" in pending["problems"][0]
    rows = [{"request_id": "0", "status": "202", "elapsed_ms": "5"}, {"request_id": "9", "status": "0", "elapsed_ms": "5"}]
    missing = report.summarize("m", [_doc(0, search_cache="MISS"), _doc(1)], rows)
    assert missing["missing"] == 1 and missing["client_http_errors"] == 1 and missing["status"] == "INCOMPLETE"
    warm = report.summarize("w", [_doc(0), _doc(1)])               # Other with HITs only: not cold
    assert warm["status"] == "INVALID" and any("MISS" in p for p in warm["problems"])
    wrong = report.summarize("x", [_doc(0, config="B", search_cache="HIT")])
    assert wrong["status"] == "INVALID"
    assert report.chart([complete, pending], tmp_path / "c.png") is False and not (tmp_path / "c.png").exists()


# ---------------------------------------------------------------- DLQ publish failure (#53 review)
class _Meta:
    topic, partition, offset, key = "perf.search.requested", 0, 41, None


def _event(request_id="1"):
    import kafka_io
    return json.dumps(kafka_io.request_event("r", request_id, "two nights in San Jose", "B+S+K")).encode()


def _meta(value):
    import worker
    ev = json.loads(value)
    return worker.shared.RecordMeta("perf.search.requested", 0, 41, ev["trace_id"])


def test_dlq_publish_failure_leaves_offset_uncommitted_and_rewinds():
    pytest.importorskip("jsonschema")
    import worker
    store = core.MemoryStore()
    store.accept("r", "1", "trip", "B+S+K", 0.0)

    def down(q):
        raise core.urllib.error.URLError("search API down")      # transient: retried, then DLQ
    handler = worker.make_handler(core.Pipeline(core.ParseCache(False), search=down, model_call=Model()), store)
    calls = {"commit": 0, "rewind": 0, "published": []}

    def publish(topic, key, event):
        calls["published"].append(topic)
        raise RuntimeError("kafka delivery failed")             # the DLQ publish itself fails
    value = _event("1")
    result = worker.deliver(value, _meta(value), handler, publish,
                            commit=lambda: calls.__setitem__("commit", calls["commit"] + 1),
                            rewind=lambda: calls.__setitem__("rewind", calls["rewind"] + 1),
                            store=store, sleep=lambda s: None, pause_s=0)
    assert result == "retry" and calls["published"] == ["platform.dlq"]
    assert calls["commit"] == 0 and calls["rewind"] == 1         # offset NOT committed, record re-read
    assert store.docs("r")[0]["status"] == "accepted"            # not marked failed: it was not dead-lettered


def test_dlq_publish_success_commits_and_marks_failed():
    pytest.importorskip("jsonschema")
    import worker
    store = core.MemoryStore()
    store.accept("r", "2", "trip", "B+S+K", 0.0)

    def down(q):
        raise core.urllib.error.URLError("search API down")
    handler = worker.make_handler(core.Pipeline(core.ParseCache(False), search=down, model_call=Model()), store)
    calls = {"commit": 0, "rewind": 0}
    value = _event("2")
    result = worker.deliver(value, _meta(value), handler, lambda t, k, e: None,
                            commit=lambda: calls.__setitem__("commit", calls["commit"] + 1),
                            rewind=lambda: calls.__setitem__("rewind", calls["rewind"] + 1),
                            store=store, sleep=lambda s: None)
    assert result == "dlq" and calls == {"commit": 1, "rewind": 0}
    d = store.docs("r")[0]
    assert d["status"] == "failed" and "search API down" in d["error"]


def test_unexpected_handler_error_goes_to_dlq_not_an_endless_retry():
    pytest.importorskip("jsonschema")
    import worker
    store = core.MemoryStore()
    store.accept("r", "3", "trip", "B+S+K", 0.0)

    def boom(event):
        raise ValueError("bug")
    handler = worker.make_handler(core.Pipeline(core.ParseCache(False), search=search, model_call=Model()), store)

    def wrapped(event):                                          # a bug outside run_and_record
        try:
            boom(event)
        except ValueError as e:
            raise worker.shared.PermanentError("WORKER_ERROR", str(e)) from e
    calls = {"commit": 0, "published": []}
    value = _event("3")
    result = worker.deliver(value, _meta(value), wrapped, lambda t, k, e: calls["published"].append(t),
                            commit=lambda: calls.__setitem__("commit", calls["commit"] + 1),
                            rewind=lambda: None, store=store, sleep=lambda s: None)
    assert result == "dlq" and calls["published"] == ["platform.dlq"] and calls["commit"] == 1
    assert store.docs("r")[0]["status"] == "failed"


def test_commit_retries_during_rebalance():
    import worker

    class C:
        n = 0

        def commit(self, message, asynchronous):
            C.n += 1
            if C.n < 3:
                raise RuntimeError("_WAIT_COORD")

    class M:
        def partition(self):
            return 0

        def offset(self):
            return 7
    assert worker.commit_with_retry(C(), M(), sleep=lambda s: None) and C.n == 3
