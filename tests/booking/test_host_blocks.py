"""Host availability blocks (assignment 5.2 "manage availability", spec 13.3 availability conflicts).

Conflict rule under test: availability_blocks has one row per (property, night). Whoever commits a night first owns
it — a reservation or a host block — and a request that overlaps any held night is rejected whole (no partial hold).
"""
from __future__ import annotations

from conftest import future, run_worker_on_requested

P = "property-2001"          # host-501
HOST, OTHER_HOST, GUEST = "host-501", "host-502", "guest-1001"


def block(client, auth, start=40, end=43, sub=HOST, key="auto", **kw):
    return client.post("/availability/block", headers=auth(sub, key=key),
                       json={"property_id": P, "start_date": future(start).isoformat(),
                             "end_date": future(end).isoformat(), **kw})


def book(client, auth, ci, co):
    return client.post("/bookings/create", headers=auth(GUEST),
                       json={"property_id": P, "check_in": future(ci).isoformat(),
                             "check_out": future(co).isoformat(), "guest_count": 2})


def rows(db, sql, *args):
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def test_block_holds_nights_and_publishes_event(client, auth, producer, clean_db):
    r = block(client, auth, reason="painting")
    assert r.status_code == 201, r.text
    b = r.json()
    assert b["block_id"].startswith("blk-") and b["status"] == "active" and b["nights"] == 3 and b["version"] == 1
    held = rows(clean_db, "SELECT source, block_id, reservation_id FROM availability_blocks WHERE property_id=%s", P)
    assert len(held) == 3 and all(h["source"] == "host_block" and h["block_id"] == b["block_id"]
                                  and h["reservation_id"] is None for h in held)
    cal = client.post("/bookings/calendar", json={"property_id": P, "from_date": future(39).isoformat(),
                                                  "to_date": future(45).isoformat()}).json()
    assert cal["unavailable_nights"] == [future(d).isoformat() for d in (40, 41, 42)]
    (topic, key, ev), = producer.sent
    assert topic == "property.availability.updated" and key == P
    assert ev["payload"] == {"property_id": P, "change": "held", "nights": [future(d).isoformat() for d in (40, 41, 42)],
                             "reservation_id": b["block_id"], "source": "host_block", "block_id": b["block_id"]}
    assert ev["idempotency_key"] == f"availability:{b['block_id']}:held"
    assert rows(clean_db, "SELECT publish_pending FROM host_blocks WHERE block_id=%s", b["block_id"])[0]["publish_pending"] == 0


def test_guest_cannot_book_blocked_nights(client, auth):
    assert block(client, auth).status_code == 201
    r = book(client, auth, 41, 44)
    assert r.status_code == 409 and r.json()["error"]["code"] == "DATES_UNAVAILABLE"


def test_block_overlapping_a_held_reservation_is_rejected_whole(client, auth, worker, producer, clean_db):
    rid = book(client, auth, 41, 43).json()["reservation_id"]
    run_worker_on_requested(worker, producer)                 # reservation now holds nights 41, 42
    r = block(client, auth, 40, 44)
    assert r.status_code == 409 and r.json()["error"]["code"] == "DATES_UNAVAILABLE"
    assert r.json()["error"]["details"]["held"] == [
        {"night": future(d).isoformat(), "source": "reservation", "holder_id": rid} for d in (41, 42)]
    # all-or-nothing: neither the block row nor its free nights (40, 43) were stored
    assert rows(clean_db, "SELECT COUNT(*) n FROM host_blocks")[0]["n"] == 0
    assert rows(clean_db, "SELECT COUNT(*) n FROM availability_blocks WHERE source='host_block'")[0]["n"] == 0


def test_overlapping_host_blocks_first_commit_wins(client, auth):
    first = block(client, auth, 40, 43)
    second = block(client, auth, 42, 45)
    assert first.status_code == 201 and second.status_code == 409
    assert second.json()["error"]["details"]["held"] == [
        {"night": future(42).isoformat(), "source": "host_block", "holder_id": first.json()["block_id"]}]


def test_block_committed_before_the_worker_rejects_the_racing_booking(client, auth, worker, producer):
    """13.3 race: the guest's request passed the API pre-check, then the host blocked the same nights before the
    worker ran. The worker's insert hits the primary key, so the booking is rejected, never double-held."""
    rid = book(client, auth, 41, 43).json()["reservation_id"]           # 202, nights still free
    assert block(client, auth, 40, 43).status_code == 201               # host commits first
    run_worker_on_requested(worker, producer)
    res = client.post("/bookings/get", json={"reservation_id": rid}, headers=auth(GUEST, key=None)).json()
    assert res["status"] == "rejected" and res["status_reason"] == "DATES_UNAVAILABLE"


def test_unblock_frees_nights_and_is_version_guarded(client, auth, producer, clean_db):
    b = block(client, auth).json()
    stale = client.post("/availability/unblock", headers=auth(HOST), json={"block_id": b["block_id"], "expected_version": 7})
    assert stale.status_code == 409 and stale.json()["error"]["code"] == "BLOCK_VERSION_CONFLICT"
    key = "unblock-1"
    r = client.post("/availability/unblock", headers=auth(HOST, key=key), json={"block_id": b["block_id"], "expected_version": 1})
    assert r.status_code == 200 and r.json()["status"] == "released" and r.json()["version"] == 2
    assert rows(clean_db, "SELECT COUNT(*) n FROM availability_blocks WHERE block_id=%s", b["block_id"])[0]["n"] == 0
    assert [e["payload"]["change"] for t, _, e in producer.sent if t == "property.availability.updated"] == ["held", "released"]
    replay = client.post("/availability/unblock", headers=auth(HOST, key=key), json={"block_id": b["block_id"], "expected_version": 1})
    assert replay.status_code == 200 and replay.headers.get("Idempotent-Replayed") == "true" and len(producer.sent) == 2
    again = client.post("/availability/unblock", headers=auth(HOST), json={"block_id": b["block_id"], "expected_version": 2})
    assert again.status_code == 409 and again.json()["error"]["code"] == "INVALID_STATUS_TRANSITION"
    assert book(client, auth, 40, 43).status_code == 202                 # nights are bookable again


def test_block_idempotency_replay(client, auth, producer):
    a = block(client, auth, key="blk-key-1")
    b = block(client, auth, key="blk-key-1")
    assert a.status_code == b.status_code == 201 and a.json()["block_id"] == b.json()["block_id"]
    assert b.headers.get("Idempotent-Replayed") == "true" and len(producer.sent) == 1
    c = block(client, auth, 50, 52, key="blk-key-1")
    assert c.status_code == 422 and c.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


def test_list_blocks(client, auth):
    a = block(client, auth, 40, 42).json()
    b = block(client, auth, 50, 51).json()
    client.post("/availability/unblock", headers=auth(HOST), json={"block_id": b["block_id"], "expected_version": 1})
    r = client.post("/availability/list", headers=auth(HOST, key=None), json={"property_id": P})
    assert [i["block_id"] for i in r.json()["items"]] == [a["block_id"]]
    r = client.post("/availability/list", headers=auth(HOST, key=None), json={"property_id": P, "include_released": True})
    assert [i["status"] for i in r.json()["items"]] == ["active", "released"]


def test_block_authorization_and_validation(client, auth):
    cases = [
        (dict(sub=GUEST), 403, "HOST_PROFILE_REQUIRED"),
        (dict(sub=OTHER_HOST), 403, "NOT_PROPERTY_HOST"),
        (dict(start=-1, end=2), 400, "VALIDATION_ERROR"),
        (dict(start=40, end=40), 400, "VALIDATION_ERROR"),
        (dict(start=40, end=71), 400, "VALIDATION_ERROR"),
        (dict(key=None), 400, "VALIDATION_ERROR"),
    ]
    for kw, status, code in cases:
        r = block(client, auth, **kw)
        assert r.status_code == status and r.json()["error"]["code"] == code, (kw, r.text)
    r = client.post("/availability/block", headers=auth(HOST),
                    json={"property_id": "property-9999", "start_date": future(40).isoformat(),
                          "end_date": future(41).isoformat()})
    assert r.status_code == 404 and r.json()["error"]["code"] == "PROPERTY_NOT_FOUND"
    r = client.post("/availability/unblock", headers=auth(HOST), json={"block_id": "blk-nope", "expected_version": 1})
    assert r.status_code == 404 and r.json()["error"]["code"] == "BLOCK_NOT_FOUND"
    b = block(client, auth).json()
    r = client.post("/availability/unblock", headers=auth(OTHER_HOST), json={"block_id": b["block_id"], "expected_version": 1})
    assert r.status_code == 403 and r.json()["error"]["code"] == "NOT_PROPERTY_HOST"


def test_outbox_republishes_block_event_after_kafka_outage(client, auth, producer, clean_db, settings):
    from booking_core import outbox
    producer.fail = True                                         # Kafka down at commit time
    b = block(client, auth)
    assert b.status_code == 201 and producer.sent == []
    assert rows(clean_db, "SELECT publish_pending FROM host_blocks")[0]["publish_pending"] == 1
    producer.fail = False                                        # Kafka back: the background publisher catches up
    assert outbox.republish_pending_blocks(clean_db, producer, min_age_s=0, producer_name="booking-api") == 1
    (_, _, ev), = producer.sent
    assert ev["idempotency_key"] == f"availability:{b.json()['block_id']}:held" and ev["attempt"] == 2
    assert rows(clean_db, "SELECT publish_pending FROM host_blocks")[0]["publish_pending"] == 0


def test_concurrent_same_key_block_retries_replay_instead_of_conflicting(client, clean_db, producer):
    """Two copies of one request (same Idempotency-Key) both miss the first idempotency lookup, then race on the
    nights. Real MySQL: the loser waits on the winner's row locks, gets the primary-key conflict, and must replay the
    winner's 201 rather than return 409."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from booking_core.auth import Actor

    svc = client.app.state.booking["svc"]
    gate, first_lookup = threading.Barrier(2, timeout=10), threading.local()
    original = svc._idem_lookup

    def lookup(*a, **kw):
        hit = original(*a, **kw)
        if not getattr(first_lookup, "done", False):    # hold both requests until both have missed
            first_lookup.done = True
            assert hit is None
            gate.wait()
        return hit

    svc._idem_lookup = lookup
    body = {"property_id": P, "start_date": future(40).isoformat(), "end_date": future(43).isoformat()}
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda i: svc.block_dates(Actor(HOST, "host"), body, "same-key-race", f"tr-race-{i}"),
                                range(2)))
    assert sorted(r.status for r in results) == [201, 201]
    assert sorted(r.replayed for r in results) == [False, True]
    assert results[0].body["block_id"] == results[1].body["block_id"]
    assert rows(clean_db, "SELECT COUNT(*) n FROM host_blocks")[0]["n"] == 1
    assert rows(clean_db, "SELECT COUNT(*) n FROM availability_blocks WHERE source='host_block'")[0]["n"] == 3
    assert len(producer.sent) == 1                                     # one held event, not two


def test_outbox_retry_of_release_keeps_the_release_trace(client, auth, producer, clean_db):
    from booking_core import outbox
    b = block(client, auth)
    block_trace = b.headers["X-Trace-Id"]
    producer.fail = True                                               # Kafka down when the release commits
    r = client.post("/availability/unblock", headers={**auth(HOST), "X-Trace-Id": "tr-release-0001"},
                    json={"block_id": b.json()["block_id"], "expected_version": 1})
    assert r.status_code == 200 and r.headers["X-Trace-Id"] == "tr-release-0001" != block_trace
    producer.fail = False
    assert outbox.republish_pending_blocks(clean_db, producer, min_age_s=0, producer_name="booking-api") == 1
    (_, _, ev), = [s for s in producer.sent if s[2]["payload"]["change"] == "released"]
    assert ev["trace_id"] == "tr-release-0001" and ev["attempt"] == 2
