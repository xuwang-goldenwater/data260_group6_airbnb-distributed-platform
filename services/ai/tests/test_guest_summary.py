"""GET /ai/guests/{guest_id}/summary: per-guest score and decision counts for the Booking guest dashboard."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai_core.auth import make_token                                         # noqa: E402
from ai_core.guest_summary import since_iso                                 # noqa: E402
from test_api_flow import CFG, GUEST, OTHER, AGENT, decided_task            # noqa: E402

SERVICE = {"Authorization": "Bearer " + make_token("booking-api", "service", CFG)}
ADMIN = {"Authorization": "Bearer " + make_token("admin-1", "admin", CFG)}
HOST = {"Authorization": "Bearer " + make_token("host-501", "host", CFG)}


def add(store, tid, *, guest="guest-1", status="awaiting_approval", score=0.5, decision=None, created=None):
    """A stored task + result (+ approval) without running a debate."""
    store.tasks[tid] = {"task_id": tid, "trace_id": tid, "plan_id": "plan-" + tid, "guest_id": guest,
                        "request_text": "x", "evaluation_config": "full_debate",
                        "created_at": created or since_iso(0)}
    store.results[tid] = {"trace_id": tid, "status": decision or status,
                          "recommendation": None if status == "failed" else {"property_id": "property-2001",
                                                                             "score": score}}
    if decision:
        store.approvals[tid] = {"trace_id": tid, "decision": decision}


def test_summary_after_a_real_debate_and_approval():
    client, store, _, task_id, result = decided_task()
    before = client.get("/ai/guests/guest-1/summary", headers=GUEST).json()
    assert before["recommendations"] == 1 and before["pending_approval"] == 1
    assert before["average_match_score"] == round(result["recommendation"]["score"], 4)
    assert before["approvals"] == {"approved": 0, "edited": 0, "rejected": 0}
    assert client.post(f"/ai/results/{task_id}/approve", headers=GUEST, json={"decision": "approved"}).status_code == 200
    after = client.get("/ai/guests/guest-1/summary?days=30", headers=SERVICE).json()
    assert after == {**before, "approvals": {"approved": 1, "edited": 0, "rejected": 0}, "pending_approval": 0}


def test_mean_score_decision_counts_window_and_other_guests():
    client, store, _, task_id, result = decided_task()
    store.tasks.clear(); store.results.clear(); store.approvals.clear()
    add(store, "t1", score=0.9, decision="approved")
    add(store, "t2", score=0.7, decision="edited")
    add(store, "t3", score=0.5, decision="rejected")
    add(store, "t4", score=0.6)                                    # awaiting approval
    add(store, "t5", status="failed")                              # no recommendation: not counted
    add(store, "t6", score=0.1, decision="approved", created="2020-01-01T00:00:00.000Z")   # outside window
    add(store, "t7", guest="guest-2", score=0.2, decision="approved")                      # someone else
    s = client.get("/ai/guests/guest-1/summary", headers=ADMIN).json()
    assert s == {"guest_id": "guest-1", "window_days": 30, "recommendations": 4, "average_match_score": 0.675,
                 "approvals": {"approved": 1, "edited": 1, "rejected": 1}, "pending_approval": 1}


def test_empty_summary():
    client, store, *_ = decided_task()
    s = client.get("/ai/guests/guest-new/summary", headers=SERVICE).json()
    assert s == {"guest_id": "guest-new", "window_days": 30, "recommendations": 0, "average_match_score": None,
                 "approvals": {"approved": 0, "edited": 0, "rejected": 0}, "pending_approval": 0}


def test_access_rules():
    client, *_ = decided_task()
    url = "/ai/guests/guest-1/summary"
    assert client.get(url).status_code == 401
    for headers in (OTHER, HOST, AGENT):                           # another guest, a host, an agent
        r = client.get(url, headers=headers)
        assert r.status_code == 403 and r.json()["error"]["code"] == "FORBIDDEN"
    assert client.get(url + "?days=0", headers=GUEST).status_code == 422
    assert client.get(url + "?days=366", headers=GUEST).status_code == 422
