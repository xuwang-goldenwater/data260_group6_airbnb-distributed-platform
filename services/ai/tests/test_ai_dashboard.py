"""AI dashboard (section 8, Role E): live MongoDB records + benchmark files, trace filter."""
from __future__ import annotations

from test_api_flow import CFG, GUEST, decided_task                       # also puts services/ai on sys.path
from ai_core.auth import make_token                                         # noqa: E402

ADMIN = {"Authorization": "Bearer " + make_token("ops", "admin", CFG)}


def test_dashboard_live_benchmark_and_trace():
    client, store, bus, task_id, result = decided_task("R35")       # R35: agents disagree, risk challenge
    assert client.post(f"/ai/results/{task_id}/approve", headers={**GUEST, "Idempotency-Key": "k1"},
                       json={"decision": "approved"}).status_code == 200

    page = client.get("/ai/dashboard")
    assert page.status_code == 200 and "AI Dashboard" in page.text

    data = client.get("/ai/dashboard/data", headers=ADMIN).json()
    live = data["live"]
    assert live["results"] == 1 and live["approvals"]["approved"] == 1
    assert live["debate"]["debates"] == 1 and live["debate"]["challenges"] == 1
    assert sum(live["debate"]["votes"].values()) == 3
    bench = data["benchmark"]
    assert {q["config"] for q in bench["quality"]} >= {"baseline", "single_agent", "full_debate"}
    assert bench["full_debate"]["debates"] == 50 and "p10_vs_other_labeler" in bench["human_ceiling"]
    assert "trace" not in data

    trace = client.get(f"/ai/dashboard/data?trace_id={task_id}", headers=ADMIN).json()["trace"]
    types = [e["event_type"] for e in trace["events"]]
    assert "debate.round.1" in types and "ai.results" in types
    assert {"matching", "risk", "fairness"} <= {e["agent"] for e in trace["events"]}
    assert trace["events"][0]["offset_ms"] == 0 and trace["recommendation"] == store.get_result(task_id)["recommendation"]["property_id"]
    assert client.get("/ai/dashboard/data?trace_id=nope", headers=ADMIN).json()["trace"] is None


def test_dashboard_data_needs_an_admin_token():
    """It lists every user's recommendations and human decisions, so guests get 403 and no token 401."""
    client, _, _, task_id, _ = decided_task("R07")
    assert client.get("/ai/dashboard").status_code == 200                       # the page itself is static
    assert client.get("/ai/dashboard/data").status_code == 401
    r = client.get(f"/ai/dashboard/data?trace_id={task_id}", headers=GUEST)
    assert r.status_code == 403 and r.json()["error"]["code"] == "FORBIDDEN"
