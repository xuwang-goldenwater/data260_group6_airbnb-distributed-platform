"""Integration: guest and host dashboards."""
from __future__ import annotations

from conftest import run_worker_on_requested
from test_api_flow import GUEST, HOST, OTHER, _act, body, create, held_booking


def test_dashboards(client, auth, worker, producer):
    res = held_booking(client, auth, worker, producer)
    _act(client, auth, "approve", HOST, res)
    other = held_booking(client, auth, worker, producer, ci=20, co=22, sub=OTHER)
    _act(client, auth, "decline", HOST, other)
    g = client.post("/dashboards/guest", json={"days": 30}, headers=auth(GUEST, key=None)).json()
    assert g["bookings_in_window"] == 1 and g["status_summary"]["confirmed"] == 1 and g["total_spent"] == 400.0
    assert g["upcoming"][0]["reservation_id"] == res["reservation_id"] and g["saved_properties_count"] == 3
    h = client.post("/dashboards/host", json={"days": 30}, headers=auth(HOST, key=None)).json()
    assert h["funnel"] == {"views": None, "saves": None, "requests": 2, "confirmed": 1}
    assert h["declined"] == 1 and h["revenue"] == 400.0 and h["median_response_minutes"] == 0
    assert h["cancellations"] == {"by_guest": 0, "by_host": 0} and h["average_rating"] is not None
    r = client.post("/dashboards/host", json={"property_id": "property-2007"}, headers=auth(HOST, key=None))
    assert r.status_code == 403
    r = client.post("/dashboards/guest", json={"days": 0}, headers=auth(GUEST, key=None))
    assert r.status_code == 400


def _host_dash(client, auth, **body):
    return client.post("/dashboards/host", json={"days": 30, **body}, headers=auth(HOST, key=None)).json()


def test_host_average_nightly_price_is_night_weighted_and_filtered(client, auth, worker, producer):
    a = held_booking(client, auth, worker, producer)                          # property-2001: 2 nights at 180
    _act(client, auth, "approve", HOST, a)
    r = create(client, auth, GUEST, body(30, 33, property_id="property-2061"))  # 3 nights at 255
    assert r.status_code == 202, r.text
    run_worker_on_requested(worker, producer)
    b = client.post("/bookings/get", json={"reservation_id": r.json()["reservation_id"]},
                    headers=auth(GUEST, key=None)).json()
    _act(client, auth, "approve", HOST, b)
    pending = held_booking(client, auth, worker, producer, ci=40, co=45)      # not confirmed: excluded
    assert pending["status"] == "pending_host"

    h = _host_dash(client, auth)
    assert h["average_nightly_price"] == 225.0              # (2*180 + 3*255) / 5 nights; unweighted would be 217.5
    assert h["average_listed_price"] == 200.0               # active listings 180, 255, 245, 120
    h = _host_dash(client, auth, property_id="property-2061")
    assert h["average_nightly_price"] == 255.0 and h["average_listed_price"] == 255.0


def test_host_average_nightly_price_null_without_stays(client, auth):
    h = _host_dash(client, auth)
    assert h["average_nightly_price"] is None and h["average_listed_price"] == 200.0


class FakeAI:
    def __init__(self, summary):
        self.summary, self.calls = summary, []

    def guest_summary(self, guest_id, days):
        self.calls.append((guest_id, days))
        return self.summary


def _guest_dash(client, auth, ai, days=30):
    client.app.state.booking["svc"].ai = ai
    return client.post("/dashboards/guest", json={"days": days}, headers=auth(GUEST, key=None))


def test_guest_dashboard_ai_summary_available(client, auth):
    ai = FakeAI({"average_match_score": 0.8125,
                 "recommendation_approvals": {"approved": 2, "edited": 1, "rejected": 0}})
    r = _guest_dash(client, auth, ai, days=14)
    assert r.status_code == 200
    g = r.json()
    assert g["average_match_score"] == 0.8125
    assert g["recommendation_approvals"] == {"approved": 2, "edited": 1, "rejected": 0}
    assert g["sources"]["ai_summary"] == "ai-service" and ai.calls == [(GUEST, 14)]


def test_guest_dashboard_ai_summary_unavailable_still_loads(client, auth, worker, producer):
    held_booking(client, auth, worker, producer)
    r = _guest_dash(client, auth, FakeAI(None))
    assert r.status_code == 200
    g = r.json()
    assert g["average_match_score"] is None and g["recommendation_approvals"] is None
    assert g["sources"]["ai_summary"] == "unavailable"
    assert g["bookings_in_window"] == 1 and g["saved_properties_count"] == 3     # the rest still loads


def test_guest_dashboard_ai_summary_empty(client, auth):
    g = _guest_dash(client, auth, FakeAI({"average_match_score": None, "recommendation_approvals":
                                          {"approved": 0, "edited": 0, "rejected": 0}})).json()
    assert g["average_match_score"] is None
    assert g["recommendation_approvals"] == {"approved": 0, "edited": 0, "rejected": 0}
    assert g["sources"]["ai_summary"] == "ai-service"


def test_ai_client_maps_the_ai_summary_and_handles_failures(settings):
    import dataclasses

    import httpx

    from booking_core.clients import AIClient
    assert AIClient(dataclasses.replace(settings, ai_service_url="")).guest_summary(GUEST, 30) is None
    seen = {}

    def handler(request):
        seen["auth"], seen["url"] = request.headers["authorization"], str(request.url)
        if GUEST in request.url.path:
            return httpx.Response(200, json={"guest_id": GUEST, "window_days": 30, "recommendations": 3,
                                             "average_match_score": 0.7, "pending_approval": 1,
                                             "approvals": {"approved": 1, "edited": 1, "rejected": 0}})
        return httpx.Response(503, json={"error": {"code": "DEPENDENCY_UNAVAILABLE"}})

    c = AIClient(dataclasses.replace(settings, ai_service_url="http://ai.test"))
    c._http = httpx.Client(base_url="http://ai.test", transport=httpx.MockTransport(handler))
    assert c.guest_summary(GUEST, 30) == {"average_match_score": 0.7,
                                          "recommendation_approvals": {"approved": 1, "edited": 1, "rejected": 0}}
    assert seen["url"] == f"http://ai.test/ai/guests/{GUEST}/summary?days=30" and seen["auth"].startswith("Bearer ")
    assert c.guest_summary("guest-down", 30) is None                     # AI returns 503
    c._http = httpx.Client(base_url="http://127.0.0.1:9", timeout=0.2)    # nothing listening
    assert c.guest_summary(GUEST, 30) is None
