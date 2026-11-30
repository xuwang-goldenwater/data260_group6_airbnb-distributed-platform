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
