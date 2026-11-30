"""Spec 13.4 — real-time collaborative booking state: how fast does a second viewer learn that dates were taken?

A viewer (guest-1001) has the property's calendar open: WebSocket /bookings/stream + subscribe_calendar. Other guests
book single nights on that property one after another. For each booking we record, on the viewer's socket, when the
`property.availability.updated` (held) push for that night arrives, then the viewer immediately tries to book the
same night — the "stale" booking the UI would have allowed before the push. It must be refused.

Measured per trial (one clock: everything runs on this machine):
  request_to_push_ms  booker's POST /bookings/create sent → viewer receives the push   (what a user experiences)
  event_to_push_ms    event timestamp (worker commit) → viewer receives the push       (Kafka → WS gateway hop)
  stale_booking       the viewer's own request for the taken night → expect 409 DATES_UNAVAILABLE

Evidence → reports/perf/booking/calendar_push/ (trials.csv, summary.json, summary.md, logs)
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import statistics
import time
import uuid
from datetime import date, datetime, timedelta

import httpx
import websockets

import harness as h

OUT = h.REPO_ROOT / "reports/perf/booking/calendar_push"
VIEWER = "guest-1001"


def pct(values: list[float], p: float) -> float:
    s = sorted(values)
    return round(s[min(len(s) - 1, max(0, int(round(p / 100 * len(s))) - 1))], 1)


async def run(n: int, pid: str) -> dict:
    first, _ = h.free_window(pid, n + 1, start=date(2027, 11, 1))
    nights = [first + timedelta(days=i) for i in range(n + 1)]      # trial 0 is a warm-up
    pushes: dict[str, tuple[float, float, str]] = {}  # night -> (perf_counter, wall-clock s, event timestamp)
    arrived: dict[str, asyncio.Event] = {}
    rows = []
    async with websockets.connect(f"ws://127.0.0.1:{h.API_PORT}/bookings/stream?token={h.token(VIEWER)}") as ws, \
            httpx.AsyncClient(timeout=30) as http:
        await ws.recv()
        await ws.send(json.dumps({"action": "subscribe_calendar", "property_id": pid}))

        async def listen():
            async for raw in ws:
                ev = json.loads(raw)
                if ev.get("event_type") == "property.availability.updated" and ev["payload"]["change"] == "held":
                    t, wall = time.perf_counter(), time.time()
                    for night in ev["payload"]["nights"]:
                        pushes.setdefault(night, (t, wall, ev["timestamp"]))
                        arrived.setdefault(night, asyncio.Event()).set()
        listener = asyncio.create_task(listen())
        await asyncio.sleep(1.0)
        for i, night in enumerate(nights):
            key = night.isoformat()
            booker = f"guest-{1002 + i}"
            t0 = time.perf_counter()
            r = await http.post(f"{h.api()}/bookings/create", headers={
                "Authorization": f"Bearer {h.token(booker)}", "Idempotency-Key": str(uuid.uuid4())},
                json={"property_id": pid, "check_in": key, "check_out": (night + timedelta(days=1)).isoformat(),
                      "guest_count": 1})
            row = {"trial": i, "warmup": i == 0, "night": key, "booker": booker, "booker_http": r.status_code,
                   "reservation_id": r.json().get("reservation_id"), "trace_id": r.json().get("trace_id"),
                   "request_to_push_ms": None, "event_to_push_ms": None, "stale_booking_http": None,
                   "stale_booking_code": None}
            try:
                await asyncio.wait_for(arrived.setdefault(key, asyncio.Event()).wait(), 30)
                t_push, wall, ev_ts = pushes[key]
                ev_wall = datetime.fromisoformat(ev_ts.replace("Z", "+00:00")).timestamp()
                row["request_to_push_ms"] = round((t_push - t0) * 1000, 1)
                row["event_to_push_ms"] = round((wall - ev_wall) * 1000, 1)
                stale = await http.post(f"{h.api()}/bookings/create", headers={
                    "Authorization": f"Bearer {h.token(VIEWER)}", "Idempotency-Key": str(uuid.uuid4())},
                    json={"property_id": pid, "check_in": key,
                          "check_out": (night + timedelta(days=1)).isoformat(), "guest_count": 1})
                row["stale_booking_http"] = stale.status_code
                row["stale_booking_code"] = stale.json().get("error", {}).get("code")
            except asyncio.TimeoutError:
                pass
            rows.append(row)
            await asyncio.sleep(0.2)
        listener.cancel()
    return {"rows": rows, "nights": [first.isoformat(), nights[-1].isoformat()]}


def main() -> int:
    ap = argparse.ArgumentParser(description="spec 13.4 calendar push latency")
    ap.add_argument("--n", type=int, default=30, help="measured trials (plus one warm-up)")
    ap.add_argument("--property", default="property-2001")
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    for f in OUT.iterdir():
        if f.name != "run_output.txt":
            f.unlink()
    h.wait_no_active_members()
    procs = [h.start_api(OUT, env={"BOOKING_RATE_LIMIT_PER_MINUTE": "0", "BOOKING_COMPLETION_INTERVAL_S": "0"})]
    try:
        procs += [h.start_worker(OUT, "worker-1"), h.start_worker(OUT, "worker-2")]
        h.log(f"viewer={VIEWER} property={a.property} trials={a.n} (+1 warm-up)")
        res = asyncio.run(run(a.n, a.property))
    finally:
        for p in reversed(procs):
            p.stop()
    rows = res["rows"]
    measured = [r for r in rows if not r["warmup"]]
    got = [r for r in measured if r["request_to_push_ms"] is not None]
    req = [r["request_to_push_ms"] for r in got]
    hop = [r["event_to_push_ms"] for r in got]
    with open(OUT / "trials.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    checks = {
        "every_booking_accepted": all(r["booker_http"] == 202 for r in measured),
        "viewer_received_every_push": len(got) == len(measured),
        "every_stale_booking_refused_409": all(r["stale_booking_http"] == 409 and
                                               r["stale_booking_code"] == "DATES_UNAVAILABLE" for r in got),
    }
    stats = lambda v: {"n": len(v), "mean": round(statistics.mean(v), 1), "p50": pct(v, 50), "p95": pct(v, 95),
                       "max": round(max(v), 1)} if v else {}
    summary = {"property_id": a.property, "viewer": VIEWER, "nights": res["nights"], "trials": len(measured),
               "request_to_push_ms": stats(req), "event_to_push_ms": stats(hop), "checks": checks,
               "passed": all(checks.values()), "setup": "1 API (WS gateway), 2 workers, MySQL + Kafka in Docker, same laptop",
               "git_rev": h.git_rev(), "run_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    h.write(OUT / "summary.json", summary)
    md = ["# Calendar push latency (spec 13.4)", "",
          f"A viewer has `{a.property}`'s calendar open over `WebSocket /bookings/stream`; other guests book one night "
          f"at a time ({len(measured)} trials after one warm-up). Same machine and clock for every timestamp.", "",
          "| Measure | n | mean ms | p50 ms | p95 ms | max ms |", "|---|---:|---:|---:|---:|---:|"]
    for label, s in (("Booker's request → viewer's push", summary["request_to_push_ms"]),
                     ("Event committed → viewer's push", summary["event_to_push_ms"])):
        if s:
            md.append(f"| {label} | {s['n']} | {s['mean']} | {s['p50']} | {s['p95']} | {s['max']} |")
    md += ["", f"Stale booking: after each push the viewer requested the same night; "
               f"{sum(1 for r in got if r['stale_booking_http'] == 409)}/{len(got)} were refused with "
               "`409 DATES_UNAVAILABLE`.", "",
           "The first figure includes the API write, Kafka to the worker, the worker's MySQL transaction, and Kafka to "
           "the WebSocket gateway. The second covers only the last hop (worker publish → gateway → browser socket).", "",
           f"Run: `make calendar-push` · git `{summary['git_rev']}` · {summary['run_at']}. Raw data: `trials.csv`."]
    h.write(OUT / "summary.md", "\n".join(md) + "\n")
    for name, ok in checks.items():
        h.log(f"  {'PASS' if ok else 'FAIL'}  {name}")
    h.log(f"request→push {summary['request_to_push_ms']}  event→push {summary['event_to_push_ms']}")
    h.log("RESULT: " + ("PASS" if summary["passed"] else "FAIL"))
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
