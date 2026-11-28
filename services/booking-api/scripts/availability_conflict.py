"""Spec 13.3 — dynamic availability conflict: host blocks and guest bookings for the same nights, at the same time.

Fires, behind one barrier, against the running API + 2 workers:
  * B host block requests (POST /availability/block) with overlapping ranges inside a 4-night window, and
  * G guest booking requests (POST /bookings/create) for the middle 2 nights, with the API pre-check disabled
    and partitions spread over both workers, so every booking reaches a worker and races the host blocks.

Conflict rule (docs/api/booking.md "Host availability blocks"): availability_blocks has one row per
(property_id, night_date); the first transaction to commit a night owns it. A request that overlaps any held
night is rejected whole: a host block gets 409 DATES_UNAVAILABLE, a booking ends `rejected / DATES_UNAVAILABLE`.

Checks: every night has at most one owner; every winning block holds all its nights and every losing block holds
none (no partial block, no host_blocks row); no winning block overlaps another winner or a held reservation; no
booking is left `requested`; one `property.availability.updated` (held) event per winning block.

Evidence → reports/perf/booking/availability_conflict/ (requests.csv, sql_evidence.txt, summary.json, logs)
"""
from __future__ import annotations

import argparse
import csv
import shutil
import threading
import time
import uuid
from collections import Counter
from datetime import date, timedelta

import httpx

import harness as h

OUT = h.REPO_ROOT / "reports/perf/booking/availability_conflict"
HOST = "host-501"
WINDOW = 4


def main() -> int:
    ap = argparse.ArgumentParser(description="spec 13.3 availability conflict test")
    ap.add_argument("--blocks", type=int, default=6, help="concurrent host block requests")
    ap.add_argument("--bookings", type=int, default=10, help="concurrent guest booking requests")
    ap.add_argument("--property", default="property-2001")
    a = ap.parse_args()
    pid = a.property

    OUT.mkdir(parents=True, exist_ok=True)
    for f in OUT.iterdir():                 # keep run_output.txt: `make` is already writing it through tee
        if f.name != "run_output.txt":
            shutil.rmtree(f) if f.is_dir() else f.unlink()
    h.wait_no_active_members()
    api_env = {"BOOKING_PRECHECK_ENABLED": "false", "BOOKING_RATE_LIMIT_PER_MINUTE": "0",
               "BOOKING_TEST_SPREAD_PARTITIONS": "true", "BOOKING_WS_ENABLED": "false",
               "BOOKING_COMPLETION_INTERVAL_S": "0"}
    procs = [h.start_api(OUT, env=api_env)]
    try:
        procs += [h.start_worker(OUT, "worker-1"), h.start_worker(OUT, "worker-2")]
        d0, _ = h.free_window(pid, WINDOW, start=date(2027, 9, 1))
        day = [d0 + timedelta(days=i) for i in range(WINDOW + 1)]
        h.log(f"property={pid} window {day[0]} -> {day[WINDOW]} (free before the test)")
        # overlapping host ranges [start, end) inside the window, cycled; bookings take nights 1-2
        ranges = [(0, 3), (1, 4), (0, 2), (2, 4), (1, 3), (3, 4)]
        jobs = [("block", HOST, day[s], day[e]) for s, e in (ranges[i % len(ranges)] for i in range(a.blocks))]
        jobs += [("booking", f"guest-{1001 + i}", day[1], day[3]) for i in range(a.bookings)]
        barrier = threading.Barrier(len(jobs))
        results: list[dict] = [None] * len(jobs)  # type: ignore[list-item]

        def fire(i: int) -> None:
            kind, sub, start, end = jobs[i]
            with httpx.Client(timeout=30) as c:
                barrier.wait()
                t0 = time.perf_counter()
                if kind == "block":
                    r = c.post(f"{h.api()}/availability/block",
                               headers={"Authorization": f"Bearer {h.token(sub, 'host')}",
                                        "Idempotency-Key": str(uuid.uuid4())},
                               json={"property_id": pid, "start_date": start.isoformat(),
                                     "end_date": end.isoformat(), "reason": "13.3 conflict test"})
                else:
                    r = h.create_booking(c, sub, pid, start, end)
                ms = (time.perf_counter() - t0) * 1000
            j = r.json()
            results[i] = {"kind": kind, "actor": sub, "start": start.isoformat(), "end": end.isoformat(),
                          "http_status": r.status_code, "http_ms": round(ms, 1),
                          "id": j.get("block_id") or j.get("reservation_id"),
                          "error_code": j.get("error", {}).get("code"),
                          "trace_id": j.get("trace_id") or j.get("error", {}).get("trace_id")}

        threads = [threading.Thread(target=fire, args=(i,)) for i in range(len(jobs))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        rids = [r["id"] for r in results if r["kind"] == "booking" and r["http_status"] == 202]
        final = h.wait_status(rids, timeout=60) if rids else {}
        for r in results:
            if r["kind"] == "booking":
                r["final_status"] = final.get(r["id"])
        won_blocks = [r for r in results if r["kind"] == "block" and r["http_status"] == 201]
        lost_blocks = [r for r in results if r["kind"] == "block" and r["http_status"] != 201]
        held_res = [r for r in results if r["kind"] == "booking" and r.get("final_status") == "pending_host"]

        nights_sql = ",".join(f"'{d}'" for d in day[:WINDOW])
        q_nights = (f"SELECT night_date, source, IFNULL(reservation_id,'') AS reservation_id, IFNULL(block_id,'') AS block_id "
                    f"FROM availability_blocks WHERE property_id = '{pid}' AND night_date IN ({nights_sql}) ORDER BY night_date")
        night_rows = h.mysql_rows(q_nights)
        lost_ids_sql = ",".join(f"'{r['trace_id']}'" for r in lost_blocks) or "''"
        q_lost = f"SELECT COUNT(*) FROM host_blocks WHERE trace_id IN ({lost_ids_sql})"
        ids_sql = ",".join(f"'{x}'" for x in rids) or "''"
        q_res = (f"SELECT status, IFNULL(status_reason,'') AS reason, COUNT(*) AS n FROM reservations "
                 f"WHERE reservation_id IN ({ids_sql}) GROUP BY status, status_reason")
        q_blocks = (f"SELECT block_id, start_date, end_date, status, trace_id FROM host_blocks "
                    f"WHERE property_id = '{pid}' AND start_date < '{day[WINDOW]}' AND end_date > '{day[0]}'")
        sql_text = [f"-- {t}\nmysql> {q};\n{h.mysql(q)}" for t, q in (
            ("Who holds each night of the window", q_nights), ("Host blocks stored", q_blocks),
            ("Booking outcomes", q_res), ("host_blocks rows written by rejected block requests", q_lost))]
        h.write(OUT / "sql_evidence.txt", "\n".join(sql_text))

        owner_of = {row[0]: (row[2] or row[3]) for row in night_rows}
        won_ids = {r["id"] for r in won_blocks}

        def span(r):
            s, e = date.fromisoformat(r["start"]), date.fromisoformat(r["end"])
            return {(s + timedelta(days=i)).isoformat() for i in range((e - s).days)}

        winners = [(r["id"], span(r)) for r in won_blocks + held_res]
        overlapping = [(x[0], y[0]) for i, x in enumerate(winners) for y in winners[i + 1:] if x[1] & y[1]]
        events = h.topic_events("property.availability.updated",
                                lambda v: v.get("payload", {}).get("block_id") in won_ids, timeout=20)
        reasons = Counter(r["error_code"] for r in lost_blocks)
        rejected_reasons = {row[0] for row in h.mysql_rows(
            f"SELECT DISTINCT IFNULL(status_reason,'') FROM reservations WHERE reservation_id IN ({ids_sql}) "
            f"AND status = 'rejected'")}
        statuses = Counter(final.values())
        checks = {
            "every_request_answered": all(r["http_status"] in (201, 202, 409) for r in results),
            "losing_blocks_got_409_dates_unavailable": set(reasons) <= {"DATES_UNAVAILABLE"},
            "at_least_one_block_won": len(won_blocks) >= 1,
            "winning_blocks_hold_all_their_nights": all(owner_of.get(n) == b for b, ns in winners
                                                       if b in won_ids for n in ns),
            "held_reservations_hold_all_their_nights": all(owner_of.get(n) == rid for rid, ns in winners
                                                          if rid not in won_ids for n in ns),
            "no_two_winners_overlap": not overlapping,
            "every_held_night_owned_by_a_winner": all(o in {w[0] for w in winners} for o in owner_of.values()),
            "rejected_blocks_left_no_rows": h.mysql_rows(q_lost)[0][0] == "0",
            "no_booking_left_requested": statuses.get("requested", 0) == 0,
            "bookings_end_pending_host_or_rejected": all(r.get("final_status") in ("pending_host", "rejected")
                                                         for r in results if r["kind"] == "booking"),
            "rejected_bookings_reason_dates_unavailable": rejected_reasons <= {"DATES_UNAVAILABLE"},
            "one_held_event_per_winning_block": Counter(
                e["payload"]["block_id"] for e in events if e["payload"]["change"] == "held") == Counter(won_ids),
        }
        with open(OUT / "requests.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=["kind", "actor", "start", "end", "http_status", "http_ms", "id",
                                               "error_code", "final_status", "trace_id"])
            w.writeheader()
            w.writerows(results)
        summary = {"property_id": pid, "window": [day[0].isoformat(), day[WINDOW].isoformat()],
                   "block_requests": a.blocks, "booking_requests": a.bookings, "api_precheck": False,
                   "workers": ["worker-1", "worker-2"], "winning_blocks": sorted(won_ids),
                   "held_reservations": [r["id"] for r in held_res], "booking_statuses": dict(statuses),
                   "night_owners": owner_of, "checks": checks, "passed": all(checks.values()),
                   "git_rev": h.git_rev(), "run_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        h.write(OUT / "summary.json", summary)
        for name, ok in checks.items():
            h.log(f"  {'PASS' if ok else 'FAIL'}  {name}")
        h.log(f"blocks won={len(won_blocks)} lost={len(lost_blocks)} bookings={dict(statuses)} owners={owner_of}")
        h.log("RESULT: " + ("PASS — every night has exactly one owner, no partial holds" if summary["passed"] else "FAIL"))
        return 0 if summary["passed"] else 1
    finally:
        for p in reversed(procs):
            p.stop()


if __name__ == "__main__":
    raise SystemExit(main())
