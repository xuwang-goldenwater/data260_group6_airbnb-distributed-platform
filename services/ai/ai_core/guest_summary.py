"""Per-guest AI summary for the Booking guest dashboard (assignment section 8: "average match score, and
recommendation approvals"). Read-only; Booking calls GET /ai/guests/{guest_id}/summary instead of reading MongoDB.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

DECISIONS = ("approved", "edited", "rejected")


def since_iso(days: int, now: datetime | None = None) -> str:
    start = (now or datetime.now(timezone.utc)) - timedelta(days=days)
    return start.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def summarize(guest_id: str, days: int, records: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """recommendations = results that produced a recommendation (failed debates excluded);
    average_match_score = mean recommendation.score over those (None if none);
    approvals = human decisions by type; pending_approval = recommendations still awaiting a decision."""
    done = [r for r in records["results"] if r.get("status") != "failed" and r.get("recommendation")]
    scores = [float(r["recommendation"]["score"]) for r in done if r["recommendation"].get("score") is not None]
    approvals = {d: 0 for d in DECISIONS}
    for a in records["approvals"]:
        if a.get("decision") in approvals:
            approvals[a["decision"]] += 1
    return {
        "guest_id": guest_id,
        "window_days": days,
        "recommendations": len(done),
        "average_match_score": round(sum(scores) / len(scores), 4) if scores else None,
        "approvals": approvals,
        "pending_approval": sum(1 for r in done if r.get("status") == "awaiting_approval"),
    }
