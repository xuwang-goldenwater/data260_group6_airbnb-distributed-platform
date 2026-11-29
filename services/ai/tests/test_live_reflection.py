"""AGENT_REFLECT=on: the live agents run Role E's reflection step (assignment 7.5.3).

Default off, so the existing tests and demos are unchanged. With the flag on, the Kafka Chair must
make the same decision as Role E's committed `benchmarks/run_debate.py --reflect` run on every
benchmark request; with it off, the same as the plain run.
"""
import json
from pathlib import Path

import pytest

from ai_core import agent_logic, envelope as env
from ai_core.chair_core import ChairCore
from ai_core.config import EXPECTED_AGENTS
from ai_core.store import MemoryStore
from test_chair_core import Clock, drive

RESULTS = Path(__file__).resolve().parents[3] / "benchmarks" / "results"


def traces(name):
    return {t["request_id"]: t for t in map(json.loads, (RESULTS / f"traces_{name}.jsonl").read_text().splitlines())}


def live(request_id, parse, config):
    trace_id = f"tr-{config}-{request_id}"
    parsed = env.build(event_type="ai.parsed", trace_id=trace_id, actor_id="parser", entity_type="debate",
                       entity_id=trace_id, idempotency_key=f"{trace_id}:parser:parsed",
                       payload={"task_id": trace_id, "plan_id": "plan-" + trace_id, "evaluation_config": config,
                                "request": parse, "error": None})
    round0 = [o[2] for a in EXPECTED_AGENTS[config] for o in agent_logic.round0_step(a, parsed)]
    [result] = drive(ChairCore(MemoryStore(), round_timeout_s=10, clock=Clock()), [parsed] + round0)
    return result, round0


@pytest.mark.parametrize("config", ["full_debate", "debate_without_auditor"])
@pytest.mark.parametrize("flag", ["on", "off"])
def test_live_chair_matches_committed_benchmark_on_all_requests(monkeypatch, config, flag):
    monkeypatch.setenv("AGENT_REFLECT", flag)
    bench = traces(config + ("_reflect" if flag == "on" else ""))
    assert len(bench) == 50
    wrong = []
    for rid, t in sorted(bench.items()):
        result, _ = live(rid, t["parse"], config)
        if (result["final_ranking"], result["recommendation"]["property_id"]) != (t["final_ranking"], t["recommendation"]):
            wrong.append(rid)
    assert wrong == []


def test_default_is_off_and_payload_has_no_reflection(monkeypatch):
    monkeypatch.delenv("AGENT_REFLECT", raising=False)
    t = traces("full_debate")["R07"]
    _, round0 = live("R07", t["parse"], "full_debate")
    assert all("reflection" not in ev["payload"] for ev in round0)


def test_flag_on_publishes_the_reflection_object(monkeypatch):
    monkeypatch.setenv("AGENT_REFLECT", "on")
    t = traces("full_debate_reflect")["R07"]
    _, round0 = live("R07", t["parse"], "full_debate")
    for ev in round0:
        refl = ev["payload"]["reflection"]
        assert refl["decision"] in ("keep", "revise") and 1 <= refl["cycles"] <= 2
        assert set(refl["checks"]) == {"constraint", "evidence", "risk", "conflict", "action"}


def test_reflection_rejection_is_recorded_by_the_chair(monkeypatch):
    """A ranking that reflection rejects is published with status error; the Chair leaves it out
    and names REFLECTION_REJECTED in the limitations instead of using it."""
    from ai_core import agents_bridge
    monkeypatch.setenv("AGENT_REFLECT", "on")
    real = agents_bridge.round0_payload

    def rejecting(agent_id, request, reflect=False):
        out = real(agent_id, request, reflect)
        if agent_id == "fairness":
            out = {**out, "status": "error", "error": {"code": "REFLECTION_REJECTED", "detail": {}}}
        return out

    monkeypatch.setattr(agents_bridge, "round0_payload", rejecting)
    t = traces("full_debate_reflect")["R07"]
    result, _ = live("R07", t["parse"], "full_debate")
    assert "fairness output rejected in round 0 (REFLECTION_REJECTED)" in result["limitations"]
    assert result["recommendation"]["property_id"] is not None
