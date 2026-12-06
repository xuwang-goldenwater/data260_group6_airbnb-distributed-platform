"""★ Demo scenarios for Role D, with evidence files for the report.

    python services/ai/scripts/run_demo.py three-debates  --launch      # task 4.8
    python services/ai/scripts/run_demo.py agent-timeout  --launch      # task 4.7
    python services/ai/scripts/run_demo.py invalid-output --launch      # task 5.4 (harness)
    python services/ai/scripts/run_demo.py deadlock       --launch      # task 7.3.3 (1-1 vote + abstention)
    python services/ai/scripts/run_demo.py latency        --launch      # task 5.4 (p50 / p95)
    python services/ai/scripts/run_demo.py all-requests   --launch      # all 50 benchmark requests
    python services/ai/scripts/run_demo.py timings        --launch      # section 9 AI timing breakdown

Add --reflect to any scenario to run the agents with AGENT_REFLECT=on (Role E's reflection, 7.5.3).
Results are then compared with the *_reflect benchmark runs and written to <scenario>_reflect.json.

Needs Kafka and MongoDB (`docker compose -f infra/docker-compose.yml up -d kafka mongodb`).
--launch starts the API, the Chair and the four agent workers itself (and stops them afterwards),
with the slow or broken agent the scenario needs. Without --launch it talks to processes you already
started; then JWT_SECRET must match the API's.

Each run writes reports/perf/ai/<scenario>.json and exits 1 if an expectation failed.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

AI_DIR = Path(__file__).resolve().parents[1]
REPO = AI_DIR.parents[1]
sys.path.insert(0, str(AI_DIR))

from ai_core.agents_bridge import chair_rules, round0_payload  # noqa: E402
from ai_core.auth import make_token                            # noqa: E402
from ai_core.config import (T_APPROVALS, T_DLQ, T_PARSED, T_REQUESTS, T_RESULTS, T_ROUND0,  # noqa: E402
                            T_ROUND1, T_ROUND2, EXPECTED_AGENTS, Settings, reflect_enabled)

BENCH = {r["request_id"]: r for r in json.loads((REPO / "benchmarks/requests.json").read_text())["requests"]}
OUT_DIR = REPO / "reports" / "perf" / "ai"
ALL_TOPICS = [T_REQUESTS, T_PARSED, T_ROUND0, T_ROUND1, T_ROUND2, T_RESULTS, T_APPROVALS, T_DLQ]


# ------------------------------------------------------------------ processes
def launch(scenario: str, port: int, timeout_s: float) -> list[subprocess.Popen]:
    env = {**os.environ, "PYTHONPATH": str(AI_DIR), "AI_ROUND_TIMEOUT_S": str(timeout_s)}
    env.setdefault("JWT_SECRET", "dev-secret-change-me-0123456789abcdef")
    env.setdefault("AI_EXPLAIN_MODE", "llm")
    os.environ["JWT_SECRET"] = env["JWT_SECRET"]
    from ai_workers.kafka_io import ensure_topics
    from ai_workers.kafka_io import KafkaUnavailable
    print("waiting for Kafka ...", flush=True)
    try:
        created = ensure_topics(Settings(kafka_bootstrap=env.get("KAFKA_BOOTSTRAP", "localhost:9092")), ALL_TOPICS)
    except KafkaUnavailable as exc:
        sys.exit(f"{exc}. Is Docker Desktop running? Then: docker compose -f infra/docker-compose.yml up -d kafka mongodb")
    if created:
        print("created topics:", ", ".join(created))
    fairness = ["fairness"]
    if scenario == "agent-timeout":
        fairness += ["--delay-s", str(timeout_s + 5)]
    if scenario == "invalid-output":
        fairness += ["--corrupt"]
    if scenario == "deadlock":
        fairness += ["--abstain"]
    cmds = [[sys.executable, "-m", "uvicorn", "ai_api.app:app", "--port", str(port), "--log-level", "warning"],
            [sys.executable, "-m", "ai_workers.chair_worker"]]
    cmds += [[sys.executable, "-m", "ai_workers.agent_worker", *a] for a in (["parser"], ["matching"], ["risk"], fairness)]
    log_dir = OUT_DIR / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / ".gitignore").write_text("*\n")          # process logs stay local
    procs = []
    for cmd in cmds:
        name = cmd[3] if cmd[2] == "ai_workers.agent_worker" else ("api" if "uvicorn" in cmd else "chair")
        log = open(log_dir / f"{scenario}-{name}.log", "w")
        procs.append(subprocess.Popen(cmd, cwd=REPO, env=env, stdout=log, stderr=subprocess.STDOUT))
    api = f"http://localhost:{port}"
    for _ in range(60):
        try:
            if httpx.get(f"{api}/ai/health", timeout=1).status_code == 200:
                break
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    else:
        stop(procs)
        sys.exit(f"API did not come up; see {log_dir}")
    warm_up(api, scenario)
    return procs


def warm_up(api: str, scenario: str) -> None:
    """One request that is not measured: it returns only after every consumer group has joined
    and received partitions, so the measured runs time the debate, not the Kafka group rebalance."""
    token = make_token("warm-up", "guest", Settings(jwt_secret=os.environ["JWT_SECRET"]))
    print("warming up (waits for the consumer groups to get their partitions) ...", flush=True)
    t0 = time.time()
    # single_agent: the slow / corrupt fairness worker in this scenario does not take part
    r = run_one(api, token, "R45", "single_agent", wait_s=120)
    if r["status"] == "no result":
        sys.exit("warm-up request got no result in 120 s; see reports/perf/ai/logs/")
    print(f"ready after {time.time() - t0:.1f}s (not counted)", flush=True)


def stop(procs):
    for p in procs:
        p.terminate()
    for p in procs:
        try:
            p.wait(5)
        except subprocess.TimeoutExpired:
            p.kill()


# ------------------------------------------------------------------ requests
def run_one(api: str, token: str, request_id: str, config: str, wait_s: float) -> dict:
    h = {"Authorization": f"Bearer {token}"}
    t0 = time.time()
    r = httpx.post(f"{api}/ai/requests", headers=h,
                   json={"request_text": BENCH[request_id]["request_text"], "evaluation_config": config})
    r.raise_for_status()
    tid = r.json()["task_id"]
    while time.time() - t0 < wait_s:
        res = httpx.get(f"{api}/ai/results/{tid}", headers=h)
        if res.status_code == 200:
            body = res.json()
            return {"request_id": request_id, "task_id": tid, "end_to_end_s": round(time.time() - t0, 3),
                    "status": body["status"],
                    "recommendation": (body.get("recommendation") or {}).get("property_id"),
                    "final_ranking": body.get("final_ranking"),
                    "method": (body.get("adjudication") or {}).get("method"),
                    "adjudication": body.get("adjudication"),
                    "round1": {k: (body.get("round1") or {}).get(k)
                               for k in ("original_property_id", "challenger_property_id", "trigger")},
                    "votes": body.get("votes", []),
                    "vote_summary": body.get("vote_summary"),
                    "dissent": body.get("dissent", []),
                    "limitations": body.get("limitations", []),
                    "explanation_source": (body.get("explanation") or {}).get("source"),
                    "chair_timings_s": body.get("timings_s", {})}
        time.sleep(0.25)
    task = httpx.get(f"{api}/ai/tasks/{tid}", headers=h).json()
    return {"request_id": request_id, "task_id": tid, "status": "no result", "task": task}


def _epoch(ts: str) -> float:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def run_traced(api: str, token: str, request_id: str, config: str, wait_s: float) -> dict:
    """One request watched the way the guest's screen sees it: POST, then the WebSocket stream.

    All processes run on this machine, so the envelope timestamps (set by whichever service built
    the event) and this client's clock are the same clock. t0 = just before the POST."""
    from websockets.sync.client import connect
    from websockets.exceptions import ConnectionClosed
    h = {"Authorization": f"Bearer {token}"}
    t0 = time.time()
    r = httpx.post(f"{api}/ai/requests", headers=h,
                   json={"request_text": BENCH[request_id]["request_text"], "evaluation_config": config})
    r.raise_for_status()
    tid = r.json()["task_id"]
    accepted = time.time() - t0
    got = []                                               # (time received, event)
    ws_url = api.replace("http", "ws", 1) + f"/ai/tasks/{tid}/stream?token={token}"
    with connect(ws_url, open_timeout=10) as ws:
        connected = time.time()
        try:
            while time.time() - t0 < wait_s:
                ev = json.loads(ws.recv(timeout=wait_s))
                got.append((time.time(), ev))
                if ev["event_type"] == "ai.results":
                    break
        except (ConnectionClosed, TimeoutError):
            pass
    by_type = {}
    for _, ev in got:
        by_type.setdefault(ev["event_type"], []).append(_epoch(ev["timestamp"]))
    since = lambda t: round(t - t0, 3)                     # noqa: E731
    # delivery = received by the client - created by the producer; only events created after the
    # socket opened (earlier ones are a replay, not a live delivery)
    delivery = [round(recv - _epoch(ev["timestamp"]), 3) for recv, ev in got
                if ev["event_type"] != "ai.agent_timeout" and _epoch(ev["timestamp"]) >= connected]
    result = httpx.get(f"{api}/ai/results/{tid}", headers=h)
    body = result.json() if result.status_code == 200 else {}
    return {
        "request_id": request_id, "task_id": tid, "status": body.get("status", "no result"),
        "recommendation": (body.get("recommendation") or {}).get("property_id"),
        "method": (body.get("adjudication") or {}).get("method"),
        "explanation_source": (body.get("explanation") or {}).get("source"),
        "limitations": body.get("limitations", []),
        "accepted_s": round(accepted, 3),
        "parsed_s": since(min(by_type["ai.parsed"])) if "ai.parsed" in by_type else None,
        "first_agent_update_s": since(min(by_type["debate.round.0"])) if "debate.round.0" in by_type else None,
        "challenge_s": since(min(by_type["debate.round.1"])) if "debate.round.1" in by_type else None,
        "verdict_s": since(min(by_type["ai.results"])) if "ai.results" in by_type else None,
        "end_to_end_s": round(got[-1][0] - t0, 3) if got and got[-1][1]["event_type"] == "ai.results" else None,
        "ws_delivery_s": delivery,
        "chair_timings_s": body.get("timings_s", {}),
    }


def offline(request_id: str, config: str) -> dict:
    """The offline decision for this request, with reflection when AGENT_REFLECT is on.
    Same as benchmarks/run_debate.py: an agent whose reflection rejects its ranking is left out."""
    q = BENCH[request_id]["expected_parse"]
    reflect = reflect_enabled()
    opinions = {a: round0_payload(a, q, reflect=reflect) for a in EXPECTED_AGENTS[config]}
    return chair_rules.run({a: o for a, o in opinions.items() if o.get("status") != "error"}, config)


def benchmark_trace(request_id: str, config: str) -> dict | None:
    """Role E's committed benchmark run for this request (traces_<config>[_reflect].jsonl)."""
    suffix = "_reflect" if reflect_enabled() else ""
    path = REPO / "benchmarks" / "results" / f"traces_{config}{suffix}.jsonl"
    if not path.exists():
        return None
    for line in path.read_text().splitlines():
        t = json.loads(line)
        if t["request_id"] == request_id:
            return t
    return None


def timing_summary(runs) -> dict:
    """Section 9 AI timing breakdown, all measured from the guest's POST (t0)."""
    def stats(xs):
        xs = [x for x in xs if x is not None]
        return {"n": len(xs), "p50": pct(xs, 50), "p95": pct(xs, 95), "max": max(xs) if xs else None}
    return {
        "request_accepted": stats(r["accepted_s"] for r in runs),
        "first_agent_update": stats(r["first_agent_update_s"] for r in runs),
        "challenge": stats(r["challenge_s"] for r in runs),           # only debates that had a Round 1
        "verdict": stats(r["verdict_s"] for r in runs),
        "verdict_on_screen": stats(r["end_to_end_s"] for r in runs),
        "ws_delivery": stats([d for r in runs for d in r["ws_delivery_s"]]),
    }


def pct(values, q):
    v = sorted(values)
    return round(v[min(len(v) - 1, max(0, round(q / 100 * len(v) + 0.5) - 1))], 3) if v else None


# ------------------------------------------------------------------ scenarios
def scenario_runs(args, token):
    ids = {"three-debates": ["R07", "R35", "R45"], "agent-timeout": ["R07"], "invalid-output": ["R13"], "deadlock": ["R07"],
           "latency": [f"R{n:02d}" for n in range(1, args.n + 1)],
           "all-requests": sorted(BENCH), "timings": sorted(BENCH)[:args.n]}[args.scenario]
    if args.scenario == "timings":
        return [run_traced(args.api, token, rid, args.config, args.wait_s) for rid in ids]
    if args.scenario in ("latency", "all-requests"):   # one after another: measures latency, not queueing
        return [run_one(args.api, token, rid, args.config, args.wait_s) for rid in ids]
    with ThreadPoolExecutor(max_workers=len(ids)) as pool:      # all at once: interleaved on Kafka
        return list(pool.map(lambda rid: run_one(args.api, token, rid, args.config, args.wait_s), ids))


def deadlock_offline(request_id, config):
    """The offline Chair rule with Fairness abstaining, for the deadlock check."""
    q = BENCH[request_id]["expected_parse"]
    agents = ["matching", "risk", "fairness"]
    round0 = {a: round0_payload(a, q) for a in agents}
    r1 = chair_rules.round1(round0, config)
    votes = [chair_rules.vote(a, round0[a], r1["original_property_id"], r1["challenger_property_id"])
             for a in ("matching", "risk")]
    votes.append({"agent_id": "fairness", "choice": "abstain", "property_id": None, "reason": "abstain"})
    winner, adj = chair_rules.adjudicate(round0, r1, votes)
    return {"recommendation": winner, "adjudication": adj}


def check(scenario, runs, config, round_timeout_s):
    checks = []
    ok = lambda name, cond: checks.append({"check": name, "passed": bool(cond)})   # noqa: E731
    ok("every request produced a result", all(r["status"] != "no result" for r in runs))
    ok("one result per trace_id (no mixing)", len({r["task_id"] for r in runs}) == len(runs))
    if scenario == "three-debates":
        for r in runs:
            if r["status"] == "no result":
                continue
            exp = offline(r["request_id"], config)
            ok(f"{r['request_id']}: Kafka result == offline benchmark",
               r["recommendation"] == exp["recommendation"] and r["final_ranking"] == exp["final_ranking"])
    if scenario == "all-requests":
        same = []
        for r in runs:
            t = benchmark_trace(r["request_id"], config)
            if t is not None and r["status"] != "no result":
                same.append(r["final_ranking"] == t["final_ranking"] and r["recommendation"] == t["recommendation"])
                r["matches_benchmark"] = same[-1]
        ok(f"live final_ranking == committed benchmark run on {sum(same)}/{len(same)} requests",
           same and all(same))
    if scenario == "timings":
        ok("every request reached a verdict", all(r["verdict_s"] is not None for r in runs))
        ok("the WebSocket delivered ai.results for every request", all(r["end_to_end_s"] is not None for r in runs))
    if scenario == "agent-timeout":
        r = runs[0]
        ok("partial result marked with the missing agent", "fairness timed out in round 0" in r.get("limitations", []))
        ok("published shortly after the deadline, not after the slow agent",
           r.get("end_to_end_s", 1e9) < round_timeout_s + 8)
    if scenario == "invalid-output":
        ok("invalid fairness output rejected by the harness",
           any(lim.startswith("fairness output rejected in round 0") for lim in runs[0].get("limitations", [])))
        ok("a recommendation was still made from the valid agents", runs[0].get("recommendation") is not None)
    if scenario == "deadlock":
        r = runs[0]
        adj = r.get("adjudication") or {}
        options = [r["round1"]["original_property_id"], r["round1"]["challenger_property_id"]]
        ok("votes are one each plus one abstention", r.get("vote_summary") ==
           {"keep_original": 1, "switch_to_challenger": 1, "abstain": 1})
        ok("both candidates are safe (no safety override)", adj.get("tie_break_applied") != "safety_gate")
        ok("the Chair recorded a deadlock", adj.get("deadlock") is True)
        ok("a documented tie-break rule was applied",
           adj.get("tie_break_applied") in ("lower_risk_penalty", "higher_matching_score", "keep_original"))
        ok("the winner is one of the two candidates", r.get("recommendation") in options)
        ok("the losing vote is kept as dissent",
           any(v.get("property_id") not in (r.get("recommendation"), None) for v in r.get("votes", []))
           and len(r.get("dissent", [])) == 1)
        exp = deadlock_offline(r["request_id"], config)
        ok("same decision as the offline rule with the same abstention",
           r.get("recommendation") == exp["recommendation"] and adj.get("tie_break_applied") ==
           exp["adjudication"]["tie_break_applied"])
    return checks


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=["three-debates", "agent-timeout", "invalid-output", "deadlock", "latency", "all-requests", "timings"])
    ap.add_argument("--reflect", action="store_true", help="agents run reflection (AGENT_REFLECT=on)")
    ap.add_argument("--launch", action="store_true", help="start API + Chair + agents for this run")
    ap.add_argument("--port", type=int, default=8005)
    ap.add_argument("--api", default=None)
    ap.add_argument("--config", default="full_debate")
    ap.add_argument("--round-timeout-s", type=float, default=float(os.environ.get("AI_ROUND_TIMEOUT_S", "10")))
    ap.add_argument("--wait-s", type=float, default=60)
    ap.add_argument("-n", type=int, default=10, help="requests for the latency scenario")
    args = ap.parse_args()
    args.api = args.api or f"http://localhost:{args.port}"
    if args.reflect:
        os.environ["AGENT_REFLECT"] = "on"      # inherited by the launched agent workers

    procs = launch(args.scenario, args.port, args.round_timeout_s) if args.launch else []
    try:
        secret = os.environ.get("JWT_SECRET")
        if not secret:
            sys.exit("set JWT_SECRET (same value as the API) or use --launch")
        token = make_token("guest-demo", "guest", Settings(jwt_secret=secret))
        t0 = time.time()
        runs = scenario_runs(args, token)
        wall = round(time.time() - t0, 3)
    finally:
        stop(procs)

    checks = check(args.scenario, runs, args.config, args.round_timeout_s)
    e2e = [r["end_to_end_s"] for r in runs if "end_to_end_s" in r]
    report = {
        "scenario": args.scenario, "config": args.config, "round_timeout_s": args.round_timeout_s,
        "agent_reflect": reflect_enabled(),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "wall_clock_s": wall,
        "latency_s": {"n": len(e2e), "p50": pct(e2e, 50), "p95": pct(e2e, 95), "max": max(e2e) if e2e else None,
                      "mean": round(statistics.mean(e2e), 3) if e2e else None},
        "checks": checks, "runs": runs,
    }
    if args.scenario == "timings":
        report["timings_s"] = timing_summary(runs)
        report["stream_poll_s"] = float(os.environ.get("AI_STREAM_POLL_S", "0.5"))
        report["explain_mode"] = os.environ.get("AI_EXPLAIN_MODE", "llm")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / f"{args.scenario}{'_reflect' if reflect_enabled() else ''}.json"
    out.write_text(json.dumps(report, indent=2))

    for r in runs:
        print(f"{r['request_id']} {r['task_id']}: {r['status']} -> {r.get('recommendation')} "
              f"[{r.get('method')}] {r.get('end_to_end_s')}s  explanation={r.get('explanation_source')}")
        for lim in r.get("limitations", []):
            print(f"    limitation: {lim}")
    print(f"latency p50={report['latency_s']['p50']}s p95={report['latency_s']['p95']}s (n={len(e2e)})")
    for name, t in report.get("timings_s", {}).items():
        print(f"  {name:22s} n={t['n']:3d}  p50={t['p50']}s  p95={t['p95']}s  max={t['max']}s")
    for c in checks:
        print(("PASS " if c["passed"] else "FAIL ") + c["check"])
    print(f"evidence: {out.relative_to(REPO)}")
    sys.exit(0 if all(c["passed"] for c in checks) else 1)


if __name__ == "__main__":
    main()
