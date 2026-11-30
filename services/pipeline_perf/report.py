"""Summarize pipeline runs from the store (MongoDB perf_pipeline) and the client log.

  python services/pipeline_perf/report.py B-1                      # one run -> summary.json, summary.csv row
  python services/pipeline_perf/report.py --chart B-1 BS-1 BSK-1 BSKO-1   # four-bar throughput chart

Completed throughput = completed requests / (last completion - first acceptance).
End-to-end latency = completion time - acceptance time (includes Kafka queueing for B+S+K).
"""
import argparse
import csv
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT_DIR = HERE.parents[1] / "reports" / "perf" / "pipeline"
LABELS = ["B", "B+S", "B+S+K", "B+S+K+Other"]
# What each configuration's stored outcomes must look like for the run to count.
EXPECT = {
    "B":           {"parse": {"off"},                       "search": {"BYPASS"}},
    "B+S":         {"parse": {"exact", "semantic", "miss"}, "search": {"BYPASS"}},
    "B+S+K":       {"parse": {"exact", "semantic", "miss"}, "search": {"BYPASS"}},
    "B+S+K+Other": {"parse": {"exact", "semantic", "miss"}, "search": {"HIT", "MISS"}},
}


def validity(s):
    """COMPLETE only when every sent request reached a terminal state with no error and the cache
    behaviour matches the configuration. Anything else is INCOMPLETE (missing/pending/failed) or
    INVALID (wrong setup), with the reasons listed."""
    incomplete, invalid = [], []
    if s["pending"]:
        incomplete.append(f"{s['pending']} requests still pending")
    if s.get("missing"):
        incomplete.append(f"{s['missing']} requests sent but never accepted")
    if s["failed"]:
        incomplete.append(f"{s['failed']} stored failures")
    if s.get("client_http_errors"):
        incomplete.append(f"{s['client_http_errors']} client HTTP errors {s.get('client_status_counts')}")
    exp = EXPECT.get(s["config"])
    if exp is None:
        invalid.append(f"unknown config {s['config']}")
    else:
        if set(s["parse_cache"]) - exp["parse"]:
            invalid.append(f"parse cache outcomes {s['parse_cache']} not allowed for {s['config']}")
        got = set(s["search_cache"])
        if got - exp["search"]:
            invalid.append(f"search cache outcomes {s['search_cache']} not allowed for {s['config']} (expected {sorted(exp['search'])})")
        if s["config"] == "B+S+K+Other" and "HIT" not in got:
            invalid.append("no Redis HIT recorded: cache ON was not exercised")
        if s["config"] == "B+S+K+Other" and "MISS" not in got:
            invalid.append("no Redis MISS recorded: the run did not start with a cold search cache")
    s["status"] = "INVALID" if invalid else ("INCOMPLETE" if incomplete else "COMPLETE")
    s["problems"] = invalid + incomplete
    return s


def pct(values, p):
    if not values:
        return None
    v = sorted(values)                       # linear interpolation between closest ranks
    k = (len(v) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(v) - 1)
    return round(v[lo] + (v[hi] - v[lo]) * (k - lo), 1)


def summarize(run_id, docs, client_rows=None):
    done = [d for d in docs if d["status"] == "completed"]
    failed = [d for d in docs if d["status"] == "failed"]
    first = min((d["accepted_at"] for d in docs), default=None)
    last = max((d["completed_at"] for d in done), default=None)
    window = (last - first) if done else None
    lat = [(d["completed_at"] - d["accepted_at"]) * 1000 for d in done]
    count = lambda key: {k: sum(d.get(key) == k for d in done) for k in sorted({d.get(key) for d in done})}  # noqa: E731
    parse = count("parse_cache")
    hits = parse.get("exact", 0) + parse.get("semantic", 0)
    s = {"run_id": run_id, "config": docs[0]["config"] if docs else None,
         "accepted": len(docs), "completed": len(done), "failed": len(failed),
         "pending": len(docs) - len(done) - len(failed),
         "window_s": round(window, 2) if window else None,
         "completed_per_s": round(len(done) / window, 3) if window else None,
         "e2e_mean_ms": round(sum(lat) / len(lat), 1) if lat else None,
         "e2e_p50_ms": pct(lat, 50), "e2e_p95_ms": pct(lat, 95), "e2e_p99_ms": pct(lat, 99),
         "error_rate": round(len(failed) / len(docs), 4) if docs else None,
         "model_calls": sum(d.get("model_calls", 0) for d in done),
         "parse_cache": parse, "parse_cache_hit_rate": round(hits / len(done), 3) if done else None,
         "search_cache": count("search_cache"),
         "failure_reasons": dict(__import__("collections").Counter(d.get("error", "")[:120] for d in failed).most_common(5))}
    if client_rows:
        http = [float(r["elapsed_ms"]) for r in client_rows]
        statuses = {}
        for r in client_rows:
            statuses[r["status"]] = statuses.get(r["status"], 0) + 1
        bad = [r for r in client_rows if r["status"] not in ("200", "202")]
        sent_ids = {r["request_id"] for r in client_rows}
        stored_ids = {d["request_id"] for d in docs}
        s.update(client_requests=len(client_rows), client_http_errors=len(bad), client_status_counts=statuses,
                 missing=len(sent_ids - stored_ids),          # sent, but no store record (e.g. connection refused)
                 client_http_p50_ms=pct(http, 50), client_http_p95_ms=pct(http, 95))
    return validity(s)


def chart(summaries, path, allow_incomplete=False):
    bad = [s for s in summaries if s["status"] != "COMPLETE"]
    if bad and not allow_incomplete:
        for s in bad:
            print(f"NOT CHARTED: {s['run_id']} is {s['status']}: " + "; ".join(s["problems"]))
        print("Fix and rerun those configurations (or pass --allow-incomplete to draw them hatched and labelled).")
        return False
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    vals = [s["completed_per_s"] or 0 for s in summaries]
    fig, ax = plt.subplots(figsize=(8, 4.5), dpi=150)
    bars = ax.bar(LABELS[:len(vals)], vals, color="#2F6FDB", width=0.6)
    for b, v, s in zip(bars, vals, summaries):
        label = f"{v:.2f}"
        if s["status"] != "COMPLETE":
            b.set_hatch("//")
            b.set_facecolor("#E3ECFB")
            label += f"\n{s['status'].lower()}"
        ax.text(b.get_x() + b.get_width() / 2, b.get_height(), label, ha="center", va="bottom", fontsize=11)
    ax.set_ylabel("Completed requests / second")
    ax.set_title("Guest search pipeline (parse + search), 100 threads")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(path)
    print(f"chart: {path}")
    return True


def load_run(run_id, store):
    client = OUT_DIR / run_id / "client.csv"
    rows = list(csv.DictReader(open(client))) if client.exists() else None
    return summarize(run_id, store.docs(run_id), rows)


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("runs", nargs="+")
    a.add_argument("--chart", action="store_true", help="the runs are B, B+S, B+S+K, B+S+K+Other in this order")
    a.add_argument("--allow-incomplete", action="store_true", help="chart non-COMPLETE runs, hatched and labelled")
    args = a.parse_args()
    sys.path.insert(0, str(HERE))
    from core import MongoStore
    store = MongoStore()
    summaries = [load_run(r, store) for r in args.runs]
    for s in summaries:
        out = OUT_DIR / s["run_id"]
        out.mkdir(parents=True, exist_ok=True)
        (out / "summary.json").write_text(json.dumps(s, indent=2) + "\n")
        print(json.dumps(s, indent=2))
        table = OUT_DIR / "summary.csv"
        print(f"{s['run_id']}: {s['status']}" + ("" if not s["problems"] else "  <- " + "; ".join(s["problems"])))
        cols = ["run_id", "config", "status", "accepted", "completed", "failed", "missing", "window_s", "completed_per_s",
                "e2e_p50_ms", "e2e_p95_ms", "e2e_p99_ms", "error_rate", "model_calls", "parse_cache_hit_rate"]
        new = not table.exists()
        with open(table, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
            if new:
                w.writeheader()
            w.writerow(s)
    if args.chart:
        ok = chart(summaries, OUT_DIR / "throughput.png", args.allow_incomplete)
        sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
