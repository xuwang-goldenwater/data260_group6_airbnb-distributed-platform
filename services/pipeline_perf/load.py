"""Load generator for the pipeline comparison (equivalent to pipeline.jmx; use either).

N threads start together and take requests from workload.tsv in a shared fixed order
(like a JMeter CSV Data Set in "all threads" mode). Each thread sends LOOPS requests.
For the Kafka configurations it then waits until every accepted request is finished.

  python services/pipeline_perf/load.py --url http://127.0.0.1:8020 --run-id B-1 --threads 100 --loops 2
"""
import argparse
import csv
import json
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT_DIR = HERE.parents[1] / "reports" / "perf" / "pipeline"


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--url", default="http://127.0.0.1:8020")
    a.add_argument("--run-id", required=True)
    a.add_argument("--threads", type=int, default=100)
    a.add_argument("--loops", type=int, default=2)
    a.add_argument("--timeout", type=float, default=1800)
    a.add_argument("--drain-timeout", type=float, default=1800)
    args = a.parse_args()
    try:
        with urllib.request.urlopen(f"{args.url}/perf/progress?run_id={args.run_id}", timeout=10) as r:
            if json.loads(r.read())["accepted"]:
                raise SystemExit(f"run id {args.run_id} already has stored requests; use a new --run-id")
    except urllib.error.URLError as e:
        raise SystemExit(f"API not reachable at {args.url}: {e}")
    cases = [line.rstrip("\n").split("\t", 1) for line in (HERE / "workload.tsv").read_text().splitlines()]
    nxt, lock, rows = [0], threading.Lock(), []
    barrier = threading.Barrier(args.threads)

    def take():
        with lock:
            case = cases[nxt[0] % len(cases)]
            nxt[0] += 1
            return case

    def run(thread):
        barrier.wait()
        for it in range(args.loops):
            cid, text_json = take()
            rid = uuid.uuid4().hex[:16]
            body = json.dumps({"request_id": rid, "text": json.loads(text_json)}).encode()
            req = urllib.request.Request(f"{args.url}/perf/search", data=body, method="POST",
                                         headers={"Content-Type": "application/json", "X-Run-Id": args.run_id})
            t0 = time.time()
            try:
                with urllib.request.urlopen(req, timeout=args.timeout) as r:
                    status = r.status
            except urllib.error.HTTPError as e:
                status = e.code
            except Exception:
                status = 0
            with lock:
                rows.append({"thread": thread, "iteration": it, "case_id": cid, "request_id": rid,
                             "status": status, "start": round(t0, 3), "elapsed_ms": round((time.time() - t0) * 1000, 1)})

    threads = [threading.Thread(target=run, args=(i,)) for i in range(args.threads)]
    t_start = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    print(f"sent {len(rows)} requests in {time.time() - t_start:.1f}s; statuses "
          f"{ {s: sum(r['status'] == s for r in rows) for s in sorted({r['status'] for r in rows})} }")
    out = OUT_DIR / args.run_id
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "client.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    if any(r["status"] == 202 for r in rows):                      # Kafka: wait for the queue to drain
        deadline = time.time() + args.drain_timeout
        while time.time() < deadline:
            try:                                      # a busy machine may answer slowly: keep waiting
                with urllib.request.urlopen(f"{args.url}/perf/progress?run_id={args.run_id}", timeout=60) as r:
                    p = json.loads(r.read())
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                print(f"  progress check failed ({e}); retrying", flush=True)
                time.sleep(10)
                continue
            print(f"  completed {p['completed']} failed {p['failed']} pending {p['pending']}", flush=True)
            if p["pending"] == 0:
                break
            time.sleep(10)
    print(f"client log: {out / 'client.csv'}\nnext: python services/pipeline_perf/report.py {args.run_id}")


if __name__ == "__main__":
    main()
