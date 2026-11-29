import csv
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time
from urllib.parse import urlsplit
import uuid

import httpx
from listings_core.config import ROOT
from listings_core.models import Search
from listings_core.repository import criteria
from .dataset import KIND, INDEX, WORKLOAD, metadata, set_visibility, verify, visibility

PLAN = ROOT / "benchmarks/search/search_index.jmx"


def validate_url(url):
    p = urlsplit(url)
    if p.scheme != "http" or p.hostname not in {"127.0.0.1", "localhost"} or p.username or p.password or p.path not in {"", "/"} or p.query or p.fragment:
        raise ValueError("Use an explicit loopback HTTP performance-service URL without credentials/path/query")
    if p.port is None or not 1024 <= p.port <= 65535: raise ValueError("An unprivileged explicit performance port is required")
    return p


def plan_tables(node):
    rows = []
    if isinstance(node, dict):
        if "table_name" in node:
            rows.append({k: node.get(k) for k in ("table_name", "access_type", "possible_keys", "key", "rows_examined_per_scan")})
        for value in node.values(): rows.extend(plan_tables(value))
    elif isinstance(node, list):
        for value in node: rows.extend(plan_tables(value))
    return rows


def explain(repo):
    where, args = criteria(Search(**WORKLOAD))
    sql = "SELECT p.* FROM properties p WHERE " + where + " ORDER BY p.property_id"
    with repo.connection() as conn, conn.cursor() as cursor:
        cursor.execute("EXPLAIN FORMAT=JSON " + sql, args)
        plan = json.loads(next(iter(cursor.fetchone().values())))
        cursor.execute("SELECT VERSION() AS version,@@session.optimizer_switch AS optimizer_switch")
        engine = cursor.fetchone()
    tables = plan_tables(plan)
    return {"sql": sql, "parameters": args, "mysql": engine, "plan": plan, "tables": tables,
            "search_index_used": any(t["table_name"] == "p" and t["key"] == INDEX for t in tables)}


def summarize(samples):
    if not samples: raise ValueError("No JMeter samples found")
    failures = [r for r in samples if r["success"].lower() != "true" or r["responseCode"] != "200"]
    good = sorted(float(r["elapsed"]) for r in samples if r["success"].lower() == "true" and r["responseCode"] == "200")
    span = (max(int(r["timeStamp"]) + float(r["elapsed"]) for r in samples) - min(int(r["timeStamp"]) for r in samples)) / 1000
    if span <= 0: raise ValueError("JMeter measurement window is zero")
    def pct(q): return good[math.ceil(q*len(good))-1] if good else None
    return {"samples": len(samples), "errors": len(failures), "error_rate_percent": 100*len(failures)/len(samples),
            "successful_latency_ms_mean": sum(good)/len(good) if good else None,
            "successful_latency_ms_p50": pct(.50), "successful_latency_ms_p95": pct(.95), "successful_latency_ms_p99": pct(.99),
            "measured_window_s": span, "throughput_all_requests_rps": len(samples)/span,
            "failure_examples": [{k:r.get(k) for k in ("timeStamp", "responseCode", "failureMessage")} for r in failures[:5]]}


def read_jtl(path):
    with Path(path).open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not {"timeStamp", "elapsed", "success", "responseCode"} <= set(reader.fieldnames or []):
            raise ValueError("JMeter output is missing required CSV fields")
        rows = list(reader)
    summarize(rows)  # validate nonempty timing information before accepting results
    return rows


def command(binary, directory, host, port, threads, loops, ramp, expected_sha, html):
    args = [binary, "-n", "-t", str(PLAN), "-l", str(directory / "results.jtl"), "-j", str(directory / "jmeter.log"),
            f"-Jhost={host}", f"-Jport={port}", f"-Jthreads={threads}", f"-Jloops={loops}", f"-Jramp={ramp}",
            "-Jexpected_sha=" + expected_sha, "-Jhttpclient4.retrycount=0",
            "-Jjmeter.save.saveservice.output_format=csv", "-Jjmeter.save.saveservice.print_field_names=true",
            "-Jjmeter.save.saveservice.timestamp_format=ms", "-Jjmeter.save.saveservice.assertion_results_failure_message=true",
            "-Jjmeter.save.saveservice.response_data=false", "-Jjmeter.save.saveservice.samplerData=false"]
    if html: args += ["-e", "-o", str(directory / "html")]
    return args


def write_report(output, report):
    (output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    columns = ["mode", "threads", "round", "samples", "errors", "error_rate_percent", "successful_latency_ms_mean",
               "successful_latency_ms_p50", "successful_latency_ms_p95", "successful_latency_ms_p99", "throughput_all_requests_rps", "search_index_used"]
    with (output / "summary.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns, lineterminator="\n"); writer.writeheader()
        for case in report["cases"]: writer.writerow({k:case.get(k) for k in columns})
    lines = ["# Isolated Property search JMeter results", "", "Status: " + report["status"], "",
             f"Synthetic properties: {report['dataset']['counts']['properties']}; copies: {report['dataset']['copies']}.",
             "Cache disabled. Undated public HTTP search, including validation, SQL/filtering, hydration, sorting and pagination.",
             "Booking, Kafka delivery, Redis and authentication latency are excluded. This is not the fixed 200-property evaluation pool.", "",
             "Only idx_properties_search_city_price is toggled visible/invisible; other indexes stay unchanged.",
             "Index-on makes the index available but does not FORCE its use. EXPLAIN files show actual optimizer choices.",
             "Throughput uses the first-sample start to last-sample end window, including ramp-up; JVM startup/HTML generation are excluded.",
             "Latency percentiles use successful samples; errors and incomplete runs remain explicit. Warm-up samples are separate.", "",
             "| Mode | Threads | Round | Samples | Errors | Mean ms | p95 ms | p99 ms | Requests/s | Search index used |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|"]
    for c in report["cases"]:
        def fmt(k): return "n/a" if c[k] is None else f"{c[k]:.3f}"
        lines.append(f"| {c['mode']} | {c['threads']} | {c['round']} | {c['samples']} | {c['errors']} | {fmt('successful_latency_ms_mean')} | {fmt('successful_latency_ms_p95')} | {fmt('successful_latency_ms_p99')} | {fmt('throughput_all_requests_rps')} | {c['search_index_used']} |")
    lines += ["", "Keep raw JTL, EXPLAIN, runtime metadata and workload alongside this summary. Report the observed result even if index-on is slower or uses another plan.",
              "These are local measurements on derived synthetic data; they do not establish production capacity or statistical significance.", ""]
    (output / "README.md").write_text("\n".join(lines))


def run(repo, url, *, threads=(1, 10, 25, 50), loops=20, rounds=2, ramp=1, binary="jmeter", output_root=None, html=False):
    endpoint = validate_url(url)
    if not threads or len(set(threads)) != len(threads) or any(type(t) is not int or not 1 <= t <= 100 for t in threads):
        raise ValueError("Use distinct thread counts from 1 to 100")
    if not 1 <= loops <= 1000 or not 1 <= rounds <= 5 or not 0 <= ramp <= 30:
        raise ValueError("Use loops 1-1000, rounds 1-5 and ramp 0-30 seconds")
    executable = shutil.which(binary)
    if not executable: raise ValueError("JMeter executable was not found")
    info = verify(repo)
    with httpx.Client(base_url=url.rstrip('/'), timeout=30, follow_redirects=False) as client:
        response = client.get("/internal/perf/info"); response.raise_for_status()
        remote = response.json()
        if remote.get("kind") != KIND or remote.get("database") != repo.settings.mysql_database or remote.get("dataset") != info or remote.get("cache_enabled") is not False or remote.get("read_only_api") is not True or remote.get("use_invisible_indexes") is not False:
            raise ValueError("URL is not the matching isolated cache-disabled performance API")
        original_visibility = visibility(repo)
        root = Path(output_root) if output_root else ROOT / "reports/perf/property"
        output = (root / ("jmeter_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6])).resolve()
        output.mkdir(parents=True, exist_ok=False)
        version = subprocess.run([executable, "--version"], capture_output=True, text=True, timeout=30)
        (output / "jmeter-version.txt").write_text(version.stdout + version.stderr)
        if version.returncode: raise RuntimeError("JMeter version check failed; inspect jmeter-version.txt")
        try:
            commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
            dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip())
        except (subprocess.CalledProcessError, FileNotFoundError): commit, dirty = "unavailable", None
        harness = hashlib.sha256()
        sources = sorted((ROOT / "services/property/search_perf").glob("*.py")) + [ROOT / "services/property/scripts" / n for n in
                   ("_search_perf_bootstrap.py", "prepare_search_perf.py", "search_perf_api.py", "run_search_jmeter.py")]
        for source in sources:
            harness.update(str(source.relative_to(ROOT)).encode() + b"\0" + source.read_bytes())
        report = {"status": "RUNNING", "generated_at": datetime.now(timezone.utc).isoformat(), "git_head": commit,
                  "git_working_tree_dirty": dirty, "harness_sha256": harness.hexdigest(),
                  "machine": {"platform": platform.platform(), "python": platform.python_version(), "logical_cpus": os.cpu_count()},
                  "dataset": info, "workload": WORKLOAD, "loops_per_thread": loops, "rounds": rounds,
                  "ramp_seconds": ramp, "warmup_per_case": 10, "toggled_index": INDEX, "original_index_visible": original_visibility,
                  "plan_sha256": hashlib.sha256(PLAN.read_bytes()).hexdigest(), "cases": []}
        expected_sha = None
        try:
            for round_no in range(1, rounds+1):
                for level_no, concurrency in enumerate(threads):
                    modes = [True, False] if (round_no + level_no) % 2 else [False, True]
                    for visible in modes:
                        mode = "index_on" if visible else "index_off"
                        directory = output / f"{mode}_c{concurrency}_r{round_no}"
                        directory.mkdir()
                        print(json.dumps({"status": "RUNNING", "mode": mode, "threads": concurrency, "round": round_no}), flush=True)
                        set_visibility(repo, visible)
                        plan = explain(repo)
                        (directory / "explain.json").write_text(json.dumps(plan, indent=2) + "\n")
                        if not visible and plan["search_index_used"]: raise ValueError("Invisible index was still selected")
                        for _ in range(10):
                            r = client.post("/properties/search", json=WORKLOAD); r.raise_for_status()
                            if r.headers.get("x-search-cache") != "BYPASS": raise ValueError("Cache must stay disabled")
                            digest = hashlib.sha256(r.content).hexdigest()
                            if expected_sha is None: expected_sha = digest
                            if expected_sha != digest: raise ValueError("Index modes returned different response bytes")
                        (directory / "warmup.json").write_text(json.dumps({"requests": 10, "response_sha256": expected_sha, "total_matches": r.json()["total"]}, indent=2) + "\n")
                        args = command(executable, directory, endpoint.hostname, endpoint.port, concurrency, loops, ramp, expected_sha, html)
                        (directory / "command.json").write_text(json.dumps(args, indent=2) + "\n")
                        with (directory / "stdout.log").open("w") as log:
                            completed = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, timeout=600, cwd=ROOT)
                        if completed.returncode: raise RuntimeError("JMeter failed; inspect " + str(directory / "stdout.log"))
                        samples = read_jtl(directory / "results.jtl")
                        case = {"mode": mode, "threads": concurrency, "round": round_no, "expected_samples": concurrency*loops,
                                "search_index_used": plan["search_index_used"], **summarize(samples)}
                        report["cases"].append(case)
                        report["status"] = "IN_PROGRESS"
                        write_report(output, report)
                        print(json.dumps(case), flush=True)
                        if case["samples"] != case["expected_samples"] or case["errors"]:
                            raise ValueError("Incomplete or failed samples; raw evidence retained, not accepted as a clean measurement")
            verify(repo, info)
            report["status"] = "MEASURED"
        except BaseException as exc:
            report["status"], report["failure_type"] = "FAILED", type(exc).__name__
            raise
        finally:
            try:
                set_visibility(repo, original_visibility)
                report["index_restored"] = True
            finally:
                report.setdefault("index_restored", False)
                write_report(output, report)
                print(json.dumps({"status": report["status"], "output": str(output), "index_restored": report["index_restored"]}), flush=True)
    return output
