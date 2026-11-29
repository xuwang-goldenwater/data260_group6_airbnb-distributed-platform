"""Paired warm search-cache measurements, not semantic-cache/Kafka ablations."""
from collections import Counter
from datetime import datetime, timezone
import base64
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import uuid

import httpx
from listings_core.config import ROOT
from .dataset import KIND, INDEX, WORKLOAD, guard_database, verify, visibility
from .runner import command, explain, read_jtl, summarize, validate_url

PLAN = ROOT / 'benchmarks/search/search_cache.jmx'


def check_remote(remote, info, enabled):
    if (remote.get('kind') != KIND or remote.get('database') != info['database'] or
            remote.get('dataset') != info or remote.get('cache_enabled') is not enabled or
            remote.get('read_only_api') is not True or remote.get('use_invisible_indexes') is not False):
        raise ValueError('API must use the same isolated fixture and requested cache mode')
    if enabled and remote.get('cache_stats', {}).get('redis_available') is not True:
        raise ValueError('Cache ON requires reachable Redis; fallback is not a cache trial')


def cache_summary(rows, enabled):
    counts = Counter(row.get('cacheOutcome', 'MISSING') for row in rows)
    allowed = {'HIT', 'MISS'} if enabled else {'BYPASS'}
    if set(counts) - allowed:
        raise ValueError('Unexpected cache outcomes: ' + json.dumps(dict(counts)))
    if enabled and not counts['HIT']:
        raise ValueError('Cache ON measured no hits')
    return {'cache_outcomes': dict(counts), 'cache_hit_rate': counts['HIT']/len(rows)}


def save(output, report):
    (output / 'summary.json').write_text(json.dumps(report, indent=2) + '\n')
    fields = ['mode', 'threads', 'round', 'samples', 'peak_active_threads', 'errors', 'error_rate_percent',
              'successful_latency_ms_mean', 'successful_latency_ms_p50', 'successful_latency_ms_p95',
              'successful_latency_ms_p99', 'throughput_all_requests_rps', 'cache_hit_rate']
    with (output / 'summary.csv').open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator='\n')
        writer.writeheader()
        for case in report['cases']:
            writer.writerow({key: case.get(key) for key in fields})
    counts = report['dataset']['counts']
    lines = ['# 100-thread Property search cache comparison', '', 'Status: ' + report['status'], '',
             f"Fixture data rows: {sum(counts.values()):,} (metadata table excluded).", '',
             '| Table | Rows |', '|---|---:|']
    lines.extend(f'| {name} | {count:,} |' for name, count in counts.items())
    lines += ['', 'The default fixture has 200 source properties replicated 25 times = 5,000 properties total,',
              'not 5,000 times 25. Replicated synthetic fixtures are not independent random listings.',
              'The fixed 200-property AI quality benchmark remains unchanged.', '',
              'Same undated public search, fixture, visible search index, JSON results, loops and ramp for both modes.',
              'Only the application Redis search cache is switched OFF/ON. Each case has 10 warm-up requests',
              'excluded from measurements. ON is a warm repeated-query workload, not a general cache hit-rate estimate.',
              'Normal cache TTL is set to 300 seconds in these isolated API processes; measured MISSes are recorded.',
              'BYPASS/FALLBACK/RACE in the ON trial invalidates the comparison.', '',
              'JMeter uses the requested number of concurrent threads. Throughput counts completed search HTTP',
              'requests from first start to last completion, including ramp; JVM startup and the initial thread-start barrier are excluded.',
              'Latency percentiles describe successful requests; failures and missing samples are retained explicitly.',
              'Search index visibility is checked before/after; this runner never alters indexes or fixture rows.', '',
              '**Scope:** listing search result caching, not semantic caching, Kafka scaling or complete AI recommendation throughput.',
              'Kafka is not in this measured request path. Do not label these two cases B and B+S+K+Other.', '',
              '| Mode | Threads | Round | Samples | Errors | Mean ms | p95 ms | Requests/s | Cache outcomes |',
              '|---|---:|---:|---:|---:|---:|---:|---:|---|']
    for c in report['cases']:
        lines.append('| ' + ' | '.join(str(c.get(k)) for k in ('mode', 'threads', 'round', 'samples', 'errors',
                     'successful_latency_ms_mean', 'successful_latency_ms_p95', 'throughput_all_requests_rps', 'cache_outcomes')) + ' |')
    lines += ['', 'Keep JTL, command, warm-up, EXPLAIN and runtime files with this report. Report the observed result,',
              'including no benefit or a slowdown. These local measurements do not establish production capacity.', '']
    (output / 'README.md').write_text('\n'.join(lines))


def run_cache(repo, off_url, on_url, *, threads=100, loops=20, rounds=2, ramp=1,
              binary='jmeter', output_root=None):
    if type(threads) is not int or not 1 <= threads <= 100 or type(loops) is not int or not 1 <= loops <= 1000:
        raise ValueError('Use threads 1-100 and loops 1-1000')
    if type(rounds) is not int or not 1 <= rounds <= 5 or type(ramp) is not int or not 0 <= ramp <= 30:
        raise ValueError('Use rounds 1-5 and ramp 0-30')
    endpoints = {False: validate_url(off_url), True: validate_url(on_url)}
    if (endpoints[False].hostname, endpoints[False].port) == (endpoints[True].hostname, endpoints[True].port):
        raise ValueError('Use separate OFF and ON API processes')
    guard_database(repo.settings.mysql_database)
    executable = shutil.which(binary)
    if not executable:
        raise ValueError('JMeter executable was not found')
    info = verify(repo)
    if not visibility(repo):
        raise ValueError('Restore the isolated search index to visible before cache comparison')
    with httpx.Client(timeout=30, follow_redirects=False) as client:
        remotes = {}
        urls = {False: off_url.rstrip('/'), True: on_url.rstrip('/')}
        for enabled in (False, True):
            response = client.get(urls[enabled] + '/internal/perf/info'); response.raise_for_status()
            remotes[str(enabled)] = response.json()
            check_remote(response.json(), info, enabled)
        root = Path(output_root) if output_root else ROOT / 'reports/perf/property'
        output = (root / ('jmeter_cache_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:6])).resolve()
        output.mkdir(parents=True, exist_ok=False)
        report = {'status': 'RUNNING', 'dataset': info, 'workload': WORKLOAD,
                  'scope': 'warm listing search cache OFF/ON; no semantic cache or Kafka ablation',
                  'threads': threads, 'loops': loops, 'rounds': rounds, 'ramp_seconds': ramp,
                  'warmup_per_case': 10, 'api_info': remotes, 'cases': [],
                  'machine': {'platform': platform.platform(), 'python': platform.python_version(), 'logical_cpus': os.cpu_count()},
                  'plan_sha256': hashlib.sha256(PLAN.read_bytes()).hexdigest(),
                  'source_sha256': {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                                    for p in sorted((ROOT / 'services/property/search_perf').glob('*.py')) +
                                    sorted((ROOT / 'services/user/listings_core').glob('*.py')) +
                                    [ROOT / 'services/property/property_api/app.py']}}
        try:
            expected = None
            report['git_head'] = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
            report['git_working_tree_dirty'] = bool(subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT, text=True).strip())
            version = subprocess.run([executable, '--version'], capture_output=True, text=True, timeout=30)
            (output / 'jmeter-version.txt').write_text(version.stdout + version.stderr)
            if version.returncode: raise RuntimeError('JMeter version check failed')
            for round_no in range(1, rounds+1):
                for enabled in ((False, True) if round_no % 2 else (True, False)):
                    mode = 'cache_on' if enabled else 'cache_off'
                    directory = output / f'{mode}_c{threads}_r{round_no}'; directory.mkdir()
                    print(json.dumps({'status': 'RUNNING', 'mode': mode, 'threads': threads, 'round': round_no}), flush=True)
                    if not visibility(repo): raise ValueError('Search index visibility changed during comparison')
                    (directory / 'explain.json').write_text(json.dumps(explain(repo), indent=2) + '\n')
                    outcomes = Counter()
                    for _ in range(10):
                        response = client.post(urls[enabled] + '/properties/search', json=WORKLOAD)
                        response.raise_for_status()
                        outcome = response.headers.get('x-search-cache', 'MISSING')
                        if outcome not in ({'HIT', 'MISS'} if enabled else {'BYPASS'}):
                            raise ValueError('Warm-up returned unexpected cache status: ' + outcome)
                        outcomes[outcome] += 1
                        data = response.json()
                        if expected is None: expected = data
                        if expected != data: raise ValueError('OFF/ON returned different JSON results')
                        if not response.json().get('items') or response.json().get('total', 0) < 1:
                            raise ValueError('Search returned an empty result')
                    if enabled and not outcomes['HIT']: raise ValueError('Warm-up did not produce a Redis HIT')
                    (directory / 'warmup.json').write_text(json.dumps({'canonical_response_sha256': hashlib.sha256(json.dumps(expected, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
                         'requests': 10, 'cache_outcomes': dict(outcomes), 'total_matches': response.json()['total']}, indent=2) + '\n')
                    endpoint = endpoints[enabled]
                    args = command(executable, directory, endpoint.hostname, endpoint.port, threads, loops, ramp, hashlib.sha256(response.content).hexdigest(), False)
                    args[args.index('-t') + 1] = str(PLAN)
                    args += ['-Jexpected_cache=' + ('HIT,MISS' if enabled else 'BYPASS'), '-Jsample_variables=cacheOutcome',
                             '-Jexpected_json_b64=' + base64.b64encode(json.dumps(expected).encode()).decode()]
                    (directory / 'command.json').write_text(json.dumps(args, indent=2) + '\n')
                    with (directory / 'stdout.log').open('w') as log:
                        result = subprocess.run(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, timeout=1200)
                    if result.returncode: raise RuntimeError('JMeter failed; inspect retained logs')
                    rows = read_jtl(directory / 'results.jtl')
                    case = {'mode': mode, 'threads': threads, 'round': round_no,
                            'expected_samples': threads*loops,
                            'peak_active_threads': max(int(r.get('allThreads', 0)) for r in rows), **summarize(rows)}
                    report['cases'].append(case)
                    save(output, report)
                    case.update(cache_summary(rows, enabled))
                    print(json.dumps(case), flush=True)
                    if case['samples'] != threads*loops or case['errors'] or case['peak_active_threads'] < threads:
                        raise ValueError('Incomplete/failed JMeter samples; evidence retained')
            verify(repo, info)
            if not visibility(repo): raise ValueError('Index visibility changed')
            report.update(status='MEASURED', fixture_unchanged=True, search_index_visible=True)
        except BaseException as exc:
            report.update(status='FAILED', failure_type=type(exc).__name__)
            raise
        finally:
            save(output, report)
            print(json.dumps({'status': report['status'], 'output': str(output)}), flush=True)
    return output
