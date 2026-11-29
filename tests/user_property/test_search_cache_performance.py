"""The cache harness must prove result equality and real cache modes, not just HTTP 200."""
from contextlib import ExitStack
from dataclasses import replace
import csv
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'services/user'), str(ROOT / 'services/property'), str(ROOT / 'scripts')]
import httpx
from fastapi.testclient import TestClient
from test_read_services import CFG, SQLFixtureRepository
from test_search_cache import MemoryRedis
from listings_core.search_cache import SearchCache
from search_perf.api import create_perf_app
from search_perf.cache_runner import PLAN, cache_summary, check_remote, run_cache
from search_perf.dataset import DEFAULT_DB, KIND, WORKLOAD

INFO = {'kind': KIND, 'database': DEFAULT_DB, 'copies': 25,
        'counts': {'guests': 120, 'hosts': 60, 'properties': 5000, 'amenities': 5,
                   'property_amenities': 19825, 'saved_properties': 360}}


def remote(enabled):
    return {'kind': KIND, 'database': DEFAULT_DB, 'dataset': INFO,
            'cache_enabled': enabled, 'read_only_api': True, 'use_invisible_indexes': False,
            'cache_stats': {'redis_available': enabled}}


class CachePerformanceTests(unittest.TestCase):
    def test_readonly_api_uses_real_search_cache_and_reports_actual_mode(self):
        repo = SQLFixtureRepository()
        repo.settings = replace(CFG, mysql_database=DEFAULT_DB, cache_enabled=True, cache_ttl_s=300)
        cache = SearchCache(repo.settings, client=MemoryRedis())
        try:
            with patch('search_perf.api.metadata', return_value=INFO):
                app = create_perf_app(repo, search_cache=cache)
            with TestClient(app) as client:
                first = client.post('/properties/search', json=WORKLOAD)
                second = client.post('/properties/search', json=WORKLOAD)
                self.assertEqual(first.headers['x-search-cache'], 'MISS')
                self.assertEqual(second.headers['x-search-cache'], 'HIT')
                self.assertEqual(first.json(), second.json())
                info = client.get('/internal/perf/info').json()
                self.assertTrue(info['cache_enabled'])
                self.assertTrue(info['cache_stats']['redis_available'])
                self.assertEqual(info['cache_ttl_s'], 300)
                self.assertEqual(client.post('/properties/update', json={}).status_code, 403)
        finally:
            repo.db.close()

    def test_wrong_mode_database_fixture_or_redis_rejected(self):
        check_remote(remote(True), INFO, True)
        for changed in ({'cache_enabled': False}, {'database': 'airbnb'}, {'dataset': {}},
                        {'cache_stats': {'redis_available': False}}, {'read_only_api': False}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                check_remote({**remote(True), **changed}, INFO, True)

    def test_fallback_missing_bypass_and_zero_hits_not_accepted_as_cache_on(self):
        for outcome in ('FALLBACK', 'RACE', 'MISSING', 'BYPASS', 'MISS'):
            with self.subTest(outcome=outcome), self.assertRaises(ValueError):
                cache_summary([{'cacheOutcome': outcome}], True)
        self.assertEqual(cache_summary([{'cacheOutcome': 'HIT'}, {'cacheOutcome': 'MISS'}], True)['cache_hit_rate'], .5)
        self.assertEqual(cache_summary([{'cacheOutcome': 'BYPASS'}], False)['cache_outcomes'], {'BYPASS': 1})

    def test_plan_records_actual_cache_header_and_checks_identity(self):
        tree = ET.parse(PLAN)
        script = tree.find(".//JSR223Assertion/stringProp[@name='script']").text
        self.assertIn("vars.put('cacheOutcome', outcome)", script)
        self.assertIn("props.getProperty('expected_cache'", script)
        self.assertIn("actual != expected", script)
        self.assertIn('CyclicBarrier', PLAN.read_text())
        raw = tree.find(".//HTTPSamplerProxy/elementProp/collectionProp/elementProp/stringProp[@name='Argument.value']").text
        self.assertEqual(json.loads(raw), WORKLOAD)

    def exercise_runner(self, folder, *, bad_digest=False, fallback=False, child_failure=False):
        api_client = httpx.Client
        def transport(request):
            enabled = request.url.port == 8015
            if request.url.path == '/internal/perf/info':
                return httpx.Response(200, json=remote(enabled))
            data = {'items': [{'property_id': 'p'}], 'total': 1}
            if enabled: data = dict(reversed(list(data.items())))
            if bad_digest and enabled: data['total'] = 2
            return httpx.Response(200, json=data, headers={'X-Search-Cache': 'HIT' if enabled else 'BYPASS'})
        def child(args, **kwargs):
            if '--version' in args:
                return SimpleNamespace(returncode=0, stdout='JMeter mock', stderr='')
            if child_failure: raise RuntimeError('child failed')
            path = Path(args[args.index('-l')+1])
            enabled = '-Jexpected_cache=HIT,MISS' in args
            count = next(int(arg.split('=')[1]) for arg in args if arg.startswith('-Jthreads='))
            count *= next(int(arg.split('=')[1]) for arg in args if arg.startswith('-Jloops='))
            with path.open('w', newline='') as handle:
                writer = csv.DictWriter(handle, fieldnames=['timeStamp', 'elapsed', 'success', 'responseCode', 'cacheOutcome', 'allThreads'])
                writer.writeheader()
                for i in range(count):
                    writer.writerow({'timeStamp': 1000+i, 'elapsed': 10, 'success': 'true', 'responseCode': '200',
                                     'allThreads': 100, 'cacheOutcome': ('FALLBACK' if fallback else 'HIT') if enabled else 'BYPASS'})
            return SimpleNamespace(returncode=0)
        repo = SimpleNamespace(settings=replace(CFG, mysql_database=DEFAULT_DB))
        with ExitStack() as stack:
            stack.enter_context(patch('search_perf.cache_runner.httpx.Client', side_effect=lambda **kwargs: api_client(transport=httpx.MockTransport(transport), **kwargs)))
            stack.enter_context(patch('search_perf.cache_runner.verify', return_value=INFO))
            stack.enter_context(patch('search_perf.cache_runner.visibility', return_value=True))
            stack.enter_context(patch('search_perf.cache_runner.explain', return_value={'search_index_used': True}))
            stack.enter_context(patch('search_perf.cache_runner.shutil.which', return_value='/fake/jmeter'))
            stack.enter_context(patch('search_perf.cache_runner.platform.platform', return_value='test-platform'))
            stack.enter_context(patch('search_perf.cache_runner.subprocess.check_output', return_value='test'))
            stack.enter_context(patch('search_perf.cache_runner.subprocess.run', side_effect=child))
            stack.enter_context(patch('builtins.print'))
            return run_cache(repo, 'http://127.0.0.1:8014', 'http://127.0.0.1:8015',
                             threads=100, loops=2, rounds=2, output_root=folder)

    def test_paired_runner_100_threads_keeps_raw_counts_order_and_row_total(self):
        with tempfile.TemporaryDirectory() as folder:
            output = self.exercise_runner(folder)
            report = json.loads((output / 'summary.json').read_text())
            self.assertEqual(report['status'], 'MEASURED')
            self.assertEqual([c['mode'] for c in report['cases']], ['cache_off', 'cache_on', 'cache_on', 'cache_off'])
            self.assertEqual(sum(c['samples'] for c in report['cases']), 800)
            self.assertTrue(report['fixture_unchanged'])
            self.assertIn('25,370', (output / 'README.md').read_text())
            self.assertNotIn(b'\r\n', (output / 'summary.csv').read_bytes())
            for path in output.glob('*/command.json'):
                args = json.loads(path.read_text())
                self.assertIn('-Jthreads=100', args)
                self.assertIn('-Jsample_variables=cacheOutcome', args)

    def test_mismatched_results_cache_fallback_and_child_failure_leave_failed_report(self):
        for params in ({'bad_digest': True}, {'fallback': True}, {'child_failure': True}):
            with self.subTest(params=params), tempfile.TemporaryDirectory() as folder:
                with self.assertRaises((ValueError, RuntimeError)):
                    self.exercise_runner(folder, **params)
                report = json.loads(next(Path(folder).glob('*/summary.json')).read_text())
                self.assertEqual(report['status'], 'FAILED')
                self.assertNotIn('fixture_unchanged', report)
