"""Guard rails and result parsing; live test explicitly opts into the isolated fixture."""
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from types import SimpleNamespace
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "services/user"), str(ROOT / "services/property"), str(ROOT / "scripts")]
from fastapi.testclient import TestClient
from test_read_services import CFG
from test_write_services import WriteSQLFixture
from import_user_property_seed import TABLE_COLUMNS, load_snapshot
from listings_core.models import Search
from search_perf.api import create_perf_app
from search_perf.dataset import DEFAULT_DB, INDEX, KIND, WORKLOAD, PerfRepository, bound_rows, canonical_row, expanded_tables, fingerprint, guard_database, metadata, prepare, repository, set_visibility, verify, visibility
from search_perf.runner import PLAN, command, explain, plan_tables, read_jtl, summarize, validate_url, run


class PerformanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _, cls.data = load_snapshot(ROOT / "data/seed/generated")

    def test_main_and_other_databases_rejected_before_connection(self):
        for database in ("airbnb", "airbnb_property_test", "mysql", "airbnb_search_perf;DROP", "airbnb_search_perf_bad-name", "airbnb_search_perf_"):
            with self.subTest(database=database):
                with self.assertRaises(ValueError): repository(database)
        self.assertEqual(guard_database(DEFAULT_DB), DEFAULT_DB)
        self.assertEqual(guard_database(DEFAULT_DB + "_20k"), DEFAULT_DB + "_20k")

    def test_metadata_does_not_query_an_unsafe_database(self):
        repo = Mock(); repo.settings.mysql_database = "airbnb"
        with self.assertRaises(ValueError): metadata(repo)
        repo.connection.assert_not_called()

    def test_dry_run_needs_no_docker_or_database(self):
        with patch("search_perf.dataset.docker_root") as docker, patch("search_perf.dataset.repository") as connect:
            result = prepare(copies=2)
        self.assertEqual(result["status"], "DRY_RUN_PASS")
        self.assertEqual(result["counts"]["properties"], 400)
        self.assertFalse(result["database_written"])
        docker.assert_not_called(); connect.assert_not_called()

    def test_replication_preserves_source_and_relationship_integrity(self):
        before = deepcopy(self.data)
        tables = expanded_tables(self.data, 3)
        self.assertEqual(self.data, before)
        pi = TABLE_COLUMNS["properties"].index("property_id")
        ids = {r[pi] for r in tables["properties"]}
        self.assertEqual(len(ids), 600)
        self.assertTrue(all(pid in ids for pid, _ in tables["property_amenities"]))
        self.assertTrue(all(row[1] in ids for row in tables["saved_properties"]))
        self.assertEqual(len(tables["property_amenities"]), 793*3)

    def test_invalid_replication_count_rejected(self):
        for copies in (0, -1, True, 101, 1.5):
            with self.assertRaises(ValueError): expanded_tables(self.data, copies)

    def test_every_seed_parameter_can_be_escaped_by_real_pymysql(self):
        import pymysql
        tables = expanded_tables(self.data, 2)
        before = deepcopy(tables)
        connection = pymysql.connect(defer_connect=True)
        connection.server_status = 0
        try:
            with connection.cursor() as cursor:
                for table, rows in tables.items():
                    parameters = bound_rows(table, rows)
                    sql = "INSERT INTO " + table + " VALUES (" + ",".join(["%s"]*len(TABLE_COLUMNS[table])) + ")"
                    for row in parameters:
                        self.assertIsInstance(cursor.mogrify(sql, row), str)
                    if table == "guests":
                        i = TABLE_COLUMNS[table].index("preferences")
                        self.assertEqual(json.loads(parameters[0][i]), rows[0][i])
            self.assertEqual(tables, before)
            self.assertEqual(fingerprint(tables), fingerprint({table: bound_rows(table, rows) for table, rows in tables.items()}))
        finally: connection.close()

    def test_fingerprint_ignores_row_order_but_detects_mutation(self):
        tables = expanded_tables(self.data, 1)
        digest = fingerprint(tables)
        self.assertEqual(digest, fingerprint({k:list(reversed(v)) for k,v in tables.items()}))
        bad = deepcopy(tables)
        row = list(bad["properties"][0]); row[TABLE_COLUMNS["properties"].index("nightly_price")] += 1
        bad["properties"][0] = tuple(row)
        self.assertNotEqual(digest, fingerprint(bad))

    def test_canonical_values_match_mysql_numeric_and_json_formats(self):
        tables = expanded_tables(self.data, 1)
        a = list(tables["guests"][0]); b = list(a)
        i = TABLE_COLUMNS["guests"].index("preferences")
        a[i], b[i] = '{"max_nightly_price":250.0}', '{"max_nightly_price":250}'
        self.assertEqual(canonical_row("guests", a), canonical_row("guests", b))
        a = list(tables["properties"][0]); b = list(a)
        i = TABLE_COLUMNS["properties"].index("nightly_price")
        b[i] = Decimal(str(a[i])).quantize(Decimal(".01"))
        self.assertEqual(canonical_row("properties", a), canonical_row("properties", b))

    def test_jmx_matches_workload_and_has_result_and_cache_assertion(self):
        tree = ET.parse(PLAN)
        raw = tree.find(".//HTTPSamplerProxy/elementProp/collectionProp/elementProp/stringProp[@name='Argument.value']").text
        self.assertEqual(json.loads(raw), WORKLOAD)
        script = tree.find(".//JSR223Assertion/stringProp[@name='script']").text
        self.assertIn("expected_sha", script)
        self.assertIn("x-search-cache: bypass", script)
        self.assertIn("prev.getResponseCode() != '200'", script)

    def test_percentiles_errors_and_throughput_are_calculated_from_jtl(self):
        samples = [{"timeStamp": str(1000+i*100), "elapsed": str(t), "success": "true", "responseCode": "200"} for i,t in enumerate((10,20,30,40))]
        result = summarize(samples)
        self.assertEqual((result["successful_latency_ms_mean"], result["successful_latency_ms_p95"], result["errors"]), (25,40,0))
        self.assertAlmostEqual(result["throughput_all_requests_rps"], 4/.34)
        samples[0]["success"] = "false"
        self.assertEqual(summarize(samples)["error_rate_percent"], 25)

    def test_empty_or_malformed_results_are_not_accepted(self):
        with self.assertRaises(ValueError): summarize([])
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "bad.jtl"; path.write_text("status\n200\n")
            with self.assertRaises(ValueError): read_jtl(path)

    def test_all_failed_requests_have_no_fabricated_success_latency(self):
        result = summarize([{"timeStamp": "1000", "elapsed": "20", "success": "false", "responseCode": "500"}])
        self.assertIsNone(result["successful_latency_ms_mean"])
        self.assertEqual(result["errors"], 1)

    def test_jmeter_command_uses_non_gui_and_separate_raw_artifacts(self):
        args = command("jmeter", Path('/tmp/case with spaces'), "127.0.0.1", 8014, 10, 20, 1, "a"*64, True)
        self.assertIn("-n", args)
        self.assertIn("-Jexpected_sha=" + "a"*64, args)
        self.assertIn("/tmp/case with spaces/results.jtl", args)
        self.assertIn("-e", args)

    def test_only_loopback_performance_urls_are_allowed(self):
        self.assertEqual(validate_url("http://127.0.0.1:8014").port, 8014)
        for url in ("https://example.com:8014", "http://127.0.0.1", "http://user:pass@127.0.0.1:8014", "http://127.0.0.1:8014/properties/search"):
            with self.assertRaises(ValueError): validate_url(url)

    def test_explain_summary_distinguishes_possible_from_selected_index(self):
        tables = plan_tables({"nested_loop": [{"table": {"table_name":"p", "possible_keys":[INDEX], "key":"PRIMARY", "access_type":"index"}}]})
        self.assertEqual(tables[0]["key"], "PRIMARY")

    def test_perf_api_blocks_mutation_and_exposes_only_fixture_info(self):
        repo = WriteSQLFixture(); repo.settings = replace(CFG, mysql_database=DEFAULT_DB)
        try:
            with patch("search_perf.api.metadata", return_value={"kind":KIND, "database":DEFAULT_DB}):
                app = create_perf_app(repo)
            with TestClient(app) as client:
                self.assertEqual(client.post("/properties/create", json={}).status_code, 403)
                self.assertEqual(client.post("/guests/create", json={}).status_code, 403)
                info = client.get("/internal/perf/info").json()
                self.assertTrue(info["read_only_api"])
                self.assertFalse(info["cache_enabled"])
                r = client.post("/properties/search", json=WORKLOAD)
                self.assertEqual(r.status_code, 200)
                self.assertEqual(r.headers["x-search-cache"], "BYPASS")
        finally: repo.db.close()

    def test_runner_restores_original_index_and_retains_failed_report(self):
        info = {"kind": KIND, "database": DEFAULT_DB, "copies": 1, "counts": {"properties": 200}}
        repo = Mock(); repo.settings.mysql_database = DEFAULT_DB
        client = Mock()
        client.get.return_value.json.return_value = {"kind": KIND, "database": DEFAULT_DB, "dataset": info,
                                                    "cache_enabled": False, "read_only_api": True, "use_invisible_indexes": False}
        client.post.return_value.content = b'{"total":1}'
        client.post.return_value.headers = {"x-search-cache": "BYPASS"}
        client.post.return_value.json.return_value = {"total": 1}
        context = Mock(); context.__enter__ = Mock(return_value=client); context.__exit__ = Mock(return_value=False)
        with tempfile.TemporaryDirectory() as d, patch("builtins.print"), \
             patch("search_perf.runner.httpx.Client", return_value=context), \
             patch("search_perf.runner.shutil.which", return_value="/fake/jmeter"), \
             patch("search_perf.runner.verify", return_value=info), \
             patch("search_perf.runner.visibility", return_value=False), \
             patch("search_perf.runner.set_visibility") as change, \
             patch("search_perf.runner.explain", return_value={"search_index_used": True}), \
             patch("search_perf.runner.platform.platform", return_value="test-platform"), \
             patch("search_perf.runner.subprocess.check_output", return_value="test-head"), \
             patch("search_perf.runner.subprocess.run", side_effect=[SimpleNamespace(returncode=0,stdout="JMeter",stderr=""), RuntimeError("injected child failure")]):
            with self.assertRaises(RuntimeError): run(repo, "http://127.0.0.1:8014", threads=(1,), loops=1, rounds=1, output_root=d)
            self.assertEqual(change.call_args_list[-1].args, (repo, False))
            saved = json.loads(next(Path(d).glob("*/summary.json")).read_text())
            self.assertEqual(saved["status"], "FAILED")
            self.assertTrue(saved["index_restored"])


@unittest.skipUnless(os.getenv("LISTINGS_SEARCH_PERF_TEST") == "1", "Set LISTINGS_SEARCH_PERF_TEST=1 after dedicated performance DB preparation")
class LivePerformanceTests(unittest.TestCase):
    def test_isolated_index_visibility_keeps_results_identical(self):
        repo = repository(os.getenv("SEARCH_PERF_DATABASE", DEFAULT_DB))
        verify(repo)
        original = visibility(repo)
        try:
            set_visibility(repo, True)
            first = repo.search(Search(**WORKLOAD))
            set_visibility(repo, False)
            second = repo.search(Search(**WORKLOAD))
            self.assertEqual(first, second)
            self.assertFalse(explain(repo)["search_index_used"])
        finally: set_visibility(repo, original)
