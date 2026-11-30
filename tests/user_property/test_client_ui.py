"""Access boundaries of the browser relay and authenticated personal listing endpoints."""
import importlib.util
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'services/user'), str(ROOT / 'services/property')]
import httpx
from fastapi.testclient import TestClient
from test_read_services import CFG, token
from test_profile_saved import ProfileSQLFixture, ProfileDependencies
from property_api.app import create_app

spec = importlib.util.spec_from_file_location('roam_client_server', ROOT / 'frontend/user-property/server.py')
server = importlib.util.module_from_spec(spec); spec.loader.exec_module(server)


class PersonalListingTests(unittest.TestCase):
    def setUp(self):
        self.repo = ProfileSQLFixture()
        self.client = TestClient(create_app(CFG, self.repo, write_dependencies=ProfileDependencies()))

    def tearDown(self):
        self.client.close(); self.repo.db.close()

    def test_mine_uses_authenticated_owner_including_drafts(self):
        r = self.client.get('/properties/mine', headers=token('host-501', 'host'))
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()['items'])
        self.assertTrue(all(p['host_id'] == 'host-501' for p in r.json()['items']))
        self.assertEqual(self.client.get('/properties/mine', headers=token('guest-1001', 'guest')).status_code, 403)
        self.assertEqual(self.client.get('/properties/mine').status_code, 401)
        self.assertEqual(self.client.get('/properties/mine', headers=token('host-nonexistent', 'host')).status_code, 404)

    def test_saved_uses_jwt_guest_and_excludes_nonactive(self):
        expected = {r['property_id'] for r in self.repo.db.execute("SELECT s.property_id FROM saved_properties s JOIN properties p ON p.property_id=s.property_id WHERE s.guest_id='guest-1001' AND p.status='active'")}
        r = self.client.get('/properties/saved', headers=token('guest-1001', 'guest'))
        self.assertEqual(r.status_code, 200)
        self.assertEqual({p['property_id'] for p in r.json()['items']}, expected)
        self.assertEqual(self.client.get('/properties/saved', headers=token('host-501', 'host')).status_code, 403)
        self.repo.db.execute("UPDATE guests SET deleted_datetime='2026-11-29' WHERE guest_id='guest-1001'")
        self.repo.db.commit()
        self.assertEqual(self.client.get('/properties/saved', headers=token('guest-1001', 'guest')).status_code, 404)


class ClientRelayTests(unittest.TestCase):
    def test_allowlist_preserves_auth_idempotency_error_and_trace(self):
        observed = []
        def handle(request):
            observed.append(request)
            return httpx.Response(409, json={'error': {'code': 'VERSION_CONFLICT', 'message': 'Reload the listing.'}}, headers={'X-Trace-Id': 'tr-test'})
        with TestClient(server.create_app(transport=httpx.MockTransport(handle))) as client:
            r = client.post('/api/property/properties/update', json={'property_id': 'p'}, headers={'Authorization': 'Bearer guest-test', 'Idempotency-Key': 'idem-test'})
            self.assertEqual(r.status_code, 409)
            self.assertEqual(r.json()['error']['code'], 'VERSION_CONFLICT')
            self.assertEqual(r.headers['x-trace-id'], 'tr-test')
            self.assertEqual(observed[0].headers['authorization'], 'Bearer guest-test')
            self.assertEqual(observed[0].headers['idempotency-key'], 'idem-test')
            self.assertNotIn('location', r.headers)
            for route in ('/api/property/internal/properties/candidates', '/api/user/internal/guests/guest-1001', '/api/unknown/ready'):
                self.assertEqual(client.get(route).status_code, 404)
            self.assertEqual(len(observed), 1)

    def test_foreign_origin_and_host_rejected_without_upstream_call(self):
        def handle(request): raise AssertionError('Should not be forwarded')
        with TestClient(server.create_app(transport=httpx.MockTransport(handle))) as client:
            self.assertEqual(client.post('/api/property/properties/create', json={}, headers={'Origin': 'https://evil.example'}).status_code, 403)
            self.assertEqual(client.get('/', headers={'Host': 'evil.example'}).status_code, 403)
            self.assertEqual(client.post('/api/property/properties/create', content='x'*65537).status_code, 413)

    def test_outage_is_visible_and_page_is_offline_ready(self):
        def handle(request): raise httpx.ConnectError('secret host details', request=request)
        with TestClient(server.create_app(transport=httpx.MockTransport(handle))) as client:
            r = client.post('/api/property/properties/search', json={})
            self.assertEqual(r.status_code, 503)
            self.assertNotIn('secret', r.text)
            index = client.get('/')
            self.assertEqual(index.status_code, 200)
            self.assertIn('/assets/app.js', index.text)
            self.assertEqual(index.headers['cache-control'], 'no-store')
            self.assertEqual(client.get('/assets/app.js').status_code, 200)
            self.assertEqual(client.get('/assets/app.css').status_code, 200)

    def test_remote_upstreams_are_refused(self):
        for value in ('https://example.com', 'http://example.com:8001', 'http://localhost:8001/private'):
            with self.assertRaises(ValueError): server.local_url(value)
