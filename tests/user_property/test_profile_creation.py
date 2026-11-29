"""Profile provisioning, identity continuity, constraints and transaction replay."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import os
import sqlite3
import unittest
import uuid

from fastapi.testclient import TestClient
from test_read_services import CFG, token
from test_profile_saved import ProfileSQLFixture, ProfileDependencies
from listings_core.config import Settings
from listings_core.http import Actor
from listings_core.profile_create import ProfileCreation
from listings_core.profile_models import GuestCreate, HostCreate
from listings_core.repository import MySQLRepository
from user_api.app import create_app


def guest_body(email="new-guest@example.com"):
    return {"first_name": "New", "last_name": "Guest", "email": email,
            "preferences": {"property_types": ["room"], "required_amenities": ["wifi"]}}


class CreationTests(unittest.TestCase):
    def setUp(self):
        self.repo = ProfileSQLFixture()
        self.repo.db.execute("CREATE UNIQUE INDEX guests_id_unique ON guests(guest_id)")
        self.repo.db.execute("CREATE UNIQUE INDEX hosts_id_unique ON hosts(host_id)")
        self.repo.db.commit()
        self.client = TestClient(create_app(CFG, self.repo, ProfileDependencies()))
        self.gid, self.hid = "guest-new-identity", "host-new-identity"

    def tearDown(self):
        self.client.close(); self.repo.db.close()

    def post(self, kind="guest", body=None, *, key=None, headers=None):
        return self.client.post("/" + kind + "s/create", json=body if body is not None else guest_body(),
                                headers={**(headers if headers is not None else token(self.gid, "guest")),
                                         "Idempotency-Key": key or str(uuid.uuid4())})

    def test_guest_creation_uses_subject_and_read_update_keep_same_identity(self):
        r = self.post()
        self.assertEqual(r.status_code, 201, r.text)
        self.assertEqual(r.json()["guest_id"], self.gid)
        self.assertEqual((r.json()["saved_properties_count"], r.json()["booking_count"]), (0, 0))
        self.assertNotIn("deleted_datetime", r.json())
        # SQLite stores the fixture timestamp as text; native MySQL UTC
        # serialization is checked in the opt-in integration test below.
        self.assertTrue(r.json()["profile_created_datetime"])
        get = self.client.post("/guests/get", json={"guest_id": self.gid}, headers=token(self.gid))
        self.assertEqual(get.json(), r.json())
        update = self.client.post("/guests/update", json={"guest_id": self.gid, "first_name": "Changed"},
                                  headers={**token(self.gid), "Idempotency-Key": str(uuid.uuid4())})
        self.assertEqual(update.status_code, 200)

    def test_host_creation_defaults_and_own_read(self):
        headers = token(self.hid, "host")
        r = self.post("host", {"name": "New Host", "email": "new-host@example.com"}, headers=headers)
        self.assertEqual(r.status_code, 201, r.text)
        data = r.json()
        self.assertEqual(data["host_id"], self.hid)
        self.assertEqual((data["verification_status"], data["access_level"], data["response_rate"]), ("pending", "host", 0))
        self.assertIsNone(data["response_time"])
        self.assertEqual(len(data["host_since"]), 10)
        self.assertEqual(self.client.post("/hosts/get", json={"host_id": self.hid}, headers=headers).json(), data)

    def test_same_key_replays_original_and_different_payload_conflicts(self):
        key = str(uuid.uuid4())
        first = self.post(key=key)
        replay = self.post(key=key)
        self.assertEqual(replay.status_code, 200)
        self.assertEqual(replay.headers["idempotent-replay"], "true")
        self.assertEqual(first.json(), replay.json())
        conflict = self.post(body={**guest_body(), "first_name": "Other"}, key=key)
        self.assertEqual(conflict.status_code, 409)

    def test_new_key_cannot_recreate_existing_or_soft_deleted_identity(self):
        self.post()
        self.assertEqual(self.post().json()["error"]["code"], "PROFILE_ALREADY_EXISTS")
        self.repo.db.execute("UPDATE guests SET deleted_datetime='2026-11-28 00:00:00' WHERE guest_id=?", (self.gid,))
        self.repo.db.commit()
        r = self.post(body=guest_body("different@example.com"))
        self.assertEqual(r.status_code, 409)
        self.assertIsNone(self.repo.guest(self.gid))

    def test_duplicate_email_does_not_leave_identity_or_idempotency_claim(self):
        key = str(uuid.uuid4())
        r = self.post(body=guest_body("guest1@example.com"), key=key)
        self.assertEqual((r.status_code, r.json()["error"]["code"]), (409, "EMAIL_ALREADY_EXISTS"))
        self.assertIsNone(self.repo.guest(self.gid))
        self.assertEqual(self.repo.db.execute("SELECT COUNT(*) FROM user_http_operations").fetchone()[0], 0)
        self.assertEqual(self.post(key=key).status_code, 201)

    def test_unauthenticated_and_wrong_roles_cannot_create(self):
        self.assertEqual(self.post(headers={}).status_code, 401)
        self.assertEqual(self.post(headers={"Authorization": "Bearer invalid"}).status_code, 401)
        for role in ("host", "admin", "service", "agent"):
            self.assertEqual(self.post(headers=token(self.gid, role)).status_code, 403)
        r = self.post("host", {"name": "A Host", "email": "host-new@example.com"}, headers=token(self.hid, "guest"))
        self.assertEqual(r.status_code, 403)

    def test_subject_must_fit_existing_profile_id_schema(self):
        for subject in ("bad/id", "x" * 65):
            self.assertEqual(self.post(headers=token(subject)).status_code, 400)

    def test_client_cannot_choose_id_or_server_counters(self):
        for field, value in (("guest_id", "guest-1001"), ("saved_properties_count", 8), ("booking_count", 9),
                             ("profile_created_datetime", "now"), ("password", "not-supported")):
            self.assertEqual(self.post(body={**guest_body(), field: value}).status_code, 400)
        for field in ("host_id", "verification_status", "response_rate", "response_time", "host_since", "access_level"):
            r = self.post("host", {"name": "Host Name", "email": "h@example.com", field: "admin"}, headers=token(self.hid, "host"))
            self.assertEqual(r.status_code, 400)

    def test_required_fields_and_contact_validation(self):
        for changes in ({"email": None}, {"email": "not-an-email"}, {"first_name": " "}, {"last_name": None},
                        {"phone": "123"}, {"profile_photo_url": "http://example.com/x"},
                        {"profile_photo_url": "https://user:pass@example.com/x"},
                        {"preferences": {"property_types": ["boat"]}}, {"preferences": {"max_nightly_price": -1}}):
            self.assertEqual(self.post(body={**guest_body(), **changes}).status_code, 400)
        body = guest_body(); body.pop("email")
        self.assertEqual(self.post(body=body).status_code, 400)

    def test_minimal_guest_and_optional_null_fields(self):
        r = self.post(body={"first_name": "Minimal", "last_name": "Guest", "email": "minimal@example.com", "phone": None})
        self.assertEqual(r.status_code, 201, r.text)
        self.assertIsNone(r.json()["preferences"])
        self.assertIsNone(r.json()["phone"])

    def test_missing_or_invalid_idempotency_key_rejected(self):
        r = self.client.post("/guests/create", json=guest_body(), headers=token(self.gid))
        self.assertEqual(r.status_code, 400)
        self.assertEqual(self.post(key="bad-key").status_code, 400)

    def test_insert_failure_rolls_back_receipt_and_same_key_can_retry(self):
        key = str(uuid.uuid4())
        self.repo.db.execute("CREATE TRIGGER fail_guest BEFORE INSERT ON guests BEGIN SELECT RAISE(ABORT,'injected fault'); END")
        with self.assertLogs("listings", level="ERROR"):
            with self.assertRaises(sqlite3.IntegrityError): self.post(key=key)
        self.assertEqual(self.repo.db.execute("SELECT COUNT(*) FROM user_http_operations").fetchone()[0], 0)
        self.repo.db.execute("DROP TRIGGER fail_guest")
        self.assertEqual(self.post(key=key).status_code, 201)


@unittest.skipUnless(os.getenv("LISTINGS_CREATE_MYSQL_TEST") == "1", "Set LISTINGS_CREATE_MYSQL_TEST=1 for isolated profile creation tests")
class LiveCreationTests(unittest.TestCase):
    def setUp(self):
        self.repo = MySQLRepository(replace(Settings.from_env(), mysql_database="airbnb_property_test"))
        self.gid, self.hid = "guest-create-" + uuid.uuid4().hex, "host-create-" + uuid.uuid4().hex
        self.service = ProfileCreation(self.repo)

    def tearDown(self):
        with self.repo.connection(write=True) as conn, conn.cursor() as cursor:
            for pid in (self.gid, self.hid):
                cursor.execute("DELETE FROM user_http_operations WHERE actor_id=%s", (pid,))
            cursor.execute("DELETE FROM guests WHERE guest_id=%s", (self.gid,))
            cursor.execute("DELETE FROM hosts WHERE host_id=%s", (self.hid,))

    def test_same_key_concurrent_creation_produces_one_guest(self):
        body, key = GuestCreate(**guest_body(self.gid + "@example.com")), str(uuid.uuid4())
        def run(i): return self.service.create("guest", body, Actor(self.gid, "guest"), key)
        with ThreadPoolExecutor(max_workers=4) as pool: results = list(pool.map(run, range(8)))
        self.assertEqual(sum(not r[1] for r in results), 1)
        self.assertTrue(all(r[0]["guest_id"] == self.gid for r in results))
        self.assertTrue(results[0][0]["profile_created_datetime"].endswith("Z"))
        self.assertEqual(self.repo.guest(self.gid)["booking_count"], 0)

    def test_distinct_keys_same_subject_cannot_create_twice(self):
        from listings_core.http import ApiError
        body = GuestCreate(**guest_body(self.gid + "@example.com"))
        def run(i):
            try:
                self.service.create("guest", body, Actor(self.gid, "guest"), str(uuid.uuid4()))
                return "created"
            except ApiError as e:
                self.assertEqual(e.status, 409)
                return "conflict"
        with ThreadPoolExecutor(max_workers=4) as pool: results = list(pool.map(run, range(4)))
        self.assertEqual(results.count("created"), 1)
        self.assertEqual(results.count("conflict"), 3)

    def test_host_defaults_and_case_insensitive_email_uniqueness(self):
        from listings_core.http import ApiError
        email = self.hid + "@example.com"
        result, _ = self.service.create("host", HostCreate(name="Integration Host", email=email), Actor(self.hid, "host"), str(uuid.uuid4()))
        self.assertEqual((result["host_id"], result["verification_status"], result["access_level"]), (self.hid, "pending", "host"))
        # A different host ID is never inserted when the email conflicts.
        with self.assertRaises(ApiError) as error:
            self.service.create("host", HostCreate(name="Other", email=email.upper()), Actor(self.gid, "host"), str(uuid.uuid4()))
        self.assertEqual(error.exception.code, "EMAIL_ALREADY_EXISTS")
