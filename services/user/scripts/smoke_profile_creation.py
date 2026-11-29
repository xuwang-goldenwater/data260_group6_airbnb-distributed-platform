"""Real HTTP profile provisioning and identity continuity; no direct SQL fixture inserts."""
import argparse
import json
from pathlib import Path
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "services/user")]
import httpx
import jwt
from listings_core.config import Settings


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--user-url", default="http://127.0.0.1:8001")
    p.add_argument("--property-url", default="http://127.0.0.1:8003")
    args = p.parse_args()
    cfg = Settings.from_env()
    if not cfg.jwt_secret: raise SystemExit("Configure the existing shared JWT secret first")
    # Trusted LOCAL issuer simulation. Only new identities; never print tokens.
    gid, hid = "guest-create-" + uuid.uuid4().hex, "host-create-" + uuid.uuid4().hex
    def auth(subject, role):
        claims = {"sub": subject, "role": role, "iat": int(time.time()), "exp": int(time.time()) + 600}
        if cfg.jwt_issuer: claims["iss"] = cfg.jwt_issuer
        return {"Authorization": "Bearer " + jwt.encode(claims, cfg.jwt_secret, algorithm="HS256")}
    guest, host, service = auth(gid, "guest"), auth(hid, "host"), auth("profile-create-smoke", "service")
    def require(ok, message):
        if not ok: raise ValueError(message)
    with httpx.Client(timeout=20) as client:
        client.get(args.user_url + "/ready").raise_for_status()
        client.get(args.property_url + "/ready").raise_for_status()
        print(json.dumps({"new_guest_subject": gid, "new_host_subject": hid}), flush=True)
        def post(base, path, body, headers, key=None):
            return client.post(base + path, json=body, headers={**headers, "Idempotency-Key": key or str(uuid.uuid4())})
        body = {"first_name": "Creation", "last_name": "Guest", "email": gid + "@example.com",
                "preferences": {"required_amenities": ["parking", "kitchen"], "max_nightly_price": 250.0}}
        key = str(uuid.uuid4())
        created = post(args.user_url, "/guests/create", body, guest, key)
        require(created.status_code == 201, "Guest creation failed: " + created.text)
        require(created.json()["guest_id"] == gid and created.json()["booking_count"] == 0, "Guest identity/defaults differ")
        replay = post(args.user_url, "/guests/create", body, guest, key)
        require(replay.status_code == 200 and replay.json() == created.json(), "Creation replay differs")
        read = post(args.user_url, "/guests/get", {"guest_id": gid}, guest)
        read.raise_for_status()
        require(read.json() == created.json(), "Same Guest token cannot read its new profile")
        valid = client.get(args.user_url + "/internal/guests/" + gid, headers=service)
        valid.raise_for_status()
        require(valid.json()["active"] is True, "New guest is not valid for internal integrations")
        denied = post(args.user_url, "/hosts/create", {"name": "Wrong Role", "email": "wrong@example.com"}, guest)
        require(denied.status_code == 403, "Guest token created a Host")
        host_key, host_body = str(uuid.uuid4()), {"name": "Creation Integration Host", "email": hid + "@example.com"}
        created_host = post(args.user_url, "/hosts/create", host_body, host, host_key)
        require(created_host.status_code == 201, "Host creation failed: " + created_host.text)
        require(created_host.json()["host_id"] == hid and created_host.json()["access_level"] == "host"
                and created_host.json()["verification_status"] == "pending", "Host identity/defaults differ")
        replay_host = post(args.user_url, "/hosts/create", host_body, host, host_key)
        require(replay_host.status_code == 200 and replay_host.json() == created_host.json(), "Host creation replay differs")
        listing = {"title": "Profile creation integration fixture", "description": "A new synthetic listing for verifying identity continuity across Role A services.",
                   "property_type": "house", "location": {"address_line_1": "100 Example Lane", "city": "San Jose", "state": "CA",
                   "postal_code": "95113", "country": "US", "latitude": 37.3382, "longitude": -121.8863},
                   "capacity": 4, "bedrooms": 2, "bathrooms": 1.5, "amenities": ["kitchen", "parking", "wifi"],
                   "nightly_price": 180.0, "cleaning_fee": 0.0}
        r = post(args.property_url, "/properties/create", listing, host)
        r.raise_for_status()
        prop = r.json()
        require(prop["host_id"] == hid and prop["status"] == "draft", "Property does not belong to the new Host JWT")
        print(json.dumps({"created_fixture_property": prop["property_id"]}), flush=True)
        for state in (True, False):
            r = post(args.property_url, "/properties/save", {"property_id": "property-2001", "saved": state}, guest)
            r.raise_for_status()
            require(r.json()["guest_id"] == gid and r.json()["saved_properties_count"] == int(state), "New guest save count differs")
        r = post(args.property_url, "/properties/delete", {"property_id": prop["property_id"], "expected_version": prop["version"]}, host)
        r.raise_for_status()
        require(r.json()["status"] == "archived", "New Host cannot archive its fixture with the real Booking guard")
    print(json.dumps({"status": "PASS", "guest_id": gid, "host_id": hid, "property_id": prop["property_id"],
                      "checks": ["Guest/Host creation over HTTP", "creation replay", "same JWT subject reads new profile",
                                 "internal active Guest validation", "wrong-role creation rejected", "new Host creates owned draft via real User lookup",
                                 "new Guest save/unsave via real User lookup", "new Host archives fixture via real Booking guard"],
                      "scope": "Local trusted issuer simulation, not public registration/login; Kafka acknowledgement not checked",
                      "fixtures": "New profiles and archived listing retained; original seed profiles/listing fields unchanged"}, indent=2))


if __name__ == "__main__":
    main()
