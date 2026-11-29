# Guest and Host profile creation

This slice implements `POST /guests/create` and `POST /hosts/create`, using the
existing validated JWT identity. It adds no public token issuer, password store,
email verification, or registration/login UI, and requires no database migration.

## Identity provisioning policy

The trusted JWT issuer provisions an opaque subject **before** profile creation.
Guest tokens have role=guest; Host tokens have role=host. The User service stores
guest_id/host_id equal to that subject, so the same token works with existing
ownership checks, Booking guest validation, Property host lookup and saved links.
The body cannot provide an ID, role or server-maintained fields. IDs are assigned
by trusted server-side issuance, not selected through this HTTP request.

This policy is explicit: the profile API does not generate a second unrelated ID,
return a replacement token or infer a role from a subject prefix. Subject IDs must
fit the existing shared ID format (1-64 ASCII letters/digits/_.:-, starting with
a letter/digit). A future external identity provider with a different subject
format must provide an agreed mapping at the issuer boundary. Real credential
verification and account recovery remain separate team work; dev_token.py is
still only a trusted local CLI, not a login API. No role in a request body grants
permission; even admin/service tokens cannot use these self-provisioning routes.

This avoids a new identity translation protocol that Booking and Review do not
currently implement. The owning API contract documents this choice for review.

## Behavior

| Route | Required token | Editable request fields |
| --- | --- | --- |
| POST /guests/create | guest | first_name, last_name, email; optional phone, location, profile_photo_url, preferences |
| POST /hosts/create | host | name, email; optional phone, profile_photo_url |

- `Idempotency-Key` UUID required. First create is 201; same key/body replay is
  200 with `Idempotent-Replay: true`. A changed body with the same key is 409.
  Keys are scoped by subject and endpoint. Omitted/default optional values are
  canonicalized before hashing. Original creation responses remain immutable;
  use /guests/get or /hosts/get to obtain the current profile after later edits.
- Guest counters start at zero. Host verification starts pending, access_level
  host, response_rate zero and response_time null. Server UTC dates/timestamps
  are generated on creation. Existing contact/preference validation is reused.
- A subject already present returns 409 PROFILE_ALREADY_EXISTS for a new key.
  A soft-deleted Guest is included in that check: creation cannot resurrect it.
  Replaying an old successful key returns its stored original result without
  clearing deletion. It is not a current-profile or account-reactivation API.
- Email uniqueness is per profile table, using the existing MySQL constraints.
  Email conflicts return 409 EMAIL_ALREADY_EXISTS. Failed attempts roll back
  both inserted rows and the idempotency claim, permitting a corrected retry.
- Profile insertion and stored response commit in one transaction using the
  existing user_http_operations table. The existing helper retries rolled-back
  deadlocks/lock timeouts only. Ambiguous connection/commit failures propagate;
  a caller can safely retry the same logical request with the same key.
- No new Kafka domain events are invented by profile creation. Subsequent
  Property create/archive/save operations keep their existing event behavior.

## Tests

Run from the repository root with the existing User environment/config:

```bash
services/user/.venv/bin/python -m unittest discover -s tests/user_property -p 'test_*.py' -v
LISTINGS_MYSQL_TEST=1 LISTINGS_WRITE_MYSQL_TEST=1 LISTINGS_PROFILE_MYSQL_TEST=1 LISTINGS_RATING_MYSQL_TEST=1 LISTINGS_VIEW_MYSQL_TEST=1 LISTINGS_CACHE_INTEGRATION_TEST=1 LISTINGS_CREATE_MYSQL_TEST=1 services/user/.venv/bin/python -m unittest discover -s tests/user_property -p 'test_*.py' -v
```

No new dependencies or SQL tables are needed. Use the existing isolated
`airbnb_property_test` database for opt-in tests; the cache check also requires
Redis. Three new live MySQL tests verify same-key concurrent creation, competing
keys for the same subject and Host defaults/email uniqueness. Their IDs are new
and their cleanup touches only their own profiles/operation receipts.

Default tests use the existing SQLite adapter for HTTP/transaction behavior.
Native MySQL UTC timestamp serialization is verified by the live test, not
inferred from SQLite text timestamps.

## Live HTTP identity check

Restart User to load the new routes using its usual command:

```bash
PYTHONPATH=services/user:services/property services/user/.venv/bin/python -m uvicorn user_api.app:app --host 127.0.0.1 --port 8001
```

Keep Property (8003), Booking (8002), MySQL and the usual outbox relay running.
No Property/Booking restart is required by this change. Then run:

```bash
services/user/.venv/bin/python services/user/scripts/smoke_profile_creation.py
```

The script simulates trusted LOCAL issuance of two new UUID subjects, signs
short-lived dev tokens internally and prints only IDs. It provisions both
profiles through the real HTTP routes (no direct SQL fixture insertion), checks
replay and own-profile reads, validates the Guest internally, uses the new Host
token to create a draft through Property's real User lookup, and uses the new
Guest token to save then unsave property-2001. Finally it archives only the new
draft through the real Booking guard. The new profiles and archived listing are
retained as integration evidence; original seed profiles/listing fields remain
unchanged. Normal user counters and outbox events reflect the test activity.

This verifies HTTP identity continuity under a local trusted issuer simulation.
It is not public signup/login or a Kafka acknowledgement test. Original seed
import counts need not match after ordinary new-profile creation; do not reset
the database to force snapshot totals. Frozen benchmark pool membership is still
the original 200 listing IDs, excluding this new archived fixture.
