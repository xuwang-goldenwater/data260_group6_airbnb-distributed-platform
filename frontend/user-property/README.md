# User and Property client (Role A)

React pages for property search/filtering/pagination, details, availability, booking
request/status refresh, saved stays, host listing create/edit/archive and Guest
profile create/read/update/delete. Host profile create/update is included so a new
trusted host identity can complete its own onboarding. No public login or JWT issuer
is implemented; use the team's existing trusted development tokens.

## Run on Carol's Mac

Start from the repository root. Use the existing `services/user/.venv` and ignored
`services/user/.env`. The MySQL host should remain `::1` to reach Docker on Carol's
machine. User and Booking must share the same JWT secret and issuer. The existing
schemas 01 through 05 and seed imports must already be applied. This UI has no new
migration. Do not regenerate or reset seed for this task.

1. If User and Property processes are running, stop and restart them to load the
   two new listing endpoints. In separate terminals:

```bash
PYTHONPATH=services/user:services/property services/user/.venv/bin/python -m uvicorn user_api.app:app --host 127.0.0.1 --port 8001
```

```bash
PYTHONPATH=services/user:services/property services/user/.venv/bin/python -m uvicorn property_api.app:app --host 127.0.0.1 --port 8003
```

2. Start the client in another terminal:

```bash
services/user/.venv/bin/python frontend/user-property/server.py
```

Open **http://127.0.0.1:8007**. Compiled React assets are committed; Node, npm and
internet access are not needed to run the delivered client. Uvicorn, FastAPI and
httpx are already User service dependencies.

3. Search and read details anonymously. Connect a Guest token to save stays,
   manage the Guest profile or submit a booking. Connect a Host token to manage
   owned listings. On Mac, copy an existing seeded account token with:

```bash
services/user/.venv/bin/python services/user/scripts/dev_token.py guest-1001 --role guest | pbcopy
```

Click **Connect account**, paste and connect. For the Host:

```bash
services/user/.venv/bin/python services/user/scripts/dev_token.py host-501 --role host | pbcopy
```

The account dialog retains separate Guest/Host tokens for this tab and allows
switching between them. Tokens are in sessionStorage, not source files, URLs or
server logs. Disconnect clears the selected token. Tokens expire after one hour;
reissue and reconnect when expired. The backend validates all tokens and ownership;
client-side claim decoding is for display and form routing only.

4. For profile creation and deletion demos, use a **new** trusted subject instead
   of deleting seed users. For example:

```bash
services/user/.venv/bin/python services/user/scripts/dev_token.py guest-ui-demo --role guest | pbcopy
```

Connect, open **My profile**, and create the missing profile. Deletion is soft,
requires Booking availability for the guard and cannot resurrect the same subject.
Use a fresh subject for another deletion demonstration.

For a new Host, issue `host-ui-demo --role host`, connect and create its profile in
**My profile** before creating its first listing in **Host space**.

## Working journeys to verify

- **Guest search:** choose city/dates/guest count; More filters exposes price range,
  room type, bedrooms, rating, amenities and available-only. Apply with Search stays.
  Both dates are required for availability filtering; failures do not imply free dates.
- **Details and saved stays:** open a card, Save, open Saved stays, unsave. Saved
  state is loaded from MySQL, so reload/navigation retains it. A protected-page
  error is shown rather than treated as an empty successful response.
- **Booking:** start Booking API/worker/Kafka using the team's existing setup.
  In details, choose dates, Check availability, then Request to book as Guest.
  The UI displays the actual response status and lets you Refresh booking status.
  A 202/requested result is not described as confirmed. This client does not
  replace the Booking console's history, dashboards, host decisions or WebSockets.
- **Host:** create a new draft, search/filter owned listings, edit the draft and
  set publication status to active when ready. Edit only newly created fixtures
  for demos; changing a frozen seed listing can invalidate benchmark parity.
  Stale versions return a conflict with a reload action. Archive asks for explicit
  confirmation and uses the existing live Booking active-reservation guard.
- **Profile:** load/edit/save/reload. Profile creation is shown on a real 404.
  Other dependency/auth failures do not masquerade as a missing profile. Guest
  deletion requires confirmation and respects the live Booking guard.

Run existing Property outbox relay, rating consumer and cache invalidator when
showing their event flows. HTTP success alone does not prove Kafka delivery.
The listing illustrations are decorative SVG drawings, not fetched property photos.

## Tests and local HTTP smoke

```bash
services/user/.venv/bin/python -m unittest discover -s tests/user_property -p 'test_*.py' -v
services/user/.venv/bin/python frontend/user-property/smoke.py
```

The smoke uses seeded Guest/Host identities by default and reads via the relay;
it does not write data or test Booking, Kafka acknowledgements or browser behavior.
Use `--guest-sub` / `--host-sub` for other existing profiles.

Automated tests cover personal list isolation, role/token checks, deleted Guest
handling, relay allowlists, upstream failures and auth/idempotency propagation.
Browser verification must additionally exercise the forms and inspect results in
MySQL. In the development environment, browser checks use actual User/Property API
logic backed by SQLite fixtures; Booking/dependency boundaries remain simulated.
Real MySQL and cross-service behavior must also be checked on the local stack.

## Structure and rebuilding

- `src/app.jsx`, `src/style.css`: editable React source.
- `assets/app.js`, `assets/app.css`: prebuilt production browser assets.
- `index.html`: entry point; no CDN dependencies.
- `server.py`: local static server plus bounded same-origin API relay on port 8007.
- `smoke.py`: local HTTP checks using development JWTs.

Only if you edit React/CSS source, rebuild and commit the assets too:

```bash
npm ci --prefix frontend/user-property
npm run --prefix frontend/user-property build
```

The same-origin relay avoids broad CORS changes to backend services. It binds only
to loopback, rejects foreign origins/hosts, forwards only an explicit route list,
never forwards cookies or mints tokens, and keeps protected responses uncached.
Upstreams default to User 8001, Property 8003 and Booking 8002. Override with
`UI_USER_URL`, `UI_PROPERTY_URL`, `UI_BOOKING_URL` (loopback HTTP only).
This is a local demonstration client, not a public deployment/authentication system.
