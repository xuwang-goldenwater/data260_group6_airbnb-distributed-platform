# Roam web: guest and host website

One website for the whole platform, at **http://localhost:8000**. It covers the guest flow (search → listing → request
to book → trip → messages → review, plus wishlists and the AI trip planner) and the host flow (requests → accept/decline,
listings, calendar blocking, insights, review replies). Every page uses the existing services; no service code changed.

## What `server.py` adds

| Piece | Detail |
|---|---|
| Accounts | Email + password, table `web_accounts` (created on start), scrypt hashes, HttpOnly session cookie |
| Token issuer | Mints a 5-minute JWT per API call for the signed-in person (guest, or host in hosting mode) with the shared `JWT_SECRET`. New sign-ups get a new `guest-…` ID and a User-service profile; "Become a host" creates a `host-…` profile |
| Relay | `/api/<service>/<path>` to User, Property, Booking, Review, Platform and AI, allow-list only (no `/internal/*`) |
| UI helpers | `/web/hosts/{id}` (public host card), `/web/people` (participant names, signed-in only) |
| Site | `static/` (plain JS, no build step) and `photos/` (91 CC0 photos from Openverse, sources in `photos/CREDITS.json`) |

## Run

The services must be running, and the AI parser needs Ollama with `qwen2.5:3b` for free-text requests. From the repo
root, with the same environment as the services:

```bash
set -a; . ~/airbnb.env; set +a        # JWT_SECRET, MYSQL_*, *_SERVICE_URL
PYTHONPATH=. .venv/bin/python frontend/web/server.py --port 8000
```

Seeded people log in with their seed email and `WEB_DEMO_PASSWORD` (default `Password123!`):
`guest1@example.com` … `guest120@example.com`, and `host1@example.com` … `host60@example.com`.

## Demo path

1. Logged out: browse the home page, use the categories and filters, open a listing.
2. Sign up, or log in as `guest2@example.com`. Pick dates on the listing → **Reserve** → **Request to book**. The trip page
   shows *Request sent → Awaiting host* live (Kafka `booking.requested` → worker → `booking.updated` → WebSocket).
3. In another browser (or a private window), log in as the listing's host (for example `host5@example.com` for
   `property-2005`). **Today** shows the request → **Accept request**. The guest's page turns *Confirmed* with a notification.
4. Guest: **Message host** → chat in **Messages**. Host replies from hosting **Messages**.
5. Guest: **Plan a trip with AI** → describe a trip → agents debate → top pick and alternatives.
6. Host: **Listings → Create listing → Publish**, **Calendar** → block nights, **Insights**.
