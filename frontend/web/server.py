"""Roam web: one guest + host website over every group 6 service.

What this process adds (everything else is the existing services, unchanged):
  * accounts with email + password (table `web_accounts`, scrypt hashes) and a session cookie;
  * it is the trusted JWT issuer the User service expects: for each API call it mints a short-lived
    token for the signed-in person (guest, or host in hosting mode), so the browser never handles JWTs;
  * a same-origin relay to the User, Property, Booking, Review, Platform and AI services (allow-list);
  * public host cards and participant names for the UI, read from MySQL;
  * the single-page site (static/) and CC0 listing photos (photos/).

Run (repo root, root .venv, same env as the services):
  PYTHONPATH=. .venv/bin/python frontend/web/server.py --port 8000
Seeded people can sign in with their seed email (guest1@example.com, host1@example.com, ...) and
WEB_DEMO_PASSWORD (default "Password123!"). New people sign up on the site.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import jwt
import pymysql
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parent
SECRET = os.environ.get("JWT_SECRET", "")
ALGORITHM = os.environ.get("JWT_ALGORITHM", "HS256")
ISSUER = os.environ.get("JWT_ISSUER") or None
SESSION_KEY = hmac.new(SECRET.encode(), b"roam-web-session", hashlib.sha256).hexdigest()  # never a service JWT key
SESSION_COOKIE = "roam_session"
SESSION_TTL = 12 * 3600
API_TOKEN_TTL = 300
DEMO_PASSWORD = os.environ.get("WEB_DEMO_PASSWORD", "Password123!")
URLS = {
    "user": os.environ.get("USER_SERVICE_URL", "http://127.0.0.1:8001"),
    "booking": os.environ.get("BOOKING_SERVICE_URL", "http://127.0.0.1:8002"),
    "property": os.environ.get("PROPERTY_SERVICE_URL", "http://127.0.0.1:8003"),
    "review": os.environ.get("REVIEW_SERVICE_URL", "http://127.0.0.1:8004"),
    "ai": os.environ.get("AI_SERVICE_URL", "http://127.0.0.1:8005"),
    "platform": os.environ.get("ANALYTICS_SERVICE_URL", "http://127.0.0.1:8006"),
}
# service -> [(method, path regex)]. Anything else is refused, so the browser cannot reach internal routes.
_ID = r"[A-Za-z0-9_.:-]{1,80}"
ALLOWED: dict[str, list[tuple[str, re.Pattern[str]]]] = {
    "user": [("POST", re.compile(p)) for p in (r"/guests/(get|update|delete)", r"/hosts/(get|update)")],
    "property": [("POST", re.compile(r"/properties/(search|get|availability|save|create|update|delete)")),
                 ("GET", re.compile(r"/properties/(mine|saved)"))],
    "booking": [("POST", re.compile(r"/bookings/(create|get|byGuest|byHost|approve|decline|cancel|calendar)")),
                ("POST", re.compile(r"/availability/(block|unblock|list)")),
                ("POST", re.compile(r"/dashboards/(guest|host)"))],
    "review": [("POST", re.compile(r"/reviews/(byProperty|create|prompts|respond)"))],
    "platform": [("POST", re.compile(r"/(threads/(open|byUser|get)|messages/(list|send|latestIncoming))"))],
    "ai": [("POST", re.compile(r"/ai/requests")), ("GET", re.compile(rf"/ai/(tasks|results)/{_ID}")),
           ("POST", re.compile(rf"/ai/results/{_ID}/(approve|edit|reject)"))],
}
PUBLIC_WITH_SERVICE_TOKEN = {("review", "/reviews/byProperty")}  # Review requires a JWT even for reads
EMAIL_RE = re.compile(r"^[^@\s]{1,64}@[^@\s]{1,190}\.[A-Za-z]{2,}$")

# Seed people are called "Demo12 Guest" / "Demo Host 5". The website shows friendly, stable names instead
# (same person, same name every time). Logins (emails, passwords) and the seed data itself are unchanged.
FIRST = ["Maya", "Leo", "Aisha", "Noah", "Priya", "Ethan", "Sofia", "Kai", "Zara", "Lucas", "Mei", "Omar", "Isla", "Mateo", "Ananya",
         "Jonah", "Chloe", "Ravi", "Nina", "Theo", "Amara", "Diego", "Hana", "Felix", "Layla", "Arjun", "Elena", "Sam", "Yuki", "Jade",
         "Rohan", "Ivy", "Malik", "Clara", "Dev", "Luna", "Marcus", "Tara", "Ezra", "Riya"]
LAST = ["Patel", "Nguyen", "Garcia", "Kim", "Okafor", "Rossi", "Chen", "Silva", "Shah", "Lopez", "Tanaka", "Haddad", "Novak", "Reyes",
        "Iyer", "Murphy", "Kowalski", "Mensah", "Park", "Costa", "Bose", "Ortiz", "Sato", "Ali", "Brooks", "Fischer", "Rao", "Moreau"]


def friendly_name(person_id: str, current: str) -> str:
    """'Demo12 Guest' -> e.g. 'Maya Patel'. Real names (sign-ups) are returned unchanged."""
    if not current.startswith("Demo"):
        return current
    n = int(re.sub(r"\D", "", person_id) or 0) + (137 if person_id.startswith("host-") else 0)   # hosts never share a guest's name
    return f"{FIRST[(n * 7) % len(FIRST)]} {LAST[(n * 11 + 3) % len(LAST)]}"


def short_name(full: str) -> str:
    parts = full.split()
    return f"{parts[0]} {parts[-1][:1]}." if len(parts) > 1 else full

SCHEMA = """
CREATE TABLE IF NOT EXISTS web_accounts (
    account_id VARCHAR(40) CHARACTER SET ascii NOT NULL,
    email VARCHAR(254) NOT NULL,
    password_hash VARCHAR(255) CHARACTER SET ascii NOT NULL,
    display_name VARCHAR(150) NOT NULL,
    guest_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    host_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    created_datetime DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (account_id),
    UNIQUE KEY uq_web_accounts_email (email),
    UNIQUE KEY uq_web_accounts_guest (guest_id),
    UNIQUE KEY uq_web_accounts_host (host_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci
"""


# ------------------------------------------------------------------ helpers
def db() -> pymysql.connections.Connection:
    return pymysql.connect(host=os.environ.get("MYSQL_HOST", "127.0.0.1"), port=int(os.environ.get("MYSQL_PORT", "3306")),
                           user=os.environ.get("MYSQL_USER", "airbnb"), password=os.environ.get("MYSQL_PASSWORD", "airbnb"),
                           database=os.environ.get("MYSQL_DATABASE", "airbnb"), autocommit=True,
                           cursorclass=pymysql.cursors.DictCursor, connect_timeout=5)


def query(sql: str, args: tuple = ()) -> list[dict[str, Any]]:
    with db() as conn, conn.cursor() as cur:
        cur.execute(sql, args)
        return list(cur.fetchall())


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, n=2 ** 14, r=8, p=1, dklen=32)
    return "scrypt$" + base64.b64encode(salt).decode() + "$" + base64.b64encode(digest).decode()


def check_password(password: str, stored: str) -> bool:
    try:
        _, salt, digest = stored.split("$")
        return hmac.compare_digest(hash_password(password, base64.b64decode(salt)).split("$")[2], digest)
    except ValueError:
        return False


def mint(sub: str, role: str, ttl: int = API_TOKEN_TTL) -> str:
    now = int(time.time())
    claims = {"sub": sub, "role": role, "iat": now, "exp": now + ttl}
    if ISSUER:
        claims["iss"] = ISSUER
    return jwt.encode(claims, SECRET, algorithm=ALGORITHM)


def error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status)


def account_json(acct: dict[str, Any]) -> dict[str, Any]:
    return {k: acct[k] for k in ("account_id", "email", "display_name", "guest_id", "host_id")}


def session_for(request: Request) -> dict[str, Any] | None:
    raw = request.cookies.get(SESSION_COOKIE)
    if not raw:
        return None
    try:
        claims = jwt.decode(raw, SESSION_KEY, algorithms=["HS256"], audience="roam-web")
    except jwt.PyJWTError:
        return None
    rows = query("SELECT * FROM web_accounts WHERE account_id=%s", (claims.get("aid"),))
    return rows[0] if rows else None


def with_session(resp: Response, acct: dict[str, Any]) -> Response:
    now = int(time.time())
    token = jwt.encode({"aid": acct["account_id"], "aud": "roam-web", "iat": now, "exp": now + SESSION_TTL},
                       SESSION_KEY, algorithm="HS256")
    resp.set_cookie(SESSION_COOKIE, token, max_age=SESSION_TTL, httponly=True, samesite="lax", path="/")
    return resp


def acting_identity(acct: dict[str, Any], mode: str | None) -> tuple[str, str] | None:
    """Which identity an API call runs as: host in hosting mode, otherwise guest (or host-only accounts)."""
    if mode == "host" and acct.get("host_id"):
        return acct["host_id"], "host"
    if acct.get("guest_id"):
        return acct["guest_id"], "guest"
    if acct.get("host_id"):
        return acct["host_id"], "host"
    return None


def seed_accounts() -> None:
    """Create the table and give every seeded guest and host a login (same demo password). Idempotent."""
    with db() as conn, conn.cursor() as cur:
        cur.execute(SCHEMA)
        cur.execute("SELECT guest_id, email, CONCAT(first_name,' ',last_name) name FROM guests WHERE deleted_datetime IS NULL")
        guests = cur.fetchall()
        cur.execute("SELECT host_id, email, name FROM hosts")
        hosts = cur.fetchall()
        demo_hash = hash_password(DEMO_PASSWORD)
        cur.executemany("INSERT IGNORE INTO web_accounts (account_id,email,password_hash,display_name,guest_id) "
                        "VALUES (%s,%s,%s,%s,%s)", [(f"acct-{g['guest_id']}", g["email"], demo_hash, friendly_name(g["guest_id"], g["name"]), g["guest_id"]) for g in guests])
        cur.executemany("INSERT IGNORE INTO web_accounts (account_id,email,password_hash,display_name,host_id) "
                        "VALUES (%s,%s,%s,%s,%s)", [(f"acct-{h['host_id']}", h["email"], demo_hash, friendly_name(h["host_id"], h["name"]), h["host_id"]) for h in hosts])
        cur.executemany("UPDATE web_accounts SET display_name=%s WHERE account_id=%s AND display_name LIKE 'Demo%%'",
                        [(friendly_name(g["guest_id"], g["name"]), f"acct-{g['guest_id']}") for g in guests]
                        + [(friendly_name(h["host_id"], h["name"]), f"acct-{h['host_id']}") for h in hosts])


# ------------------------------------------------------------------ app
def create_app() -> FastAPI:
    if not SECRET:
        raise SystemExit("JWT_SECRET is not set (use the same value as the services)")
    client: dict[str, httpx.AsyncClient] = {}

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        seed_accounts()
        client["http"] = httpx.AsyncClient(timeout=25)
        yield
        await client["http"].aclose()

    app = FastAPI(title="Roam web", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "same-origin"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
            "connect-src 'self' ws: wss:; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
        if request.url.path.startswith(("/api/", "/auth/", "/web/")):
            response.headers["Cache-Control"] = "no-store"
        elif request.url.path == "/" or request.url.path.startswith("/static/"):
            response.headers["Cache-Control"] = "no-cache"   # always revalidate, so a normal reload shows the latest site
        return response

    async def call(service: str, path: str, body: Any, token: str | None, method: str = "POST") -> httpx.Response:
        h = {"content-type": "application/json", "idempotency-key": str(uuid.uuid4())}
        if token:
            h["authorization"] = f"Bearer {token}"
        return await client["http"].request(method, URLS[service] + path, headers=h, json=body)

    # ---------------- auth
    @app.get("/auth/me")
    async def me(request: Request):
        acct = session_for(request)
        return {"account": account_json(acct) if acct else None}

    @app.post("/auth/login")
    async def login(request: Request):
        body = await request.json()
        email = str(body.get("email", "")).strip().lower()
        rows = query("SELECT * FROM web_accounts WHERE email=%s", (email,))
        if not rows or not check_password(str(body.get("password", "")), rows[0]["password_hash"]):
            return error(401, "INVALID_LOGIN", "That email and password don't match an account.")
        return with_session(JSONResponse({"account": account_json(rows[0])}), rows[0])

    @app.post("/auth/signup")
    async def signup(request: Request):
        body = await request.json()
        first, last = str(body.get("first_name", "")).strip(), str(body.get("last_name", "")).strip()
        email, password = str(body.get("email", "")).strip().lower(), str(body.get("password", ""))
        if not first or not last:
            return error(400, "VALIDATION_ERROR", "Enter your first and last name.")
        if not EMAIL_RE.match(email):
            return error(400, "VALIDATION_ERROR", "Enter a valid email address.")
        if len(password) < 8:
            return error(400, "VALIDATION_ERROR", "Use at least 8 characters for your password.")
        if query("SELECT 1 FROM web_accounts WHERE email=%s", (email,)):
            return error(409, "EMAIL_ALREADY_EXISTS", "An account with this email already exists. Log in instead.")
        guest_id = "guest-" + secrets.token_hex(5)
        r = await call("user", "/guests/create", {"first_name": first, "last_name": last, "email": email}, mint(guest_id, "guest"))
        if r.status_code not in (200, 201):
            return Response(r.content, status_code=r.status_code, media_type="application/json")
        acct = {"account_id": "acct-" + secrets.token_hex(8), "email": email, "display_name": f"{first} {last}",
                "guest_id": guest_id, "host_id": None}
        query("INSERT INTO web_accounts (account_id,email,password_hash,display_name,guest_id) VALUES (%s,%s,%s,%s,%s)",
              (acct["account_id"], email, hash_password(password), acct["display_name"], guest_id))
        return with_session(JSONResponse({"account": acct}, status_code=201), acct)

    @app.post("/auth/logout")
    async def logout():
        resp = JSONResponse({"ok": True})
        resp.delete_cookie(SESSION_COOKIE, path="/")
        return resp

    @app.post("/auth/become-host")
    async def become_host(request: Request):
        acct = session_for(request)
        if not acct:
            return error(401, "UNAUTHORIZED", "Log in first.")
        if acct["host_id"]:
            return {"account": account_json(acct)}
        body = await request.json()
        host_id = "host-" + secrets.token_hex(5)
        payload = {"name": acct["display_name"], "email": acct["email"]}
        if body.get("phone"):
            payload["phone"] = str(body["phone"])
        r = await call("user", "/hosts/create", payload, mint(host_id, "host"))
        if r.status_code not in (200, 201):
            return Response(r.content, status_code=r.status_code, media_type="application/json")
        query("UPDATE web_accounts SET host_id=%s WHERE account_id=%s", (host_id, acct["account_id"]))
        acct["host_id"] = host_id
        return {"account": account_json(acct)}

    @app.get("/auth/ws-token")
    async def ws_token(request: Request, mode: str = "guest"):
        """Short-lived token for the Booking WebSocket (browsers cannot send headers on WebSockets)."""
        acct = session_for(request)
        ident = acct and acting_identity(acct, mode)
        if not ident:
            return error(401, "UNAUTHORIZED", "Log in first.")
        return {"token": mint(*ident, ttl=600), "booking_ws_port": int(URLS["booking"].rsplit(":", 1)[-1])}

    # ---------------- public read helpers for the UI
    @app.get("/web/hosts/{host_id}")
    async def host_card(host_id: str):
        rows = query("SELECT host_id, name, host_since, verification_status, response_rate, response_time "
                     "FROM hosts WHERE host_id=%s", (host_id,))
        if not rows:
            return error(404, "HOST_NOT_FOUND", "Host not found.")
        h = rows[0]
        h["name"] = friendly_name(h["host_id"], h["name"])
        h["host_since"] = h["host_since"].isoformat()
        h["response_rate"] = float(h["response_rate"])
        h["listings"] = query("SELECT COUNT(*) n FROM properties WHERE host_id=%s AND status='active'", (host_id,))[0]["n"]
        return h

    @app.get("/web/people")
    async def people(request: Request, ids: str = ""):
        """Display names for conversation and reservation participants (signed-in users only)."""
        if not session_for(request):
            return error(401, "UNAUTHORIZED", "Log in first.")
        wanted = [i for i in ids.split(",") if i][:100]
        out: dict[str, str] = {}
        g = [i for i in wanted if i.startswith("guest-")]
        h = [i for i in wanted if i.startswith("host-")]
        if g:
            for r in query(f"SELECT guest_id, first_name, last_name FROM guests WHERE guest_id IN ({','.join(['%s'] * len(g))})", tuple(g)):
                out[r["guest_id"]] = short_name(friendly_name(r["guest_id"], f"{r['first_name']} {r['last_name']}"))
        if h:
            for r in query(f"SELECT host_id, name FROM hosts WHERE host_id IN ({','.join(['%s'] * len(h))})", tuple(h)):
                out[r["host_id"]] = friendly_name(r["host_id"], r["name"])
        return out

    # ---------------- relay
    @app.api_route("/api/{service}/{path:path}", methods=["GET", "POST"])
    async def relay(service: str, path: str, request: Request):
        target = "/" + path
        rules = ALLOWED.get(service, [])
        if not any(m == request.method and rx.fullmatch(target) for m, rx in rules):
            return error(404, "NOT_EXPOSED", "This operation is not available from the website.")
        acct = session_for(request)
        token = None
        if acct:
            ident = acting_identity(acct, request.headers.get("x-roam-mode"))
            token = mint(*ident) if ident else None
        elif (service, target) in PUBLIC_WITH_SERVICE_TOKEN:
            token = mint("roam-web", "service")
        raw = await request.body()
        if len(raw) > 65536:
            return error(413, "TOO_LARGE", "Request body is too large.")
        if service == "ai" and target == "/ai/requests" and acct and acct.get("guest_id"):  # always the signed-in guest
            body = json.loads(raw or b"{}")
            body["guest_id"] = acct["guest_id"]
            raw = json.dumps(body).encode()
        h = {k: request.headers[k] for k in ("content-type", "idempotency-key") if k in request.headers}
        if token:
            h["authorization"] = f"Bearer {token}"
        url = URLS[service] + target + (f"?{request.url.query}" if request.url.query else "")
        try:
            up = await client["http"].request(request.method, url, headers=h, content=raw if request.method == "POST" else None)
        except httpx.RequestError:
            return error(503, "DEPENDENCY_UNAVAILABLE", f"The {service} service is not reachable right now.")
        keep = {k: up.headers[k] for k in ("content-type", "x-search-cache", "x-trace-id") if k in up.headers}
        return Response(up.content, status_code=up.status_code, headers=keep)

    # ---------------- site
    @app.get("/")
    async def index():
        html = (ROOT / "static" / "index.html").read_text()
        ver = str(int(max((ROOT / "static" / f).stat().st_mtime for f in ("app.css", "core.js", "views.js"))))
        for f in ("app.css", "core.js", "views.js"):
            html = html.replace(f"/static/{f}\"", f"/static/{f}?v={ver}\"")
        return Response(html, media_type="text/html")

    app.mount("/static", StaticFiles(directory=ROOT / "static"), name="static")
    app.mount("/photos", StaticFiles(directory=ROOT / "photos"), name="photos")
    return app


if __name__ == "__main__":
    import uvicorn

    p = argparse.ArgumentParser(description="Roam web")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=8000)
    a = p.parse_args()
    uvicorn.run(create_app(), host=a.host, port=a.port, access_log=False)
