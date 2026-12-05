"""Limited-capacity booking backend (profiles: wonderla | bus | movie via APP_PROFILE).

Inventory guarantee (G1) is enforced by the database:
  * events.reserved = active holds + confirmed bookings (seats)
  * every reservation is   UPDATE events SET reserved = reserved + :n
                           WHERE id = :id AND reserved + :n <= capacity
    The row lock taken by that UPDATE serialises competing claimers, and the
    rowcount tells us if we won.  No "if available >= n" check in Python.
  * CHECK (reserved >= 0 AND reserved <= capacity) is a second, independent
    safety net inside the schema.
Releases (cancel / expire) decrement the same counter, but only in the same
transaction in which a row flips out of 'active'/'confirmed' via a conditional
UPDATE, so a seat can be returned exactly once.
"""
import hashlib
import os
import re
import secrets
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from functools import wraps

from flask import Flask, g, jsonify, make_response, request, send_from_directory
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import IntegrityError
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

HOLD_TTL = int(os.environ.get("HOLD_TTL_SECONDS", "120"))
MAX_PER_HOLD = int(os.environ.get("MAX_SEATS_PER_HOLD", "10"))
SESSION_TTL_MS = 7 * 24 * 3600 * 1000
SWEEP_EVERY = float(os.environ.get("SWEEP_INTERVAL_SECONDS", "5"))
PROFILE_KEY = os.environ.get("APP_PROFILE", "wonderla").lower()

PROFILES = {
    "wonderla": {
        "brand": "Wonderla Hyderabad Tickets", "pill": "Hyderabad · Demo build",
        "tagline": "Pick a day, hold your tickets for two minutes, confirm, and ride. Every seat is counted exactly once.",
        "event": "Day pass", "events": "Day passes", "seat": "ticket", "seats": "tickets",
        "venue": "Wonderla Amusement Park, Hyderabad", "create_placeholder": "e.g. Fast Track Entry (Sat)",
        "hero_image": "/static/wonderla-hyd.jpg", "hero_gradient": "linear-gradient(135deg,#0b5fb3 0%,#13a5d6 55%,#ffc531 130%)",
        "accent": "#0b5fb3", "emoji": "🎢", "date_label": "Date", "datetime": False,
    },
    "bus": {
        "brand": "RoadRunner Bus Booking", "pill": "Intercity · Demo build",
        "tagline": "Choose your trip, hold seats for two minutes, confirm, and travel. No seat is ever sold twice.",
        "event": "Trip", "events": "Trips", "seat": "seat", "seats": "seats",
        "venue": "Hyderabad (MGBS)", "create_placeholder": "e.g. Hyderabad → Bengaluru, Sleeper 10:30 PM",
        "hero_image": "/static/bus-hero.jpg", "hero_gradient": "linear-gradient(135deg,#0f3d3e 0%,#1b7f79 55%,#f2b134 130%)",
        "accent": "#1b7f79", "emoji": "🚌", "date_label": "Travel date", "datetime": False,
    },
    "movie": {
        "brand": "CineHold Movie Tickets", "pill": "Now showing · Demo build",
        "tagline": "Pick a show, hold your seats for two minutes, confirm, and enjoy the film. Not one seat over capacity.",
        "event": "Show", "events": "Shows", "seat": "seat", "seats": "seats",
        "venue": "Screen 1, Hyderabad", "create_placeholder": "e.g. Dune: Part Three, 7:30 PM",
        "hero_image": "/static/movie-hero.jpg", "hero_gradient": "linear-gradient(135deg,#1a1033 0%,#5b2a86 55%,#e5384d 130%)",
        "accent": "#5b2a86", "emoji": "🎬", "date_label": "Show date", "datetime": False,
    },
}
if PROFILE_KEY not in PROFILES:
    raise SystemExit(f"APP_PROFILE must be one of {sorted(PROFILES)}")
PROFILE = PROFILES[PROFILE_KEY]
DB_URL = os.environ.get("DATABASE_URL", f"sqlite:///{PROFILE_KEY}.db")
if DB_URL.startswith("postgres://"):
    DB_URL = "postgresql://" + DB_URL[len("postgres://"):]
if DB_URL.startswith("postgresql://"):
    DB_URL = "postgresql+psycopg2://" + DB_URL[len("postgresql://"):]
IS_SQLITE = DB_URL.startswith("sqlite")

if IS_SQLITE:
    engine = create_engine(DB_URL, connect_args={"check_same_thread": False, "timeout": 30})

    @event.listens_for(engine, "connect")
    def _sqlite_connect(dbapi_conn, _rec):
        dbapi_conn.isolation_level = None  # we issue BEGIN ourselves
        cur = dbapi_conn.cursor()
        cur.execute("PRAGMA journal_mode=WAL")
        cur.execute("PRAGMA busy_timeout=30000")
        cur.execute("PRAGMA foreign_keys=ON")
        cur.close()

    @event.listens_for(engine, "begin")
    def _sqlite_begin(conn):
        # take the write lock up-front: writers are fully serialised
        conn.exec_driver_sql("BEGIN IMMEDIATE")
else:
    engine = create_engine(DB_URL, pool_size=10, max_overflow=20, pool_pre_ping=True)

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS users (
        id TEXT PRIMARY KEY,
        email TEXT NOT NULL UNIQUE,
        name TEXT NOT NULL,
        password_hash TEXT NOT NULL,
        created_at BIGINT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS sessions (
        token_hash TEXT PRIMARY KEY,
        user_id TEXT NOT NULL REFERENCES users(id),
        expires_at BIGINT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS events (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        venue TEXT NOT NULL DEFAULT '',
        starts_at TEXT NOT NULL DEFAULT '',
        capacity INTEGER NOT NULL CHECK (capacity > 0),
        reserved INTEGER NOT NULL DEFAULT 0,
        created_by TEXT NOT NULL,
        created_at BIGINT NOT NULL,
        CHECK (reserved >= 0 AND reserved <= capacity))""",
    """CREATE TABLE IF NOT EXISTS holds (
        id TEXT PRIMARY KEY,
        event_id TEXT NOT NULL REFERENCES events(id),
        user_id TEXT NOT NULL REFERENCES users(id),
        seats INTEGER NOT NULL CHECK (seats > 0),
        status TEXT NOT NULL CHECK (status IN ('active','confirmed','expired','cancelled')),
        expires_at BIGINT NOT NULL,
        created_at BIGINT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS bookings (
        id TEXT PRIMARY KEY,
        hold_id TEXT NOT NULL UNIQUE REFERENCES holds(id),
        event_id TEXT NOT NULL REFERENCES events(id),
        user_id TEXT NOT NULL REFERENCES users(id),
        seats INTEGER NOT NULL CHECK (seats > 0),
        status TEXT NOT NULL CHECK (status IN ('confirmed','cancelled')),
        idempotency_key TEXT NOT NULL,
        created_at BIGINT NOT NULL,
        cancelled_at BIGINT,
        UNIQUE (user_id, idempotency_key))""",
    "CREATE INDEX IF NOT EXISTS ix_holds_active ON holds (status, expires_at)",
    "CREATE INDEX IF NOT EXISTS ix_holds_event ON holds (event_id, status)",
    "CREATE INDEX IF NOT EXISTS ix_holds_user ON holds (user_id, created_at)",
    "CREATE INDEX IF NOT EXISTS ix_bookings_event ON bookings (event_id, status)",
    "CREATE INDEX IF NOT EXISTS ix_bookings_user ON bookings (user_id, created_at)",
]


def now_ms():
    return int(time.time() * 1000)


def new_id():
    return uuid.uuid4().hex


class ApiError(Exception):
    def __init__(self, status, code, message, **extra):
        self.status, self.code, self.message, self.extra = status, code, message, extra


def err(status, code, message, **extra):
    return status, {"error": code, "message": message, **extra}


# --------------------------------------------------------------------------- db helpers
def init_db():
    with engine.begin() as conn:
        if not IS_SQLITE:  # several gunicorn workers boot at once: serialise schema creation + seeding
            conn.execute(text("SELECT pg_advisory_xact_lock(727274)"))
        for stmt in SCHEMA:
            conn.execute(text(stmt))
        seed_if_empty(conn)


def expire_due(conn, event_id=None):
    """Lazy expiry: flip overdue active holds to 'expired' and return seats.

    Each hold is released by a conditional UPDATE; only the transaction whose
    UPDATE actually changed the row decrements the counter, so concurrent
    sweepers / readers can never return the same seats twice.
    """
    now = now_ms()
    q = "SELECT id, event_id, seats FROM holds WHERE status='active' AND expires_at <= :now"
    params = {"now": now}
    if event_id:
        q += " AND event_id = :e"
        params["e"] = event_id
    q += " ORDER BY event_id, id"
    released = 0
    for h in conn.execute(text(q), params).fetchall():
        r = conn.execute(
            text("UPDATE holds SET status='expired' WHERE id=:id AND status='active' AND expires_at<=:now"),
            {"id": h.id, "now": now},
        )
        if r.rowcount == 1:
            conn.execute(text("UPDATE events SET reserved = reserved - :s WHERE id=:e"), {"s": h.seats, "e": h.event_id})
            released += 1
    return released


def hold_json(h, now=None):
    now = now or now_ms()
    d = {
        "id": h.id, "event_id": h.event_id, "seats": h.seats, "status": h.status,
        "expires_at": h.expires_at, "created_at": h.created_at,
        "ttl_remaining_seconds": max(0, round((h.expires_at - now) / 1000, 1)) if h.status == "active" else 0,
    }
    for k in ("event_name",):
        if k in h._mapping:
            d[k] = h._mapping[k]
    return d


def booking_json(b):
    m = b._mapping
    d = {
        "id": m["id"], "hold_id": m["hold_id"], "event_id": m["event_id"], "seats": m["seats"],
        "status": m["status"], "idempotency_key": m["idempotency_key"], "created_at": m["created_at"],
        "cancelled_at": m["cancelled_at"],
    }
    if "event_name" in m:
        d["event_name"] = m["event_name"]
    return d


EVENT_SELECT = """
SELECT e.id, e.name, e.description, e.venue, e.starts_at, e.capacity, e.reserved, e.created_by, e.created_at,
  COALESCE((SELECT SUM(h.seats) FROM holds h WHERE h.event_id=e.id AND h.status='active'),0) AS active_holds,
  COALESCE((SELECT SUM(b.seats) FROM bookings b WHERE b.event_id=e.id AND b.status='confirmed'),0) AS confirmed_bookings
FROM events e"""


def event_json(r):
    m = r._mapping
    ah, cb = int(m["active_holds"]), int(m["confirmed_bookings"])
    return {
        "id": m["id"], "name": m["name"], "description": m["description"], "venue": m["venue"],
        "starts_at": m["starts_at"], "capacity": m["capacity"],
        "active_holds": ah, "confirmed_bookings": cb,
        "available": m["capacity"] - ah - cb,           # G5 formula, from the rows
        "reserved_counter": m["reserved"],               # what the DB enforces against
        "created_at": m["created_at"],
    }


# --------------------------------------------------------------------------- app
app = Flask(__name__, static_folder="static", static_url_path="/static")
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)
app.config["MAX_CONTENT_LENGTH"] = 64 * 1024


@app.errorhandler(ApiError)
def _api_error(e):
    return jsonify({"error": e.code, "message": e.message, **e.extra}), e.status


@app.errorhandler(404)
def _404(_e):
    return jsonify({"error": "not_found", "message": "No such route"}), 404


@app.errorhandler(405)
def _405(_e):
    return jsonify({"error": "method_not_allowed", "message": "Method not allowed"}), 405


@app.errorhandler(413)
def _413(_e):
    return jsonify({"error": "too_large", "message": "Request body too large"}), 413


def body():
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else {}


def int_field(data, name, lo, hi):
    v = data.get(name)
    if isinstance(v, bool) or not isinstance(v, int):
        if isinstance(v, str) and v.strip().lstrip("-").isdigit():
            v = int(v)
        else:
            raise ApiError(400, "invalid_field", f"'{name}' must be an integer between {lo} and {hi}")
    if not (lo <= v <= hi):
        raise ApiError(400, "invalid_field", f"'{name}' must be an integer between {lo} and {hi}")
    return v


def _token_hash(tok):
    return hashlib.sha256(tok.encode()).hexdigest()


def _issue_session(conn, user_id):
    tok = secrets.token_urlsafe(32)
    conn.execute(
        text("INSERT INTO sessions (token_hash, user_id, expires_at) VALUES (:t,:u,:x)"),
        {"t": _token_hash(tok), "u": user_id, "x": now_ms() + SESSION_TTL_MS},
    )
    return tok


def _auth_response(user, token, status=200):
    resp = make_response(jsonify({"user": user, "token": token}), status)
    resp.set_cookie("session", token, max_age=SESSION_TTL_MS // 1000, httponly=True,
                    samesite="Lax", secure=request.is_secure, path="/")
    return resp


def login_required(fn):
    @wraps(fn)
    def wrapper(*a, **kw):
        h = request.headers.get("Authorization", "")
        tok = h[7:].strip() if h.lower().startswith("bearer ") else request.cookies.get("session")
        if not tok:
            raise ApiError(401, "unauthenticated", "Sign in required")
        with engine.begin() as conn:
            u = conn.execute(
                text("SELECT u.id, u.email, u.name FROM sessions s JOIN users u ON u.id=s.user_id "
                     "WHERE s.token_hash=:t AND s.expires_at>:n"),
                {"t": _token_hash(tok), "n": now_ms()},
            ).first()
        if not u:
            raise ApiError(401, "unauthenticated", "Session invalid or expired")
        g.user = {"id": u.id, "email": u.email, "name": u.name}
        g.token_hash = _token_hash(tok)
        return fn(*a, **kw)
    return wrapper


# --------------------------------------------------------------------------- auth routes
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


@app.post("/api/auth/signup")
def signup():
    d = body()
    email = str(d.get("email", "")).strip().lower()
    name = str(d.get("name", "")).strip()
    pw = d.get("password", "")
    if not EMAIL_RE.match(email) or len(email) > 200:
        raise ApiError(400, "invalid_email", "Enter a valid email address")
    if not (1 <= len(name) <= 80):
        raise ApiError(400, "invalid_name", "Name is required (max 80 characters)")
    if not isinstance(pw, str) or not (8 <= len(pw) <= 200):
        raise ApiError(400, "invalid_password", "Password must be 8-200 characters")
    uid = new_id()
    try:
        with engine.begin() as conn:
            conn.execute(
                text("INSERT INTO users (id,email,name,password_hash,created_at) VALUES (:i,:e,:n,:p,:c)"),
                {"i": uid, "e": email, "n": name, "p": generate_password_hash(pw, method="pbkdf2:sha256"), "c": now_ms()},
            )
            tok = _issue_session(conn, uid)
    except IntegrityError:
        raise ApiError(409, "email_taken", "An account with this email already exists")
    return _auth_response({"id": uid, "email": email, "name": name}, tok, 201)


@app.post("/api/auth/login")
def login():
    d = body()
    email = str(d.get("email", "")).strip().lower()
    pw = d.get("password", "")
    with engine.begin() as conn:
        u = conn.execute(text("SELECT id,email,name,password_hash FROM users WHERE email=:e"), {"e": email}).first()
        if not u or not isinstance(pw, str) or not check_password_hash(u.password_hash, pw):
            raise ApiError(401, "bad_credentials", "Incorrect email or password")
        tok = _issue_session(conn, u.id)
    return _auth_response({"id": u.id, "email": u.email, "name": u.name}, tok)


@app.post("/api/auth/logout")
@login_required
def logout():
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM sessions WHERE token_hash=:t"), {"t": g.token_hash})
    resp = make_response(jsonify({"ok": True}))
    resp.delete_cookie("session", path="/")
    return resp


@app.get("/api/me")
@login_required
def me():
    return jsonify({"user": g.user})


# --------------------------------------------------------------------------- events
@app.post("/api/events")
@login_required
def create_event():
    d = body()
    name = str(d.get("name", "")).strip()
    if not (1 <= len(name) <= 120):
        raise ApiError(400, "invalid_name", "Event name is required (max 120 characters)")
    capacity = int_field(d, "capacity", 1, 1_000_000)
    desc = str(d.get("description", ""))[:1000]
    venue = str(d.get("venue", ""))[:200]
    starts = str(d.get("starts_at", ""))[:40]
    eid = new_id()
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO events (id,name,description,venue,starts_at,capacity,reserved,created_by,created_at) "
                 "VALUES (:i,:n,:d,:v,:s,:c,0,:u,:t)"),
            {"i": eid, "n": name, "d": desc, "v": venue, "s": starts, "c": capacity, "u": g.user["id"], "t": now_ms()},
        )
        r = conn.execute(text(EVENT_SELECT + " WHERE e.id=:i"), {"i": eid}).first()
    return jsonify({"event": event_json(r)}), 201


@app.get("/api/events")
@login_required
def list_events():
    with engine.begin() as conn:
        expire_due(conn)
        rows = conn.execute(text(EVENT_SELECT + " ORDER BY e.starts_at, e.created_at")).fetchall()
    return jsonify({"events": [event_json(r) for r in rows], "server_time": now_ms(), "hold_ttl_seconds": HOLD_TTL})


@app.get("/api/events/<eid>")
@login_required
def get_event(eid):
    with engine.begin() as conn:
        expire_due(conn, eid)
        r = conn.execute(text(EVENT_SELECT + " WHERE e.id=:i"), {"i": eid}).first()
    if not r:
        raise ApiError(404, "event_not_found", "No such event")
    return jsonify({"event": event_json(r), "server_time": now_ms()})


@app.get("/api/events/<eid>/reconcile")
@login_required
def reconcile(eid):
    """G5: show the books. available = capacity - active_holds - confirmed_bookings."""
    with engine.begin() as conn:
        expire_due(conn, eid)
        r = conn.execute(text(EVENT_SELECT + " WHERE e.id=:i"), {"i": eid}).first()
    if not r:
        raise ApiError(404, "event_not_found", "No such event")
    e = event_json(r)
    ok = e["reserved_counter"] == e["active_holds"] + e["confirmed_bookings"] and e["available"] >= 0
    return jsonify({
        "event_id": eid, "capacity": e["capacity"], "active_holds": e["active_holds"],
        "confirmed_bookings": e["confirmed_bookings"], "available": e["available"],
        "reserved_counter": e["reserved_counter"], "consistent": ok,
    })


# --------------------------------------------------------------------------- holds
@app.post("/api/events/<eid>/holds")
@login_required
def create_hold(eid):
    seats = int_field(body(), "seats", 1, MAX_PER_HOLD)
    problem = None
    hold = None
    with engine.begin() as conn:
        now = now_ms()
        expire_due(conn, eid)
        # The atomic claim. Row-locks the event, succeeds only if seats remain.
        r = conn.execute(
            text("UPDATE events SET reserved = reserved + :n WHERE id=:id AND reserved + :n <= capacity"),
            {"n": seats, "id": eid},
        )
        if r.rowcount == 0:
            ev = conn.execute(text("SELECT capacity, reserved FROM events WHERE id=:id"), {"id": eid}).first()
            if not ev:
                problem = (404, "event_not_found", "No such event", {})
            else:
                problem = (409, "insufficient_seats", "Not enough seats left", {"available": ev.capacity - ev.reserved})
        else:
            hid = new_id()
            conn.execute(
                text("INSERT INTO holds (id,event_id,user_id,seats,status,expires_at,created_at) "
                     "VALUES (:i,:e,:u,:s,'active',:x,:c)"),
                {"i": hid, "e": eid, "u": g.user["id"], "s": seats, "x": now + HOLD_TTL * 1000, "c": now},
            )
            hold = conn.execute(text("SELECT * FROM holds WHERE id=:i"), {"i": hid}).first()
    if problem:
        raise ApiError(*problem[:3], **problem[3])
    return jsonify({"hold": hold_json(hold), "ttl_seconds": HOLD_TTL, "server_time": now_ms()}), 201


def _confirm(hid, uid, key):
    with engine.begin() as conn:
        now = now_ms()
        ex = conn.execute(
            text("SELECT * FROM bookings WHERE user_id=:u AND idempotency_key=:k"), {"u": uid, "k": key}
        ).first()
        if ex:
            if ex.hold_id != hid:
                return err(409, "idempotency_key_reused", "This idempotency key was already used for a different hold")
            return 200, {"booking": booking_json(ex), "replayed": True}
        r = conn.execute(
            text("UPDATE holds SET status='confirmed' "
                 "WHERE id=:h AND user_id=:u AND status='active' AND expires_at>:now"),
            {"h": hid, "u": uid, "now": now},
        )
        if r.rowcount == 1:
            h = conn.execute(text("SELECT event_id, seats FROM holds WHERE id=:h"), {"h": hid}).first()
            bid = new_id()
            conn.execute(
                text("INSERT INTO bookings (id,hold_id,event_id,user_id,seats,status,idempotency_key,created_at) "
                     "VALUES (:i,:h,:e,:u,:s,'confirmed',:k,:c)"),
                {"i": bid, "h": hid, "e": h.event_id, "u": uid, "s": h.seats, "k": key, "c": now},
            )
            b = conn.execute(text("SELECT * FROM bookings WHERE id=:i"), {"i": bid}).first()
            return 201, {"booking": booking_json(b), "replayed": False}
        # not confirmed by us: work out why
        h = conn.execute(text("SELECT * FROM holds WHERE id=:h"), {"h": hid}).first()
        if not h:
            return err(404, "hold_not_found", "No such hold")
        if h.user_id != uid:
            return err(403, "forbidden", "This hold belongs to another user")
        if h.status == "confirmed":
            b = conn.execute(text("SELECT * FROM bookings WHERE hold_id=:h"), {"h": hid}).first()
            if b and b.idempotency_key == key:  # concurrent retry that lost the race
                return 200, {"booking": booking_json(b), "replayed": True}
            return 409, {"error": "already_confirmed", "message": "Hold already confirmed with a different key",
                         "booking": booking_json(b) if b else None}
        if h.status == "active":  # TTL passed, sweeper hasn't run yet
            expire_due(conn, h.event_id)
            return err(410, "hold_expired", "Hold expired; seats were released")
        if h.status == "expired":
            return err(410, "hold_expired", "Hold expired; seats were released")
        return err(409, "hold_cancelled", "Hold was cancelled")


@app.post("/api/holds/<hid>/confirm")
@login_required
def confirm_hold(hid):
    key = request.headers.get("Idempotency-Key") or body().get("idempotency_key")
    if not isinstance(key, str) or not (1 <= len(key.strip()) <= 200):
        raise ApiError(400, "idempotency_key_required",
                       "Send an Idempotency-Key header (or idempotency_key in the body), 1-200 chars")
    key = key.strip()
    for attempt in range(3):
        try:
            code, payload = _confirm(hid, g.user["id"], key)
            return jsonify(payload), code
        except IntegrityError:
            # unique(user_id, idempotency_key) / unique(hold_id) fired in a race: re-read and answer
            if attempt == 2:
                raise
    raise ApiError(500, "internal", "Unexpected state")


@app.route("/api/holds/<hid>/cancel", methods=["POST"])
@app.route("/api/holds/<hid>", methods=["DELETE"])
@login_required
def cancel_hold(hid):
    uid = g.user["id"]
    with engine.begin() as conn:
        r = conn.execute(
            text("UPDATE holds SET status='cancelled' WHERE id=:h AND user_id=:u AND status='active'"),
            {"h": hid, "u": uid},
        )
        h = conn.execute(text("SELECT * FROM holds WHERE id=:h"), {"h": hid}).first()
        if r.rowcount == 1:
            conn.execute(text("UPDATE events SET reserved = reserved - :s WHERE id=:e"), {"s": h.seats, "e": h.event_id})
            return jsonify({"hold": hold_json(h), "released_seats": h.seats})
        if not h:
            raise ApiError(404, "hold_not_found", "No such hold")
        if h.user_id != uid:
            raise ApiError(403, "forbidden", "This hold belongs to another user")
        if h.status == "confirmed":
            raise ApiError(409, "already_confirmed", "Hold is confirmed; cancel the booking instead")
        return jsonify({"hold": hold_json(h), "released_seats": 0})  # already cancelled/expired: idempotent


@app.route("/api/bookings/<bid>/cancel", methods=["POST"])
@app.route("/api/bookings/<bid>", methods=["DELETE"])
@login_required
def cancel_booking(bid):
    uid = g.user["id"]
    with engine.begin() as conn:
        r = conn.execute(
            text("UPDATE bookings SET status='cancelled', cancelled_at=:n "
                 "WHERE id=:b AND user_id=:u AND status='confirmed'"),
            {"b": bid, "u": uid, "n": now_ms()},
        )
        b = conn.execute(text("SELECT * FROM bookings WHERE id=:b"), {"b": bid}).first()
        if r.rowcount == 1:
            conn.execute(text("UPDATE events SET reserved = reserved - :s WHERE id=:e"), {"s": b.seats, "e": b.event_id})
            return jsonify({"booking": booking_json(b), "released_seats": b.seats})
        if not b:
            raise ApiError(404, "booking_not_found", "No such booking")
        if b.user_id != uid:
            raise ApiError(403, "forbidden", "This booking belongs to another user")
        return jsonify({"booking": booking_json(b), "released_seats": 0})  # already cancelled


@app.get("/api/me/bookings")
@login_required
def my_bookings():
    uid = g.user["id"]
    with engine.begin() as conn:
        expire_due(conn)
        holds = conn.execute(
            text("SELECT h.*, e.name AS event_name FROM holds h JOIN events e ON e.id=h.event_id "
                 "WHERE h.user_id=:u ORDER BY h.created_at DESC LIMIT 200"), {"u": uid}).fetchall()
        books = conn.execute(
            text("SELECT b.*, e.name AS event_name FROM bookings b JOIN events e ON e.id=b.event_id "
                 "WHERE b.user_id=:u ORDER BY b.created_at DESC LIMIT 200"), {"u": uid}).fetchall()
    now = now_ms()
    return jsonify({"holds": [hold_json(h, now) for h in holds],
                    "bookings": [booking_json(b) for b in books], "server_time": now})


@app.get("/api/config")
def config():
    return jsonify({"profile": PROFILE_KEY, **PROFILE, "hold_ttl_seconds": HOLD_TTL, "max_per_hold": MAX_PER_HOLD})


@app.get("/api/health")
def health():
    return jsonify({"ok": True, "profile": PROFILE_KEY, "hold_ttl_seconds": HOLD_TTL})


@app.get("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


# --------------------------------------------------------------------------- seed + sweeper
def seed_if_empty(conn):
    if True:
        if conn.execute(text("SELECT COUNT(*) FROM events")).scalar():
            return
        today = datetime.now(timezone(timedelta(hours=5, minutes=30))).date()
        sat = today + timedelta(days=(5 - today.weekday()) % 7 or 7)
        sun = sat + timedelta(days=1)
        d = lambda n: (today + timedelta(days=n)).isoformat()
        if PROFILE_KEY == "wonderla":
            v = PROFILE["venue"]
            rows = [
                ("General Entry - Day Pass (Sat)", "Full-day access to dry and water rides.", sat.isoformat(), v, 300),
                ("General Entry - Day Pass (Sun)", "Full-day access to dry and water rides.", sun.isoformat(), v, 300),
                ("Fast Track Entry (Sat)", "Skip the long queues on popular rides.", sat.isoformat(), v, 60),
                ("Entry + Lunch Combo (Sun)", "Day pass bundled with a meal voucher.", sun.isoformat(), v, 120),
                ("Last Seats Demo", "Only 5 tickets - try racing a friend for them.", sat.isoformat(), v, 5),
            ]
        elif PROFILE_KEY == "bus":
            rows = [
                ("Hyderabad → Bengaluru · AC Sleeper 10:30 PM", "Multi-axle Volvo, 30 berths.", d(1), "Hyderabad (MGBS) → Bengaluru (Madiwala)", 30),
                ("Hyderabad → Chennai · AC Seater 9:00 PM", "2+2 pushback seats, 40 seats.", d(1), "Hyderabad (MGBS) → Chennai (CMBT)", 40),
                ("Hyderabad → Vijayawada · Express 6:15 AM", "Non-stop express, 45 seats.", d(2), "Hyderabad (MGBS) → Vijayawada (PNBS)", 45),
                ("Guntakal → Hyderabad · Super Luxury 8:00 PM", "Overnight service, 40 seats.", d(2), "Guntakal → Hyderabad (MGBS)", 40),
                ("Last Seats Demo · Hyderabad → Pune 7:00 PM", "Only 4 seats left - race a friend.", d(1), "Hyderabad (MGBS) → Pune (Swargate)", 4),
            ]
        else:
            rows = [
                ("Dune: Part Three · 7:30 PM", "Sci-fi epic · Telugu/English · 2h 45m.", d(0), "Prasads Multiplex · Screen 1", 120),
                ("Kalki Returns · 10:00 PM", "Action · Telugu · 2h 50m.", d(0), "AMB Cinemas · Screen 3", 90),
                ("Inside Out 3 · 4:15 PM (Matinee)", "Animation · English · 1h 40m.", d(1), "PVR Inorbit · Screen 2", 60),
                ("Classic Re-release · 6:00 PM", "Cult classic, one-night screening.", sat.isoformat(), "Sudarshan 35mm · Screen 1", 50),
                ("Last Seats Demo · Premiere 9:00 PM", "Only 5 seats - race a friend.", d(1), "Prasads Multiplex · Screen 5", 5),
            ]
        for name, desc, day, venue, cap in rows:
            conn.execute(
                text("INSERT INTO events (id,name,description,venue,starts_at,capacity,reserved,created_by,created_at) "
                     "VALUES (:i,:n,:d,:v,:s,:c,0,'system',:t)"),
                {"i": new_id(), "n": name, "d": desc, "v": venue, "s": day, "c": cap, "t": now_ms()},
            )


_sweeper_started = False


def _sweep_loop():
    while True:
        time.sleep(SWEEP_EVERY)
        try:
            with engine.begin() as conn:
                expire_due(conn)
        except Exception as ex:  # keep the sweeper alive
            print("sweeper error:", ex, flush=True)


def start_sweeper():
    global _sweeper_started
    if _sweeper_started or SWEEP_EVERY <= 0:
        return
    _sweeper_started = True
    threading.Thread(target=_sweep_loop, daemon=True, name="hold-sweeper").start()


init_db()
start_sweeper()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
