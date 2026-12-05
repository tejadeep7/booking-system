# Limited-capacity booking engine: Wonderla Hyderabad · Bus · Movies

One codebase, three themed apps, chosen with `APP_PROFILE`:

| `APP_PROFILE` | App | "Event" is a… | Seat unit |
|---|---|---|---|
| `wonderla` (default) | Wonderla Hyderabad Tickets | day pass | ticket |
| `bus` | RoadRunner Bus Booking | trip | seat |
| `movie` | CineHold Movie Tickets | show | seat |

Features: sign up / log in, create event (name + fixed capacity), browse with live availability,
hold 1..10 seats with a visible countdown (TTL 120 s), idempotent confirm, cancel hold or booking,
auto-expiry, "My bookings" page, `/api/events/<id>/reconcile` to show the books.

## Run locally
```bash
pip install -r requirements.txt
APP_PROFILE=bus python app.py            # http://localhost:8000  (SQLite file bus.db)
# production-like:
APP_PROFILE=movie DATABASE_URL=postgresql://user:pw@host/db gunicorn -w 4 --threads 8 app:app
```
Env: `HOLD_TTL_SECONDS` (120), `MAX_SEATS_PER_HOLD` (10), `SWEEP_INTERVAL_SECONDS` (5), `DATABASE_URL`.

## Test the guarantees
Start a server with a short TTL, then run the black-box suite against it:
```bash
HOLD_TTL_SECONDS=3 SWEEP_INTERVAL_SECONDS=1 gunicorn -w 4 --threads 8 -b 127.0.0.1:8000 app:app &
python tests/concurrency_test.py     # BASE_URL=... to point elsewhere
```
It fires 120 users at a 50-seat event, 40 users at the last seat, 16 concurrent confirms with one key,
cross-user attacks, TTL expiry, and hold/cancel churn. Verified green on SQLite and on PostgreSQL 16 with 4 worker processes, for all three profiles.

## How each guarantee is enforced
* **G1 No oversell.** `events.reserved` = active-hold seats + confirmed seats. Every claim is one statement:
  `UPDATE events SET reserved = reserved + :n WHERE id=:id AND reserved + :n <= capacity`.
  The row lock serialises racers; `rowcount == 0` means "sold out". A schema `CHECK (reserved >= 0 AND reserved <= capacity)` is a second, independent net. No read-then-check in Python.
* **G2 Holds release themselves.** Lazy expiry on every read/hold plus a background sweeper (5 s). Release is a conditional `UPDATE holds SET status='expired' WHERE status='active' AND expires_at<=now`; only the transaction that flips the row decrements the counter, so seats return exactly once. Confirm re-checks `expires_at > now` inside its own UPDATE, so a hold cannot be confirmed late.
* **G3 Idempotent confirm.** `UNIQUE(user_id, idempotency_key)` and `UNIQUE(hold_id)` on `bookings`. A retry returns the stored booking (`200`, `replayed: true`); a race that trips the constraint is caught and re-read. A different key on an already-confirmed hold gets `409`, never a second booking.
* **G4 Owners only.** Every mutation is `... WHERE id=:id AND user_id=:me`; on a miss the server looks the row up and answers `403` (someone else's) or `404`. Nothing relies on the UI.
* **G5 Books reconcile.** `available = capacity − SUM(active holds) − SUM(confirmed bookings)` is computed from the rows themselves and returned next to the enforced counter; `/reconcile` reports `consistent: true/false`.

## API
`POST /api/auth/signup|login|logout` · `GET /api/me` · `GET/POST /api/events` · `GET /api/events/<id>` ·
`GET /api/events/<id>/reconcile` · `POST /api/events/<id>/holds {seats}` ·
`POST /api/holds/<id>/confirm` (header `Idempotency-Key`) · `POST /api/holds/<id>/cancel` (or `DELETE /api/holds/<id>`) ·
`POST /api/bookings/<id>/cancel` (or `DELETE`) · `GET /api/me/bookings` · `GET /api/config` · `GET /api/health`.
Auth: `Authorization: Bearer <token>` (returned by signup/login) or the `session` cookie.

## Deploy (Render, free tier)
1. Push this repo to GitHub (private until the deadline).
2. Render → New → Blueprint → pick the repo (`render.yaml` creates all three apps + a Postgres each; delete the ones you don't need).
3. Open the public URLs.

## Hero photo
Drop your own photo at `static/wonderla-hyd.jpg` (also `static/bus-hero.jpg`, `static/movie-hero.jpg`). Until then a themed gradient is shown. Use a photo you have the right to use.
