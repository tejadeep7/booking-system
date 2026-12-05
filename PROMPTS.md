# PROMPTS.md: where the AI was wrong and what I did about it

**Add your own prompts and corrections here as you work; the judges want your real log.**
Below are only problems that actually occurred while building and testing this project with an AI assistant.

## Prompt: "Build the booking backend for limited-capacity events; G1-G5 must hold under load"
Design decisions the AI made up front (not mistakes, but worth defending in review):
- Inventory is one counter row per event claimed by `UPDATE ... WHERE reserved + :n <= capacity`, checked via `rowcount`, plus a `CHECK` constraint, instead of reading availability in Python.
- SQLite uses `BEGIN IMMEDIATE` so writers serialise; Postgres relies on the row lock.
- Confirm is protected by `UNIQUE(user_id, idempotency_key)` and `UNIQUE(hold_id)`, with `IntegrityError` caught and retried.

## Things the AI got wrong, and the fixes
1. **Postgres driver (found by running the suite on real Postgres).** The AI passed `postgresql://` URLs through unchanged. The installed SQLAlchemy defaulted to the psycopg3 driver, and every gunicorn worker crashed at boot with `No module named 'psycopg'`. It had only ever been tested on SQLite.
   Fix: normalise `postgres://` and `postgresql://` to `postgresql+psycopg2://`, then re-ran all checks on Postgres 16.
2. **Boot race with several workers (found while fixing #1).** Each worker ran `CREATE TABLE IF NOT EXISTS` and the seed insert at import time, which can collide or double-seed under Postgres.
   Fix: schema creation and seeding run in one transaction behind `pg_advisory_xact_lock`. Verified exactly 5 seed events with 4 workers.
3. **UI bug.** Events created without a date rendered "Invalid Date" (seen in a screenshot).
   Fix: show "Date TBA" when empty.
4. **Hero photo.** The AI could not download a photo of Wonderla Hyderabad (sandbox network allowlist) and image search returned only previews. I did not let it hot-link a third-party image.
   Fix: a `static/wonderla-hyd.jpg` slot with a gradient fallback; I add my own photo.

## Verification I ran (not AI claims)
`python tests/concurrency_test.py`: 120 users racing for 50 seats, 40 users for the last seat, 16 parallel confirms on one key, cross-user attacks, TTL expiry, hold/cancel churn. Green on SQLite and on PostgreSQL 16 with 4 worker processes, for the wonderla, bus and movie profiles.
