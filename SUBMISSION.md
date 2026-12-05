# Submission form: answers to paste

* **Project:** Limited-capacity booking engine (Wonderla Hyderabad tickets; bus and movie variants from the same engine)
* **Live link:** <paste your Render URL(s)>
* **GitHub repo:** <paste link; keep private until the deadline, then make public>
* **PROMPTS.md:** in repo root (add your own prompts as you go)
* **Stack:** Python/Flask, SQLAlchemy Core, PostgreSQL (SQLite for local), gunicorn, vanilla JS front end
* **How oversell is prevented (G1):** conditional `UPDATE events SET reserved = reserved + :n WHERE reserved + :n <= capacity` (row lock) + `CHECK (reserved <= capacity)`
* **Expiry (G2):** lazy expiry on every read/hold + 5 s background sweeper, conditional status flip so seats return exactly once
* **Idempotency (G3):** `UNIQUE(user_id, idempotency_key)` and `UNIQUE(hold_id)`; retry returns stored booking
* **Ownership (G4):** `WHERE user_id = :me` on every mutation, 403/404 server-side
* **Reconcile (G5):** `/api/events/<id>/reconcile`; `available = capacity − active_holds − confirmed_bookings`
* **Test evidence:** `python tests/concurrency_test.py` → ALL CHECKS PASSED (SQLite and PostgreSQL 16, 4 workers)
