# PayRemind: salary and bill reminders

Reminds a user to pay their **cook, cleaner, driver and dog-walker** salaries and their **rent and electricity** bills every month. Reminders continue until the user marks the payment paid.

**Stack:** Python, FastAPI, MongoDB. The whole app is one file (`app.py`) with 14 tests. No external queue is needed: the job queue is built in Python on MongoDB.

## Run it
```bash
docker compose up --build                       # MongoDB + API -> http://localhost:8000/docs
```
or, without Docker for the API:
```bash
docker compose up -d mongo
pip install -r requirements.txt
uvicorn app:app --reload
```
Run the tests (they use an in-memory MongoDB fake, so no server is needed):
```bash
pytest -q
```

Try it in the Swagger UI at `/docs`:
1. `POST /users`
2. `POST /users/{id}/payments`
3. `POST /admin/run-scheduler?now=2026-12-05T03:31:00Z` (pretends it is that time)
4. `GET /admin/jobs` to see the queue
5. `POST /payments/{id}/paid`
6. `GET /users/{id}/notifications`

---

## 1. CRUD and data model (MongoDB)

| Collection | Document | Indexes |
|---|---|---|
| `users` | `{name, phone, timezone}` | `phone` unique |
| `payments` | `{user_id, type: STAFF/BILL, category, payee_name, amount, due_day, remind_days_before, timezone, next_remind_at, last_paid_month, active}` | `{active, next_remind_at}` for the scheduler, `user_id` for listing |
| `reminder_jobs` | **The job queue**: `{payment_id, phone, message, status, attempts, run_at, locked_until, last_error}` | `{status, run_at}` for workers, `{payment_id, remind_date}` unique (one reminder per day) |

- **Create:** validate, then compute `next_remind_at` and store it.
- **Update:** recompute the schedule, since the due day may have changed.
- **Delete:** soft delete (`active: false`), which keeps history and stops reminders.
- **Why MongoDB:** each payment is one self-contained document, and the scheduler's query is one indexed range lookup. It scales out by sharding on `user_id`.

## 2. APIs

| Method & path | What it does |
|---|---|
| `POST /users` · `GET /users/{id}` | Sign up and read a user |
| `POST /users/{id}/payments` · `GET /users/{id}/payments?type=STAFF` | Add a salary or bill, list them |
| `GET / PUT / DELETE /payments/{id}` | Read, edit or remove a payment |
| `POST /payments/{id}/paid` | Mark this month paid, stop reminders, schedule next month (safe to call twice) |
| `GET /users/{id}/notifications` | Reminders sent so far |
| `GET /admin/jobs?status=FAILED` | View the queue (ops/demo) |
| `POST /admin/run-scheduler` | Demo only: run the scheduler and workers now |

## 3. Scheduling and the job queue (pure Python + MongoDB)

Each payment stores **`next_remind_at` in UTC**. A background job runs **every minute** in two stages:

```
1. PRODUCER: find payments where active and next_remind_at <= now   (indexed, never scans all users)
             -> insert a job into reminder_jobs (status PENDING)
             -> set next_remind_at = tomorrow 9 AM user-local         (nag daily until paid)

2. WORKER:   claim a job atomically (find_one_and_update: PENDING -> PROCESSING, lock for 5 min)
             -> send it
                  success -> SENT
                  failure -> PENDING again, retried after 1, 2, 4, 8 min (exponential backoff)
                  5 failures -> FAILED (dead-letter: visible at /admin/jobs?status=FAILED)
```

- **Mark paid / delete:** queued jobs become CANCELLED, and the next reminder moves to next month.
- **Many workers at once:** each claim is atomic, so no two workers send the same job.
- **Worker crashes mid-send:** the 5-minute lock expires and another worker picks the job up.
- **No duplicate reminders:** a unique index on `(payment_id, remind_date)` allows one job per payment per day.
- **Rate limit:** each worker run sends at most N messages, so providers aren't flooded.
- **Dates:** due day 31 becomes the last day of short months. Times use the user's timezone, so DST is handled.

**Why not SQS/Redis?** MongoDB already gives a durable queue with atomic claiming. A new service would add cost and operational work without solving a problem I have at 1M users. I'd switch only if MongoDB became the bottleneck.

## 4. Services and scale (1M users)

1M users × about 6 payments gives **6M documents**, and the database handles that easily. The real load is the **9 AM burst**: most users share one timezone and many dues fall on the 1st or 5th.

| Need | Service | Why |
|---|---|---|
| Database | **MongoDB Atlas** (replica set, sharded by `user_id` later) | Simple documents, indexed range query |
| API | FastAPI containers behind a load balancer (ECS/Kubernetes) | Stateless, so it scales horizontally |
| Smoothing the burst | **`reminder_jobs` collection as the queue** + several worker processes | Durable, atomic claims, retries; no extra infrastructure. Move to SQS/Redis only if Mongo becomes the bottleneck |
| Sending | **FCM** push (free), SMS (MSG91/Twilio), WhatsApp API | Push first, with paid channels as fallback |
| Monitoring | Logs + CloudWatch/Grafana | Alert if reminders are running late or failures spike |

Two further ideas:
- Spread the 9 AM spike by adding a per-user offset of 0–30 minutes.
- Add a real JWT login (phone OTP) in place of user ids in the URL.
- Protect the `/admin` routes, or move the worker into its own process.

## 5. Validation and errors

- **Input (422):**
  - `category` must match `type` (a cook is STAFF, rent is a BILL)
  - `amount` must be above 0 and within a sanity limit
  - `due_day` must be 1–31
  - `remind_days_before` must be 0–10
  - phone must be in E.164 format (`+91…`)
  - timezone must be a real one
- **Not found (404):** unknown or malformed ids.
- **Conflict (409):** duplicate phone, caught by the unique index.
- **Robustness:**
  - Marking paid twice is safe.
  - Atomic claims and a unique index prevent double reminders.
  - Failed sends retry with backoff, then go to FAILED for investigation.
  - Scheduler errors are logged and the loop keeps running.
  - pymongo calls run off the async event loop.
