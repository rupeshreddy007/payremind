# PayRemind: salary and bill reminders

Reminds a user to pay their **cook, cleaner, driver and dog-walker** salaries and their **rent and electricity** bills every month. Reminders continue until the user marks the payment paid.

**Stack:** Python, FastAPI, MongoDB. The whole app is one file (`app.py`, about 300 lines) with 10 tests.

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
4. `POST /payments/{id}/paid`
5. `GET /users/{id}/notifications`

---

## 1. CRUD and data model (MongoDB)

| Collection | Document | Indexes |
|---|---|---|
| `users` | `{name, phone, timezone}` | `phone` unique |
| `payments` | `{user_id, type: STAFF/BILL, category, payee_name, amount, due_day, remind_days_before, timezone, next_remind_at, last_paid_month, active}` | `{active, next_remind_at}` for the scheduler, `user_id` for listing |
| `notifications` | `{payment_id, user_id, message, sent_at}`, the record of what was sent | `{user_id, sent_at}` |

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
| `POST /admin/run-scheduler` | Demo only: run the scheduler now |

## 3. Scheduling

Each payment stores **`next_remind_at` in UTC**. A background job runs **every minute**:

```
find payments where active = true and next_remind_at <= now      (indexed)
  -> send reminder
  -> set next_remind_at = tomorrow 9 AM in the user's timezone   (keep nagging until paid)
mark paid -> next_remind_at = next month's (due date - N days) at 9 AM
```

- The scheduler **never scans all 1M users**. It only touches the documents due in that minute.
- Due day 31 becomes the last day in short months (Feb 28/29, Apr 30). Times are computed in the user's timezone, so DST is handled.
- **No double sends:** each reminder is claimed with a conditional update (`update where _id = X and next_remind_at = <value I read>`). If two scheduler instances race, only one update matches.

## 4. Services and scale (1M users)

1M users × about 6 payments gives **6M documents**, and the database handles that easily. The real load is the **9 AM burst**: most users share one timezone and many dues fall on the 1st or 5th.

| Need | Service | Why |
|---|---|---|
| Database | **MongoDB Atlas** (replica set, sharded by `user_id` later) | Simple documents, indexed range query |
| API | FastAPI containers behind a load balancer (ECS/Kubernetes) | Stateless, so it scales horizontally |
| Smoothing the burst | **SQS/RabbitMQ queue** between the scheduler and the senders | The scheduler enqueues, and workers send at the provider's rate limit |
| Rate limits, OTP | **Redis** | Token bucket per SMS/WhatsApp provider |
| Sending | **FCM** push (free), SMS (MSG91/Twilio), WhatsApp API | Push first, with paid channels as fallback |
| Monitoring | Logs + CloudWatch/Grafana | Alert if reminders are running late or failures spike |

Two further ideas:
- Spread the 9 AM spike by adding a per-user offset of 0–30 minutes.
- Add a real JWT login (phone OTP) in place of user ids in the URL.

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
  - Conditional updates prevent double reminders.
  - Scheduler errors are logged and the loop keeps running.
  - pymongo calls run off the async event loop.
