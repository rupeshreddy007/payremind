"""
PayRemind (simple version): reminds users to pay staff salaries and monthly bills.
Stack: FastAPI + MongoDB (pymongo).

Run:   docker compose up -d mongo          # or any MongoDB at MONGO_URL
       pip install -r requirements.txt
       uvicorn app:app --reload            # open http://localhost:8000/docs

How scheduling works (the key idea):
  Every payment document stores `next_remind_at` (UTC). A background loop runs
  every minute and asks ONE indexed question:
      "which active payments have next_remind_at <= now?"
  For each one it sends the reminder and moves next_remind_at forward.
  So we never scan all users; we only touch what is due right now.

Reminder rule:
  Start reminding `remind_days_before` days before the due date at 9 AM (user's
  timezone), then remind every day at 9 AM until the user marks it paid.
  When paid, jump to next month's reminder.
"""
import asyncio
import calendar
import os
from contextlib import asynccontextmanager
from datetime import date, datetime, time, timedelta, timezone
from typing import Literal, Optional
from zoneinfo import ZoneInfo

from bson import ObjectId
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, field_validator, model_validator
from pymongo import ASCENDING, DESCENDING, MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError

MONGO_URL = os.environ.get("MONGO_URL", "mongodb://localhost:27017")
DB_NAME = os.environ.get("DB_NAME", "payremind")
REMIND_HOUR = 9
CATEGORIES = {"STAFF": {"cook", "cleaner", "driver", "dog_walker"},
              "BILL": {"rent", "electricity"}}


# ----------------------------------------------------------------- database
# Collections:
#   users          {_id, name, phone (unique), timezone}
#   payments       {_id, user_id, type, category, payee_name, amount, due_day,
#                   remind_days_before, timezone, next_remind_at, last_paid_month, active}
#   notifications  {_id, payment_id, user_id, message, sent_at}
_db = None


def get_db():
    global _db
    if _db is None:
        # tz_aware=True: datetimes come back as UTC-aware, so comparisons are safe
        _db = MongoClient(MONGO_URL, tz_aware=True, serverSelectionTimeoutMS=5000)[DB_NAME]
    return _db


def init_db():
    db = get_db()
    db.users.create_index("phone", unique=True)
    # The scheduler's query: active payments whose next_remind_at has passed
    db.payments.create_index([("active", ASCENDING), ("next_remind_at", ASCENDING)])
    db.payments.create_index("user_id")
    db.notifications.create_index([("user_id", ASCENDING), ("sent_at", DESCENDING)])


def oid(value: str) -> ObjectId:
    """Turn a path id into an ObjectId; a malformed id is simply 'not found'."""
    if not ObjectId.is_valid(value):
        raise HTTPException(404, "not found")
    return ObjectId(value)


def out(doc: dict) -> dict:
    """Mongo document -> JSON-friendly dict (ObjectIds as strings)."""
    return {("id" if k == "_id" else k): (str(v) if isinstance(v, ObjectId) else v) for k, v in doc.items()}


# ----------------------------------------------------------------- date logic
def due_date_in(year: int, month: int, due_day: int) -> date:
    """due_day 31 in February becomes Feb 28/29."""
    last_day = calendar.monthrange(year, month)[1]
    return date(year, month, min(due_day, last_day))


def next_month(d: date) -> tuple[int, int]:
    return (d.year + 1, 1) if d.month == 12 else (d.year, d.month + 1)


def at_9am_utc(day: date, tz: str) -> datetime:
    local = datetime.combine(day, time(REMIND_HOUR), tzinfo=ZoneInfo(tz))
    return local.astimezone(timezone.utc)


def first_reminder(due_day: int, days_before: int, tz: str, now: datetime, skip_month: Optional[str] = None) -> datetime:
    """Earliest reminder time for the next unpaid month."""
    today = now.astimezone(ZoneInfo(tz)).date()
    year, month = today.year, today.month
    while True:
        due = due_date_in(year, month, due_day)
        if f"{year:04d}-{month:02d}" != skip_month and due >= today:
            start = at_9am_utc(due - timedelta(days=days_before), tz)
            return max(start, now)          # if the window already started, remind right away
        year, month = next_month(date(year, month, 1))


# ----------------------------------------------------------------- validation
class UserIn(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    phone: str = Field(pattern=r"^\+[1-9]\d{9,14}$", examples=["+919812345678"])
    timezone: str = "Asia/Kolkata"

    @field_validator("timezone")
    @classmethod
    def valid_tz(cls, v):
        try:
            ZoneInfo(v)
        except Exception:
            raise ValueError("unknown timezone")
        return v


class PaymentIn(BaseModel):
    type: Literal["STAFF", "BILL"]
    category: str
    payee_name: str = Field(min_length=1, max_length=80)
    amount: int = Field(gt=0, le=10_000_000)
    due_day: int = Field(ge=1, le=31)
    remind_days_before: int = Field(2, ge=0, le=10)

    @model_validator(mode="after")
    def category_matches_type(self):
        if self.category not in CATEGORIES[self.type]:
            raise ValueError(f"category for {self.type} must be one of {sorted(CATEGORIES[self.type])}")
        return self


# ----------------------------------------------------------------- scheduler
def send_notification(phone: str, message: str):
    """Swap this for FCM push / SMS / WhatsApp in production."""
    print(f"[NOTIFY] {phone}: {message}", flush=True)


def run_scheduler_once(now: Optional[datetime] = None) -> int:
    now = now or datetime.now(timezone.utc)
    db = get_db()
    sent = 0
    due = db.payments.find({"active": True, "next_remind_at": {"$lte": now}}).sort("next_remind_at", 1).limit(1000)
    for p in list(due):
        tz = p["timezone"]
        local_today = now.astimezone(ZoneInfo(tz)).date()
        # Next reminder: tomorrow 9 AM in the user's timezone (keep nagging until paid).
        nxt = at_9am_utc(local_today + timedelta(days=1), tz)
        # Claim it atomically: the update only matches if nobody moved next_remind_at
        # since we read it, so two scheduler instances can't both send it.
        claimed = db.payments.update_one(
            {"_id": p["_id"], "next_remind_at": p["next_remind_at"], "active": True},
            {"$set": {"next_remind_at": nxt}})
        if claimed.modified_count == 0:
            continue
        due_date = due_date_in(local_today.year, local_today.month, p["due_day"])
        if due_date < local_today - timedelta(days=20):      # reminder window spans month end
            due_date = due_date_in(*next_month(local_today), p["due_day"])
        days = (due_date - local_today).days
        when = "today" if days == 0 else (f"in {days} day(s)" if days > 0 else f"OVERDUE by {-days} day(s)")
        msg = f"Pay {p['payee_name']} ({p['category']}) Rs {p['amount']} - due {when} ({due_date})"
        user = db.users.find_one({"_id": p["user_id"]})
        send_notification(user["phone"], msg)
        db.notifications.insert_one({"payment_id": p["_id"], "user_id": p["user_id"],
                                     "message": msg, "sent_at": now})
        sent += 1
    return sent


async def scheduler_loop():
    while True:
        try:
            await asyncio.to_thread(run_scheduler_once)   # pymongo is blocking: keep it off the event loop
        except Exception as e:                            # never let one bad run kill the loop
            print(f"[SCHEDULER ERROR] {e}", flush=True)
        await asyncio.sleep(60)


@asynccontextmanager
async def lifespan(app):
    init_db()
    task = asyncio.create_task(scheduler_loop())
    yield
    task.cancel()


app = FastAPI(title="PayRemind (simple, MongoDB)", lifespan=lifespan)


# ----------------------------------------------------------------- helpers
def get_user(user_id: str) -> dict:
    u = get_db().users.find_one({"_id": oid(user_id)})
    if not u:
        raise HTTPException(404, "user not found")
    return u


def get_payment(payment_id: str) -> dict:
    p = get_db().payments.find_one({"_id": oid(payment_id), "active": True})
    if not p:
        raise HTTPException(404, "payment not found")
    return p


# ----------------------------------------------------------------- APIs
@app.post("/users", status_code=201)
def create_user(body: UserIn):
    try:
        res = get_db().users.insert_one(body.model_dump())
    except DuplicateKeyError:
        raise HTTPException(409, "phone already registered")
    return out(get_db().users.find_one({"_id": res.inserted_id}))


@app.get("/users/{user_id}")
def read_user(user_id: str):
    return out(get_user(user_id))


@app.post("/users/{user_id}/payments", status_code=201)
def create_payment(user_id: str, body: PaymentIn):
    user = get_user(user_id)
    now = datetime.now(timezone.utc)
    doc = {**body.model_dump(), "user_id": user["_id"], "timezone": user["timezone"],
           "next_remind_at": first_reminder(body.due_day, body.remind_days_before, user["timezone"], now),
           "last_paid_month": None, "active": True}
    res = get_db().payments.insert_one(doc)
    return out(get_db().payments.find_one({"_id": res.inserted_id}))


@app.get("/users/{user_id}/payments")
def list_payments(user_id: str, type: Optional[Literal["STAFF", "BILL"]] = None):
    user = get_user(user_id)
    query = {"user_id": user["_id"], "active": True}
    if type:
        query["type"] = type
    return [out(p) for p in get_db().payments.find(query).sort("due_day", 1)]


@app.get("/payments/{payment_id}")
def read_payment(payment_id: str):
    return out(get_payment(payment_id))


@app.put("/payments/{payment_id}")
def update_payment(payment_id: str, body: PaymentIn):
    p = get_payment(payment_id)
    now = datetime.now(timezone.utc)
    # due day may have changed -> recompute the schedule (skip a month already paid)
    nxt = first_reminder(body.due_day, body.remind_days_before, p["timezone"], now, p["last_paid_month"])
    updated = get_db().payments.find_one_and_update(
        {"_id": p["_id"], "active": True},
        {"$set": {**body.model_dump(), "next_remind_at": nxt}},
        return_document=ReturnDocument.AFTER)
    return out(updated)


@app.delete("/payments/{payment_id}", status_code=204)
def delete_payment(payment_id: str):
    p = get_payment(payment_id)
    # soft delete: keeps the history, and the scheduler ignores inactive documents
    get_db().payments.update_one({"_id": p["_id"]}, {"$set": {"active": False, "next_remind_at": None}})


@app.post("/payments/{payment_id}/paid")
def mark_paid(payment_id: str):
    """Stop this month's reminders and schedule next month's."""
    p = get_payment(payment_id)
    now = datetime.now(timezone.utc)
    today = now.astimezone(ZoneInfo(p["timezone"])).date()
    # The month being paid is the one whose due date is nearest (handles paying a few days early/late).
    this_due = due_date_in(today.year, today.month, p["due_day"])
    if this_due < today - timedelta(days=15):
        this_due = due_date_in(*next_month(today), p["due_day"])
    month = this_due.strftime("%Y-%m")
    if p["last_paid_month"] == month:
        return {**out(p), "message": "already marked paid for " + month}   # safe to call twice
    nxt = first_reminder(p["due_day"], p["remind_days_before"], p["timezone"], now, skip_month=month)
    updated = get_db().payments.find_one_and_update(
        {"_id": p["_id"]}, {"$set": {"last_paid_month": month, "next_remind_at": nxt}},
        return_document=ReturnDocument.AFTER)
    return out(updated)


@app.get("/users/{user_id}/notifications")
def list_notifications(user_id: str):
    user = get_user(user_id)
    cur = get_db().notifications.find({"user_id": user["_id"]}).sort("sent_at", -1).limit(50)
    return [out(n) for n in cur]


@app.post("/admin/run-scheduler")
def trigger_scheduler(now: Optional[datetime] = None):
    """For demos: run the scheduler now, optionally pretending it is another time."""
    if now and now.tzinfo is None:
        raise HTTPException(422, "now must include a timezone, e.g. 2026-12-05T03:31:00Z")
    return {"reminders_sent": run_scheduler_once(now)}
