from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

import mongomock

import app as A


@pytest.fixture()
def client(tmp_path, monkeypatch):
    # In-memory MongoDB fake so tests run without a server
    monkeypatch.setattr(A, "_db", mongomock.MongoClient(tz_aware=True)["test"])
    with TestClient(A.app) as c:
        yield c


@pytest.fixture()
def user(client):
    return client.post("/users", json={"name": "Asha", "phone": "+919812345678"}).json()


def cook(**kw):
    return {"type": "STAFF", "category": "cook", "payee_name": "Ramesh", "amount": 15000, "due_day": 5, **kw}


def test_due_day_31_in_february():
    assert A.due_date_in(2027, 2, 31) == date(2027, 2, 28)


def test_reminder_is_9am_local_time():
    now = datetime(2026, 11, 1, tzinfo=timezone.utc)
    # due Dec 5, remind 2 days before -> Dec 3 09:00 IST = 03:30 UTC
    assert A.first_reminder(5, 2, "Asia/Kolkata", now) == datetime(2026, 11, 3, 3, 30, tzinfo=timezone.utc)


def test_crud(client, user):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    assert client.get(f"/payments/{p['id']}").json()["payee_name"] == "Ramesh"
    r = client.put(f"/payments/{p['id']}", json=cook(amount=16000))
    assert r.json()["amount"] == 16000
    assert len(client.get(f"/users/{user['id']}/payments").json()) == 1
    assert client.delete(f"/payments/{p['id']}").status_code == 204
    assert client.get(f"/payments/{p['id']}").status_code == 404


@pytest.mark.parametrize("bad", [{"category": "rent"}, {"amount": 0}, {"due_day": 32}, {"type": "OTHER"}])
def test_validation(client, user, bad):
    assert client.post(f"/users/{user['id']}/payments", json=cook(**bad)).status_code == 422


def test_errors(client, user):
    assert client.post("/users", json={"name": "X", "phone": "+919812345678"}).status_code == 409
    assert client.post("/users", json={"name": "X", "phone": "12345"}).status_code == 422
    assert client.post("/users/000000000000000000000000/payments", json=cook()).status_code == 404
    assert client.get("/payments/not-an-id").status_code == 404


def test_scheduler_sends_once_then_daily_until_paid(client, user):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    t = datetime.fromisoformat(p["next_remind_at"])
    assert A.run_scheduler_once(t) == {"queued": 1, "sent": 1, "retry": 0, "failed": 0}
    assert A.run_scheduler_once(t)["queued"] == 0                  # no duplicate
    assert A.run_scheduler_once(t + timedelta(days=1))["sent"] == 1   # next day nags again
    client.post(f"/payments/{p['id']}/paid")
    assert A.run_scheduler_once(t + timedelta(days=2))["queued"] == 0  # paid -> silent
    nxt = datetime.fromisoformat(client.get(f"/payments/{p['id']}").json()["next_remind_at"])
    assert nxt > t + timedelta(days=20)                # moved to next month
    assert len(client.get(f"/users/{user['id']}/notifications").json()) == 2


def test_failed_send_retries_with_backoff_then_fails(client, user, monkeypatch):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    t = datetime.fromisoformat(p["next_remind_at"])

    def broken(phone, msg):
        raise RuntimeError("SMS provider down")
    monkeypatch.setattr(A, "send_notification", broken)

    assert A.run_scheduler_once(t)["retry"] == 1
    job = client.get("/admin/jobs").json()[0]
    assert job["status"] == "PENDING" and job["attempts"] == 1 and "provider down" in job["last_error"]
    assert A.process_jobs(t)["retry"] == 0             # backoff: not retried immediately
    for i in range(1, A.MAX_ATTEMPTS):                  # jump past each backoff
        stats = A.process_jobs(t + timedelta(minutes=20 * i))
    assert stats["failed"] == 1
    assert client.get("/admin/jobs?status=FAILED").json()[0]["attempts"] == A.MAX_ATTEMPTS


def test_recovers_from_transient_failure(client, user, monkeypatch):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    t = datetime.fromisoformat(p["next_remind_at"])
    calls = []

    def flaky(phone, msg):
        calls.append(msg)
        if len(calls) == 1:
            raise RuntimeError("timeout")
    monkeypatch.setattr(A, "send_notification", flaky)
    assert A.run_scheduler_once(t)["retry"] == 1
    assert A.process_jobs(t + timedelta(minutes=2))["sent"] == 1


def test_crashed_worker_job_is_picked_up_again(client, user):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    t = datetime.fromisoformat(p["next_remind_at"])
    A.enqueue_due_reminders(t)
    assert A.claim_next_job(t) is not None              # worker claims it, then "crashes"
    assert A.claim_next_job(t) is None                  # locked: nobody else takes it
    later = t + timedelta(minutes=A.LOCK_MINUTES + 1)
    assert A.process_jobs(later)["sent"] == 1           # lock expired -> retried


def test_paying_cancels_queued_job(client, user):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    t = datetime.fromisoformat(p["next_remind_at"])
    A.enqueue_due_reminders(t)                          # queued but not yet sent
    client.post(f"/payments/{p['id']}/paid")
    assert A.process_jobs(t)["sent"] == 0
    assert client.get("/admin/jobs?status=CANCELLED").json()[0]["payment_id"] == p["id"]


def test_mark_paid_twice_is_safe(client, user):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    a = client.post(f"/payments/{p['id']}/paid").json()
    b = client.post(f"/payments/{p['id']}/paid").json()
    assert a["next_remind_at"] == b["next_remind_at"]
    assert "already" in b["message"]
