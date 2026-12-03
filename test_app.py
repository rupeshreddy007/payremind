from datetime import date, datetime, timezone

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
    assert A.run_scheduler_once(t) == 1
    assert A.run_scheduler_once(t) == 0                  # no duplicate in the same run window
    assert A.run_scheduler_once(t + A.timedelta(days=1)) == 1   # next day nags again
    client.post(f"/payments/{p['id']}/paid")
    assert A.run_scheduler_once(t + A.timedelta(days=2)) == 0   # paid -> silent
    nxt = datetime.fromisoformat(client.get(f"/payments/{p['id']}").json()["next_remind_at"])
    assert nxt > t + A.timedelta(days=20)                # moved to next month


def test_mark_paid_twice_is_safe(client, user):
    p = client.post(f"/users/{user['id']}/payments", json=cook()).json()
    a = client.post(f"/payments/{p['id']}/paid").json()
    b = client.post(f"/payments/{p['id']}/paid").json()
    assert a["next_remind_at"] == b["next_remind_at"]
    assert "already" in b["message"]
