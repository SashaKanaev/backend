import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

import database
from jobs import cleanup, moderation_monitor
from jobs import moderation_worker as w
from repositories import tasks
from services.audit import audit
from tracing import trace

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("age,alert", [(600, False), (601, True), (None, None)])
async def test_monitor(monkeypatch, age, alert):
    @asynccontextmanager
    async def conn():
        if age is None:
            raise ConnectionError("offline")
        db = AsyncMock()
        db.fetchrow.return_value = dict(
            pending=1,
            pending_age_seconds=age,
            unpublished=0,
            outbox_age_seconds=0,
            failed_hour=0,
        )
        yield db

    monkeypatch.setattr(moderation_monitor, "get_connection", conn)
    await moderation_monitor.monitor()
    row = json.loads(Path("logs/moderation_monitor.log").read_text())
    assert row["ok"] == (age is not None)
    if age is None:
        assert row["error"] == "offline"
    else:
        assert row["alert"] == alert


async def test_audit_error():
    Path("logs").write_text("not a directory")
    audit(1, False, "/predict")


async def test_timeout_pool(api, monkeypatch):
    @asynccontextmanager
    async def acquire(timeout):
        assert timeout == database.DB_WAIT
        raise TimeoutError
        yield

    from types import SimpleNamespace

    monkeypatch.setattr(database, "pool", SimpleNamespace(acquire=acquire))
    assert (await api.post("/async_predict", json={"item_id": 10})).status_code == 503


async def test_request_trace(api, monkeypatch):
    seen = []

    async def save(item_id):
        seen.append(trace.get())
        return {"task_id": 2, "status": "pending"}

    monkeypatch.setattr(tasks, "enqueue", save)
    for h in ["demo", "invalid id"]:
        r = await api.post(
            "/async_predict", headers={"X-Trace-ID": h}, json={"item_id": 1}
        )
        assert seen[-1] == r.headers["x-trace-id"]
    assert seen[0] == "demo" and seen[1] != "invalid id" and trace.get() is None


async def test_graceful_stop(monkeypatch):
    from types import SimpleNamespace

    stop = asyncio.Event()
    consumer = AsyncMock()
    msg = SimpleNamespace(
        topic=w.TOPIC, partition=0, offset=1, headers=[("trace_id", b"abc")]
    )
    consumer.getmany.return_value = {0: [msg]}

    async def handle(*args):
        stop.set()
        assert trace.get() == "abc"
        consumer.commit.assert_not_awaited()
        return "duplicate"

    monkeypatch.setattr(w, "handle_with_retry", handle)
    await w.consume(stop, AsyncMock(), consumer)
    consumer.commit.assert_awaited_once()
    consumer.getmany.assert_awaited_once()
    assert trace.get() is None


@pytest.mark.integration
async def test_cleanup(db, monkeypatch):
    ids = [uuid4(), uuid4()]
    for uid in ids:
        await db.execute(
            """INSERT INTO outbox(event_id,topic,key,payload,created_at)
        VALUES ($1,'demo','k','{}',now()-interval '31 days')""",
            uid,
        )
        await db.execute(
            "INSERT INTO processed_events VALUES($1,now()-interval '31 days')", uid
        )
    await db.execute(
        "UPDATE outbox SET published_at=created_at WHERE event_id=$1", ids[0]
    )
    monkeypatch.setattr(cleanup, "get_connection", tasks.get_connection)
    async with database.get_connection() as other, other.transaction():
        await other.execute("SELECT pg_advisory_xact_lock($1)", cleanup.LOCK)
        assert not await cleanup.cleanup()
    assert await cleanup.cleanup()
    for table in ["outbox", "processed_events"]:
        rows = await db.fetch(
            f"SELECT event_id FROM {table} WHERE event_id=ANY($1::uuid[])", ids
        )
        assert [r[0] for r in rows] == ids[1:]


@pytest.mark.integration
async def test_invalid_payload(db, item):
    from types import SimpleNamespace

    task = (await tasks.enqueue(item))["task_id"]
    uid = await db.fetchval("SELECT event_id FROM outbox WHERE key=$1", str(item))
    msg = SimpleNamespace(
        topic=w.TOPIC,
        partition=0,
        offset=1,
        key=str(item).encode(),
        value=json.dumps({"event_id": str(uid)}).encode(),
    )
    p = AsyncMock()
    assert await w.handle_with_retry(msg, p) == "failed"
    assert (await tasks.result(task))["status"] == "failed"
    p.send_and_wait.assert_awaited_once()
