import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from jobs import moderation_worker as w
from jobs import outbox_relay as relay
from repositories import tasks


@pytest.mark.anyio
@pytest.mark.parametrize("bad", [0, -1, "1.2", True, 2**63])
async def test_validation(api, bad):
    assert (await api.post("/async_predict", json={"item_id": bad})).status_code == 400
    assert (await api.get(f"/moderation_result/{bad}")).status_code == 400


@pytest.mark.integration
@pytest.mark.anyio
async def test_flow(db, item, api, monkeypatch):
    assert (
        await api.post("/async_predict", json={"item_id": 2**63 - 1})
    ).status_code == 404
    assert (await api.get("/moderation_result/9223372036854775807")).status_code == 404
    res = (await api.post("/async_predict", json={"item_id": item})).json()
    task = res["task_id"]
    url = f"/moderation_result/{task}"
    assert (await api.get(url)).json() == dict(
        **res, is_violation=None, error_message=None
    )
    row = await db.fetchrow("SELECT * FROM outbox WHERE key=$1", str(item))
    assert json.loads(row["payload"])["task_id"] == task
    assert not row["published_at"]
    # Hide unrelated rows inside the rolled-back test transaction.
    await db.execute(
        "UPDATE outbox SET published_at=now() WHERE event_id<>$1 AND published_at IS NULL",
        row["event_id"],
    )
    p = AsyncMock()
    p.send_and_wait.return_value = SimpleNamespace(offset=3, partition=2)
    assert await relay.publish_one(p)
    assert (
        dict(p.send_and_wait.await_args.kwargs["headers"])["trace_id"].decode()
        == json.loads(row["payload"])["trace_id"]
    )
    assert not await relay.publish_one(p)
    p.send_and_wait.assert_awaited_once()
    event = w.Event.model_validate_json(p.send_and_wait.await_args.args[1])
    infer = AsyncMock(return_value=True)
    monkeypatch.setattr(w, "infer", infer)
    assert await w.process(event) == "completed"
    assert await w.process(event) == "duplicate"
    infer.assert_awaited_once()
    assert (await api.get(url)).json() == dict(
        task_id=task, status="completed", is_violation=True, error_message=None
    )


@pytest.mark.integration
@pytest.mark.anyio
async def test_rollback(db, item):
    await db.execute(
        "ALTER TABLE outbox ADD CONSTRAINT test_reject CHECK(false) NOT VALID"
    )
    import asyncpg

    with pytest.raises(asyncpg.CheckViolationError):
        await tasks.enqueue(item)
    assert not await db.fetchval(
        "SELECT 1 FROM moderation_results WHERE item_id=$1", item
    )


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize("failures,permanent", [(2, False), (1, True), (3, False)])
async def test_retry(api, item, db, monkeypatch, failures, permanent):
    task = (await tasks.enqueue(item))["task_id"]
    payload = await db.fetchval("SELECT payload FROM outbox WHERE key=$1", str(item))
    msg = SimpleNamespace(
        topic=w.TOPIC,
        partition=0,
        offset=5,
        key=str(item).encode(),
        value=payload.encode(),
    )
    err = w.PermanentModerationError if permanent else w.TemporaryModerationError
    mock = AsyncMock(side_effect=[err("oops") for _ in range(failures)] + [True])
    monkeypatch.setattr(w, "infer", mock)
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    producer = AsyncMock()
    status = await w.handle_with_retry(msg, producer)
    assert mock.await_count == (1 if permanent else 3)
    assert sleep.await_count == (0 if permanent else 2)
    result = (await api.get(f"/moderation_result/{task}")).json()
    assert status == result["status"] == ("completed" if failures == 2 else "failed")
    if status == "failed":
        assert result["error_message"] == "oops"
        assert (
            json.loads(producer.send_and_wait.await_args.args[1])["attempts"]
            == failures
        )
    else:
        producer.send_and_wait.assert_not_awaited()


@pytest.mark.parametrize("n", [0, 1, 2, 4, 5, 10])
def test_delay(n):
    base = min(0.25 * 2**n, 5)
    assert base <= w.backoff_delay(n) <= base + 0.1


@pytest.mark.anyio
@pytest.mark.parametrize("broken", [True, False])
async def test_consumer_offset(broken):
    stop = asyncio.Event()
    producer, consumer = AsyncMock(), AsyncMock()
    msg = SimpleNamespace(topic=w.TOPIC, partition=1, offset=4, key=b"1", value=b"bad")

    def poll(**kwargs):
        stop.set()
        return {1: [msg]}

    consumer.getmany.side_effect = poll
    if broken:
        producer.send_and_wait.side_effect = OSError()
        with pytest.raises(OSError):
            await w.consume(stop, producer, consumer)
        consumer.commit.assert_not_awaited()
    else:
        await w.consume(stop, producer, consumer)
        consumer.commit.assert_awaited_once_with({w.TopicPartition(w.TOPIC, 1): 5})


@pytest.mark.anyio
async def test_db_failure_does_not_confirm_offset(monkeypatch):
    stop = asyncio.Event()
    producer, consumer = AsyncMock(), AsyncMock()
    msg = SimpleNamespace(topic=w.TOPIC, partition=1, offset=5, key=b"1", value=b"bad")
    consumer.getmany.return_value = {1: [msg]}
    monkeypatch.setattr(
        w, "handle_with_retry", AsyncMock(side_effect=ConnectionError())
    )
    with pytest.raises(ConnectionError):
        await w.consume(stop, producer, consumer)
    consumer.commit.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.anyio
async def test_relay_failure(db, item):
    await tasks.enqueue(item)
    p = AsyncMock()
    p.send_and_wait.side_effect = ConnectionError()
    with pytest.raises(ConnectionError):
        await relay.publish_one(p)
    assert await db.fetchval(
        "SELECT published_at IS NULL FROM outbox WHERE key=$1", str(item)
    )
