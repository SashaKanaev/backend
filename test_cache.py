from unittest.mock import AsyncMock
from uuid import uuid4
import pytest
import httpx
from clients.cache import cache, TTL
from repositories import predictions
from test_jobs import db, item, api

pytestmark = pytest.mark.anyio


async def test_hit(monkeypatch):
    cache.get.return_value = False
    fn = AsyncMock()
    assert await predictions.simple(7, fn) is False
    cache.get.assert_awaited_once_with("item:7")
    fn.assert_not_awaited()
    cache.put.assert_not_awaited()


async def test_task_cache(monkeypatch):
    row = {
        "task_id": 2,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }
    query = AsyncMock(return_value=row)
    monkeypatch.setattr(predictions.tasks, "result", query)
    assert await predictions.result(2) == row
    cache.put.assert_awaited_once_with("task:2", row)
    cache.get.return_value = row
    query.reset_mock()
    assert await predictions.result(2) == row
    query.assert_not_awaited()


@pytest.mark.integration
async def test_storage(fresh_cache):
    key = f"test:{uuid4()}"
    await cache.put(key, False)
    assert await cache.get(key) is False
    assert 0 < await cache.client.ttl(key) <= TTL
    await cache.delete(key)
    assert await cache.get(key) is None


@pytest.mark.integration
async def test_close(db, item, api, monkeypatch):
    from repositories import tasks

    monkeypatch.setattr(predictions, "get_connection", tasks.get_connection)
    url = f"/simple_predict?item_id={item}"
    assert (await api.post(url)).json() is True
    assert await cache.get(f"item:{item}") is True
    task = (await tasks.enqueue(item))["task_id"]
    await db.execute(
        "UPDATE moderation_results SET status='completed',is_violation=true,processed_at=now() WHERE id=$1",
        task,
    )
    assert (await api.get(f"/moderation_result/{task}")).status_code == 200
    assert await cache.get(f"task:{task}")
    assert (await api.post("/close", json={"item_id": item})).status_code == 200
    assert await cache.get(f"item:{item}") is None
    assert await cache.get(f"task:{task}") is None
    assert (await api.post(url)).status_code == 404
    assert (await api.get(f"/moderation_result/{task}")).status_code == 404
    assert (await api.post("/async_predict", json={"item_id": item})).status_code == 404
    assert (await api.post("/close", json={"item_id": 2**63 - 1})).status_code == 404
