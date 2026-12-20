import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import main
import settings as cfg
from clients.cache import Cache
from jobs import moderation_worker as worker
from repositories import predictions
from routes import health, predict
from services import model
from test_main import PAYLOAD

pytestmark = pytest.mark.anyio


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest.fixture
async def web():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=main.app, raise_app_exceptions=False),
        base_url="http://test",
    ) as client:
        yield client


async def test_routes(web, monkeypatch):
    monkeypatch.setattr(predictions, "result", AsyncMock(return_value=None))
    for template, paths in [
        (
            "/moderation_result/{task_id}",
            ["/moderation_result/1", "/moderation_result/2"],
        ),
        ("unmatched", ["/x/123"]),
    ]:
        labels = dict(method="GET", path=template, status="404")
        start = sample("http_requests_total", **labels)
        for path in paths:
            assert (await web.get(path)).status_code == 404
        assert sample("http_requests_total", **labels) - start == len(paths)


async def test_error(web, monkeypatch):
    monkeypatch.setattr(predict, "compute", AsyncMock(side_effect=RuntimeError()))
    labels = dict(method="POST", path="/predict", status="500")
    start = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    assert (await web.post("/predict", json=PAYLOAD)).status_code == 500
    assert sample("http_requests_total", **labels) - start == 1
    assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize("outcome", ["timeout", "error", "busy"])
async def test_model(web, monkeypatch, outcome):
    if outcome == "timeout":
        monkeypatch.setattr(cfg, "TIMEOUT", 0.001)
        monkeypatch.setattr(cfg, "DELAY_MIN", 0.02)
        monkeypatch.setattr(cfg, "DELAY_MAX", 0.02)
    if outcome == "error":
        monkeypatch.setattr(cfg, "FAILURE_RATE", 1)
    if outcome == "busy":
        monkeypatch.setattr(model, "slots", asyncio.Semaphore(0))

    def count():
        if outcome == "busy":
            return sample("model_rejected_total")
        return sample("model_predictions_total", result=outcome)

    start = count()
    active = sample("model_in_flight")
    r = await web.post("/predict", json=PAYLOAD)
    assert r.status_code == 503 and count() - start == 1
    if outcome == "busy":
        assert r.headers["Retry-After"] == "1"
    assert sample("model_in_flight") == active


@pytest.mark.parametrize(
    "pg_ok,redis_ok,code,state",
    [
        (True, True, 200, "ok"),
        (True, False, 200, "degraded"),
        (False, True, 503, "unavailable"),
    ],
)
async def test_health(web, monkeypatch, pg_ok, redis_ok, code, state):
    @asynccontextmanager
    async def db():
        if not pg_ok:
            raise TimeoutError
        yield AsyncMock()

    monkeypatch.setattr(health, "get_connection", db)
    monkeypatch.setattr(
        health.cache.client,
        "ping",
        AsyncMock(side_effect=None if redis_ok else ConnectionError),
    )
    assert (await web.get("/health/live")).status_code == 200
    r = await web.get("/health/ready")
    assert r.status_code == code and r.json()["status"] == state
    assert "/health/" not in (await web.get("/metrics")).text


async def test_redis_failure(web, monkeypatch):
    store = Cache()
    store.client = AsyncMock()
    store.client.get.side_effect = store.client.set.side_effect = ConnectionError()
    monkeypatch.setattr(predictions, "cache", store)

    @asynccontextmanager
    async def db():
        conn = AsyncMock()
        conn.fetchrow.return_value = dict(is_verified=False, images_qty=0)
        yield conn

    monkeypatch.setattr(predictions, "get_connection", db)
    start = sample("cache_requests_total", result="error")
    assert (await web.post("/simple_predict?item_id=1")).json() is True
    assert sample("cache_requests_total", result="error") - start == 2


async def test_worker_metrics(monkeypatch):
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from uuid import uuid4

    ev = worker.Event(
        event_id=uuid4(), created_at=datetime.now(timezone.utc), task_id=1, item_id=1
    )
    msg = SimpleNamespace(
        value=ev.model_dump_json().encode(),
        key=b"1",
        partition=2,
        offset=1,
        topic=worker.TOPIC,
    )
    monkeypatch.setattr(
        worker,
        "process",
        AsyncMock(side_effect=worker.TemporaryModerationError("timeout")),
    )
    monkeypatch.setattr(worker, "finish", AsyncMock())
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    d, r = sample("moderation_dlq_total"), sample("moderation_retries_total")
    await worker.handle_with_retry(msg, AsyncMock())
    assert (
        sample("moderation_dlq_total") - d == 1
        and sample("moderation_retries_total") - r == 2
    )
