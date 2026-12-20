from contextlib import asynccontextmanager

import httpx
import pytest

from database import get_connection
from jobs import moderation_worker as w
from jobs import outbox_relay as relay
from main import app
from repositories import tasks
from repository import ItemRepository, UserRepository


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def isolate_logs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)


@pytest.fixture(autouse=True)
def fast_model(monkeypatch):
    from services import model

    monkeypatch.setattr(model.cfg, "DELAY_MIN", 0)
    monkeypatch.setattr(model.cfg, "DELAY_MAX", 0)
    monkeypatch.setattr(model.cfg, "FAILURE_RATE", 0)


@pytest.fixture(autouse=True)
def mock_cache(request, monkeypatch):
    from unittest.mock import AsyncMock

    from clients.cache import cache

    if not request.node.get_closest_marker("integration"):
        monkeypatch.setattr(cache, "get", AsyncMock(return_value=None))
        monkeypatch.setattr(cache, "put", AsyncMock())
        monkeypatch.setattr(cache, "delete", AsyncMock())


@pytest.fixture
async def fresh_cache(request, monkeypatch):
    from clients.cache import Cache, cache

    if request.node.get_closest_marker("integration"):
        from uuid import uuid4

        prefix = f"test:{uuid4()}:"
        client = Cache().client
        monkeypatch.setattr(cache, "client", client)
        monkeypatch.setattr(cache, "prefix", prefix)
        try:
            yield
        finally:
            keys = [key async for key in client.scan_iter(match=prefix + "*")]
            if keys:
                await client.delete(*keys)
            await client.aclose()
    else:
        yield


@pytest.fixture
async def api():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client


@pytest.fixture
async def db(monkeypatch, fresh_cache):
    async with get_connection() as conn:
        tx = conn.transaction()
        await tx.start()

        @asynccontextmanager
        async def use():
            yield conn

        for mod in (w, tasks, relay):
            monkeypatch.setattr(mod, "get_connection", use)
        try:
            yield conn
        finally:
            await tx.rollback()


@pytest.fixture
async def item(db):
    user = await UserRepository(db).create(first_name="A", last_name="B")
    return await ItemRepository(db).create(
        seller_id=user, name="bike", description="nice", category=1, images_qty=0
    )
