import pytest


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def isolate_logs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)


@pytest.fixture(autouse=True)
def fast_model(monkeypatch):
    from services import model

    monkeypatch.setattr(model.cfg,'DELAY_MIN',0)
    monkeypatch.setattr(model.cfg,'DELAY_MAX',0)
    monkeypatch.setattr(model.cfg,'FAILURE_RATE',0)


@pytest.fixture(autouse=True)
def mock_cache(request, monkeypatch):
    from clients.cache import cache
    from unittest.mock import AsyncMock

    if not request.node.get_closest_marker("integration"):
        monkeypatch.setattr(cache, "get", AsyncMock(return_value=None))
        monkeypatch.setattr(cache, "put", AsyncMock())
        monkeypatch.setattr(cache, "delete", AsyncMock())


@pytest.fixture
async def fresh_cache(request, monkeypatch):
    from clients.cache import Cache, cache

    if request.node.get_closest_marker("integration"):
        monkeypatch.setattr(cache, "client", Cache().client)
        yield
        await cache.client.aclose()
    else:
        yield
