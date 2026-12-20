from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import pytest

import main
from database import get_connection
from repository import ItemRepository, PredictionRepository, UserRepository
from service import ModerationService


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def client(monkeypatch):
    monkeypatch.setattr(main, "service", ModerationService(PredictionRepository()))
    transport = httpx.ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


def use_connection(monkeypatch, connection):
    @asynccontextmanager
    async def open_connection():
        yield connection

    monkeypatch.setattr(main.predictions, "get_connection", open_connection)


@pytest.fixture
def mock_connection(monkeypatch):
    connection = AsyncMock()
    use_connection(monkeypatch, connection)
    return connection


@pytest.fixture
async def db_connection(monkeypatch,fresh_cache):
    async with get_connection() as connection:
        transaction = connection.transaction()
        await transaction.start()
        try:
            use_connection(monkeypatch, connection)
            yield connection
        finally:
            await transaction.rollback()


@pytest.fixture(params=[(False, 0, True), (True, 0, False), (False, 2, False)])
async def stored_item(db_connection, request):
    verified, images, expected = request.param
    seller_id = await UserRepository(db_connection).create(
        first_name="Иван",
        last_name="Иванов",
        is_verified=verified,
        violations_qty=2,
    )
    item_id = await ItemRepository(db_connection).create(
        seller_id=seller_id,
        name="Велосипед",
        description="Продам велосипед",
        category=2,
        images_qty=images,
    )
    return seller_id, item_id, verified, images, expected


@pytest.mark.anyio
@pytest.mark.parametrize(
    "value", [None, "", "abc", "true", "1.0", "1.5", "0", "-1", str(2**63)]
)
async def test_invalid_item_id(client, mock_connection, value):
    params = {} if value is None else {"item_id": value}
    response = await client.post("/simple_predict", params=params)
    assert response.status_code == 400
    assert response.json()["detail"][0]["field"] == "item_id"
    mock_connection.fetchrow.assert_not_awaited()


@pytest.mark.anyio
async def test_missing_item(client, mock_connection):
    mock_connection.fetchrow.return_value = None
    response = await client.post("/simple_predict", params={"item_id": 1})
    assert response.status_code == 404
    mock_connection.fetchrow.assert_awaited_once()


@pytest.mark.anyio
@pytest.mark.parametrize("verified,expected", [(False, True), (True, False)])
async def test_boolean_prediction(client, mock_connection, verified, expected):
    mock_connection.fetchrow.return_value = {"is_verified": verified, "images_qty": 0}
    response = await client.post("/simple_predict", params={"item_id": 10})
    assert response.status_code == 200
    assert response.json() is expected
    mock_connection.fetchrow.assert_awaited_once()
    assert mock_connection.fetchrow.await_args.args[1] == 10


@pytest.mark.anyio
@pytest.mark.integration
async def test_postgres_repositories_and_prediction(client, db_connection, stored_item):
    seller_id, item_id, verified, images, expected = stored_item
    seller = await db_connection.fetchrow(
        "SELECT first_name, last_name, is_verified, violations_qty FROM users WHERE id = $1",
        seller_id,
    )
    assert tuple(seller.values()) == ("Иван", "Иванов", verified, 2)
    item = await db_connection.fetchrow(
        "SELECT seller_id, name, description, category, images_qty FROM items WHERE id = $1",
        item_id,
    )
    assert tuple(item.values()) == (
        seller_id,
        "Велосипед",
        "Продам велосипед",
        2,
        images,
    )

    response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    assert response.json() is expected

    missing = await client.post("/simple_predict", params={"item_id": 2**63 - 1})
    assert missing.status_code == 404


@pytest.mark.anyio
async def test_audit(client, mock_connection):
    import json
    from pathlib import Path

    mock_connection.fetchrow.return_value = {"is_verified": False, "images_qty": 0}
    assert (await client.post("/simple_predict?item_id=9")).json() is True
    entry = json.loads(Path("logs/predictions.jsonl").read_text())
    assert (
        entry["route"] == "/simple_predict"
        and entry["item_id"] == 9
        and entry["result"]
    )
