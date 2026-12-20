import asyncpg


class PredictionRepository:
    """Учебное хранилище в памяти; при перезапуске результаты теряются."""

    def __init__(self) -> None:
        self._predictions: dict[int, bool] = {}

    def save_prediction(self, item_id: int, has_violation: bool) -> None:
        self._predictions[item_id] = has_violation

    def get_prediction(self, item_id: int) -> bool | None:
        return self._predictions.get(item_id)


class UserRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self, *, first_name: str, last_name: str, is_verified: bool = False,
        violations_qty: int = 0,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name, last_name, is_verified, violations_qty,
        )


class ItemRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self, *, seller_id: int, name: str, description: str,
        category: int, images_qty: int,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id, name, description, category, images_qty,
        )

    async def get_prediction_data(self, item_id: int) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            """
            SELECT users.is_verified, items.images_qty
            FROM items
            JOIN users ON users.id = items.seller_id
            WHERE items.id = $1 AND NOT items.is_closed
            """,
            item_id,
        )
