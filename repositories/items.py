import asyncpg


class ItemRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self,
        *,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_prediction_data(self, item_id: int) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            """
            SELECT users.is_verified, advertisements.images_qty
            FROM advertisements
            JOIN users ON users.id = advertisements.seller_id
            WHERE advertisements.id = $1 AND NOT advertisements.is_closed
            """,
            item_id,
        )
