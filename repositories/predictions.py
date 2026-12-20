from clients.cache import cache
from database import get_connection
from repositories import tasks
from repositories.items import ItemRepository


async def simple(item_id, compute):
    key = f"item:{item_id}"
    value = await cache.get(key)
    if value is not None:
        return value
    async with get_connection() as db:
        data = await ItemRepository(db).get_prediction_data(item_id)
    if data is None:
        return None
    value = await compute(item_id, data["is_verified"], data["images_qty"])
    await cache.put(key, value)
    # A close may have committed while inference was running.
    async with get_connection() as db:
        active = await db.fetchval(
            "SELECT 1 FROM advertisements WHERE id=$1 AND NOT is_closed", item_id
        )
    if not active:
        await cache.delete(key)
        return None
    return value


async def result(task_id):
    key = f"task:{task_id}"
    hit = await cache.get(key)
    if hit is not None:
        return hit
    row = await tasks.result(task_id)
    if row and row["status"] != "pending":
        await cache.put(key, dict(row))
        if not await tasks.result(task_id):
            await cache.delete(key)
            return None
    return row


async def close(item_id):
    async with get_connection() as db, db.transaction():
        if not await db.fetchval(
            "UPDATE advertisements SET is_closed=true WHERE id=$1 RETURNING id", item_id
        ):
            return False
        rows = await db.fetch(
            "DELETE FROM moderation_results WHERE item_id=$1 RETURNING id", item_id
        )
    await cache.delete(f"item:{item_id}", *(f"task:{row['id']}" for row in rows))
    return True
