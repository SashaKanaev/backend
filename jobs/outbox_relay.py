import asyncio
from clients.kafka import until_stopped
from database import get_connection


async def publish_one(producer):
    async with get_connection() as db, db.transaction():
        row = await db.fetchrow("""SELECT * FROM outbox WHERE published_at IS NULL
          ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""")
        if not row:
            return False
        await producer.send_and_wait(
            row["topic"], row["payload"].encode(), key=row["key"].encode()
        )
        await db.execute(
            "UPDATE outbox SET published_at=now() WHERE event_id=$1", row["event_id"]
        )
        return True


async def relay(stop, producer, consumer=None):
    while not stop.is_set():
        if not await publish_one(producer):
            await asyncio.sleep(0.2)


if __name__ == "__main__":
    asyncio.run(until_stopped(relay))
