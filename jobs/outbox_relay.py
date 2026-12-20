import asyncio
import logging
from prometheus_client import start_http_server
import telemetry as m
import os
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


async def observe():
    while True:
        try:
            async with get_connection() as db:
                row = await db.fetchrow("""SELECT count(*),coalesce(extract(epoch from now()-min(created_at)),0)
                    FROM outbox WHERE published_at IS NULL""")
            m.unpublished.set(row[0])
            m.oldest.set(float(row[1]))
        except Exception:
            logging.exception("Backlog query failed")
        await asyncio.sleep(2)


async def run():
    watcher = asyncio.create_task(observe())
    try:
        await until_stopped(relay)
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)


if __name__ == "__main__":
    start_http_server(int(os.getenv("RELAY_PORT", 8002)))
    asyncio.run(run())
