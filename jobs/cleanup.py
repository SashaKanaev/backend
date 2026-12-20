import asyncio

from database import get_connection
from tracing import identify, record, trace

LOCK = 15462026


async def cleanup():
    async with get_connection() as db, db.transaction():
        if not await db.fetchval("SELECT pg_try_advisory_xact_lock($1)", LOCK):
            return False
        # Leave unpublished rows and deduplication markers for outstanding events alone.
        outbox = await db.execute(
            "DELETE FROM outbox WHERE published_at < now()-interval '30 days'"
        )
        processed = await db.execute("""DELETE FROM processed_events p
             WHERE processed_at < now()-interval '30 days'
             AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event_id=p.event_id)""")
        record("cleanup", "done", outbox=outbox, processed=processed)
        return True


if __name__ == "__main__":
    trace.set(identify())
    asyncio.run(cleanup())
