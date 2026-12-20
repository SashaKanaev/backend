import json
from uuid import uuid4

from clients.kafka import TOPIC
from database import get_connection
from tracing import identify, record, trace


async def enqueue(item_id):
    async with get_connection() as db, db.transaction():
        if not await db.fetchval(
            "SELECT id FROM advertisements WHERE id=$1 AND NOT is_closed FOR SHARE",
            item_id,
        ):
            return None
        row = await db.fetchrow(
            "INSERT INTO moderation_results(item_id) VALUES($1) RETURNING id,created_at",
            item_id,
        )
        event_id = uuid4()
        payload = dict(
            trace_id=trace.get() or identify(),
            event_id=str(event_id),
            task_id=row["id"],
            item_id=item_id,
            created_at=row["created_at"].isoformat(),
        )
        await db.execute(
            "INSERT INTO outbox(event_id,topic,key,payload) VALUES($1,$2,$3,$4)",
            event_id,
            TOPIC,
            str(item_id),
            json.dumps(payload),
        )
    record("api", "enqueued", task_id=row["id"], event_id=str(event_id))
    return dict(task_id=row["id"], status="pending")


async def result(task_id):
    async with get_connection() as db:
        return await db.fetchrow(
            "SELECT id AS task_id,status,is_violation,error_message FROM moderation_results WHERE id=$1",
            task_id,
        )


async def finish(event, value=None, error=None):
    async with get_connection() as db, db.transaction():
        fresh = await db.fetchval(
            "INSERT INTO processed_events(event_id) VALUES($1) ON CONFLICT DO NOTHING RETURNING event_id",
            event.event_id,
        )
        if not fresh:
            return False
        return await db.fetchval(
            """UPDATE moderation_results SET status=$2,is_violation=$3,error_message=$4,processed_at=now()
          WHERE id=$1 AND item_id=$5 AND status='pending' RETURNING id""",
            event.task_id,
            "failed" if error is not None else "completed",
            value,
            error,
            event.item_id,
        )
