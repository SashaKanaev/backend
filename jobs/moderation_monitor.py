import asyncio
from pathlib import Path

from database import get_connection
from services.audit import append
from tracing import identify, trace


async def monitor():
    try:
        async with get_connection() as db:
            row = await db.fetchrow("""SELECT count(*) AS pending,
            coalesce(extract(epoch from now()-min(created_at)),0)::float AS pending_age_seconds,
            (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS unpublished,
            (SELECT coalesce(extract(epoch from now()-min(created_at)),0)::float FROM outbox WHERE published_at IS NULL) AS outbox_age_seconds,
            (SELECT count(*) FROM moderation_results WHERE status='failed' AND processed_at>=now()-interval '1 hour') AS failed_hour
            FROM moderation_results WHERE status='pending'""")
        append(
            "moderation_monitor.log",
            ok=True,
            alert=row["pending_age_seconds"] > 600,
            **row,
        )
    except Exception as exc:
        append("moderation_monitor.log", ok=False, error=str(exc))


def run():
    import fcntl

    trace.set(identify())

    Path("logs").mkdir(exist_ok=True)
    with open("logs/monitor.lock", "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        asyncio.run(monitor())


if __name__ == "__main__":
    run()
