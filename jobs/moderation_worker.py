import asyncio
import json
import logging
import os
import random
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import TopicPartition
from prometheus_client import start_http_server
from pydantic import AwareDatetime, BaseModel, Field, ValidationError

import telemetry as m
from clients.kafka import TOPIC, until_stopped
from database import get_connection
from repositories.tasks import finish
from services.model import ModelError, evaluate
from tracing import identify, record, trace

log = logging.getLogger(__name__)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class Event(BaseModel):
    event_id: UUID
    item_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    task_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    created_at: AwareDatetime


def backoff_delay(attempt: int) -> float:
    return min(0.25 * 2**attempt, 5) + random.uniform(0, 0.1)


async def infer(data):
    return await evaluate(data["is_verified"], data["images_qty"])


async def process(event):
    try:
        async with get_connection() as db:
            if await db.fetchval(
                "SELECT 1 FROM processed_events WHERE event_id=$1", event.event_id
            ):
                log.info("Duplicate skipped %s", event.event_id)
                return "duplicate"
            data = await db.fetchrow(
                """SELECT u.is_verified,i.images_qty FROM advertisements i JOIN users u ON u.id=i.seller_id
                JOIN moderation_results r ON r.item_id=i.id WHERE r.id=$1 AND i.id=$2 AND NOT i.is_closed AND r.status='pending'""",
                event.task_id,
                event.item_id,
            )
        if not data:
            raise PermanentModerationError("Missing item or pending task")
        value = await infer(data)
        return "completed" if await finish(event, value) else "duplicate"
    except (asyncpg.PostgresError, asyncpg.InterfaceError, ModelError, OSError) as exc:
        raise TemporaryModerationError(str(exc) or "DB or model timeout") from exc


async def handle_with_retry(msg, producer):
    event = None
    for attempt in range(3):
        try:
            try:
                event = Event.model_validate_json(msg.value)
            except (ValidationError, TypeError) as exc:
                raise PermanentModerationError("Invalid event") from exc
            return await process(event)
        except (TemporaryModerationError, PermanentModerationError) as exc:
            if isinstance(exc, TemporaryModerationError) and attempt < 2:
                record("worker", "retry", attempt=attempt + 1, reason=str(exc))
                m.retries.inc()
                await asyncio.sleep(backoff_delay(attempt))
                continue
            raw = (msg.value or b"").decode(errors="replace")
            try:
                original = json.loads(raw)
            except ValueError:
                original = raw
            body = dict(
                original=original,
                error_type=type(exc).__name__,
                error_message=str(exc),
                attempts=attempt + 1,
                time=datetime.now(timezone.utc).isoformat(),
                topic=msg.topic,
                partition=msg.partition,
                offset=msg.offset,
            )
            await producer.send_and_wait(
                TOPIC + ".dlq",
                json.dumps(body).encode(),
                key=msg.key,
                headers=[("trace_id", identify(trace.get()).encode())],
            )
            m.dlq.inc()
            if event is None and isinstance(original, dict):
                # Match a damaged event only against the original outbox row.
                try:
                    event_id = UUID(str(original.get("event_id")))
                except ValueError:
                    pass
                else:
                    async with get_connection() as db:
                        payload = await db.fetchval(
                            "SELECT payload FROM outbox WHERE event_id=$1", event_id
                        )
                    if payload:
                        try:
                            event = Event.model_validate_json(payload)
                        except ValidationError:
                            pass
            if event:
                await finish(event, error=str(exc))
            return "failed"


async def consume(stop, producer, consumer):
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=1)
        for records in batches.values():
            for msg in records:
                header = dict(getattr(msg, "headers", []) or []).get("trace_id") or b""
                token = trace.set(identify(header.decode(errors="replace")))
                try:
                    status = await handle_with_retry(msg, producer)
                    record("worker", status, partition=msg.partition, offset=msg.offset)
                finally:
                    trace.reset(token)
                m.messages.labels(status).inc()
                if status != "duplicate":
                    try:
                        age = (
                            datetime.now(timezone.utc)
                            - Event.model_validate_json(msg.value).created_at
                        ).total_seconds()
                    except (ValidationError, TypeError):
                        pass
                    else:
                        m.e2e.observe(max(0, age))
                await consumer.commit(
                    {TopicPartition(msg.topic, msg.partition): msg.offset + 1}
                )


if __name__ == "__main__":
    start_http_server(int(os.getenv("WORKER_PORT", "8001")))
    asyncio.run(until_stopped(consume, worker=True))
