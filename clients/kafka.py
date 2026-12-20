import asyncio
import logging
import os
import signal

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from database import pool_lifetime
from tracing import setup

TOPIC = "moderation.requests"
BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
log = logging.getLogger(__name__)


async def until_stopped(loop, worker=False):
    async with pool_lifetime():
        await _serve(loop, worker)


async def _serve(loop, worker):
    setup()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    while not stop.is_set():
        producer = AIOKafkaProducer(
            bootstrap_servers=BROKERS, acks="all", request_timeout_ms=5000
        )
        consumer = None
        try:
            await producer.start()
            if worker:
                consumer = AIOKafkaConsumer(
                    TOPIC,
                    bootstrap_servers=BROKERS,
                    group_id="moderation-worker",
                    auto_offset_reset="earliest",
                    enable_auto_commit=False,
                )
                await consumer.start()
            await loop(stop, producer, consumer)
        except Exception:
            log.exception("Restarting Kafka client")
            await asyncio.sleep(2)
        finally:
            if consumer:
                await consumer.stop()
            await producer.stop()
