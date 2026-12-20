import json
import os
import logging
import telemetry as m
from redis.asyncio import Redis
from redis.backoff import NoBackoff
from redis.asyncio.retry import Retry
from redis.exceptions import RedisError

# Пять минут хватает на повторные запросы. Закрытие сбрасывает ключи сразу,
# TTL ограничивает срок устаревания, если Redis был недоступен при удалении.
TTL = 300
log = logging.getLogger(__name__)


class Cache:
    def __init__(self):
        self.client = Redis.from_url(
            os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
            protocol=2,
            socket_timeout=0.15,
            socket_connect_timeout=0.15,
            retry=Retry(NoBackoff(), 0),
        )

    async def get(self, key):
        try:
            raw = await self.client.get(key)
            result = json.loads(raw) if raw is not None else None
            m.cache.labels("hit" if result is not None else "miss").inc()
            return result
        except (RedisError, OSError, ValueError):
            m.cache.labels("error").inc()
            log.warning("Cache read failed")
            return None

    async def put(self, key, value):
        try:
            await self.client.set(key, json.dumps(value), ex=TTL)
        except (RedisError, OSError):
            m.cache.labels("error").inc()
            log.warning("Cache write failed")

    async def delete(self, *keys):
        try:
            await self.client.delete(*keys)
        except (RedisError, OSError):
            m.cache.labels("error").inc()
            log.warning("Cache delete failed")


cache = Cache()
