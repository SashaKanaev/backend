import asyncio

from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from clients.cache import cache
from database import get_connection

router = APIRouter()


@router.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@router.get("/health/live")
async def live():
    return {"status": "ok"}


@router.get("/health/ready")
async def ready(response: Response):
    try:
        async with asyncio.timeout(1), get_connection() as db:
            await db.fetchval("SELECT 1")
    except Exception:
        response.status_code = 503
        return {"status": "unavailable", "unavailable": ["postgres"]}
    try:
        async with asyncio.timeout(0.4):
            await cache.client.ping()
    except Exception:
        return {"status": "degraded", "unavailable": ["redis"]}
    return {"status": "ok"}
