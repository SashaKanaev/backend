import logging
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from clients.cache import cache
from database import pool_lifetime
from routes.health import router as health
from routes.predict import router as prediction_routes
from routes.tasks import router
from services.model import Busy, ModelError
from telemetry import Metrics
from tracing import TraceMiddleware, setup


@asynccontextmanager
async def lifespan(app):
    setup()
    async with pool_lifetime():
        yield
        await cache.client.aclose()


async def unavailable(request, exc):
    model = isinstance(exc, ModelError)
    return JSONResponse(
        status_code=503,
        content={
            "detail": "Model unavailable, try /async_predict"
            if model
            else "Database unavailable"
        },
        headers={"Retry-After": "1"} if isinstance(exc, Busy) else {},
    )


app = FastAPI(lifespan=lifespan, title="Модерация объявлений")
app.add_middleware(Metrics)
app.add_middleware(TraceMiddleware)
app.include_router(health)
for exc in (
    ModelError,
    TimeoutError,
    ConnectionError,
    asyncpg.InterfaceError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
):
    app.add_exception_handler(exc, unavailable)
app.include_router(router)

logger = logging.getLogger(__name__)


@app.exception_handler(RequestValidationError)
async def validation_error(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = [
        {"field": ".".join(map(str, error["loc"][1:])), "message": error["msg"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": errors})


@app.exception_handler(Exception)
async def server_error(request: Request, exc: Exception) -> JSONResponse:
    logger.error("Prediction failed", exc_info=exc)
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


@app.get("/")
async def root():
    return {"message": "Hello World"}


app.include_router(prediction_routes)
for path in app.openapi()["paths"].values():
    for method in path.values():
        responses = method["responses"]
        if "422" in responses:
            responses.pop("422")
            responses.setdefault("400", {"description": "Validation error"})
