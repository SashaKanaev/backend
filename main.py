import logging
from typing import Annotated

from services.audit import audit
from routes.tasks import router
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from repositories import predictions
from services.model import evaluate
from repository import PredictionRepository
from service import ModerationService


class AdRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", str_strip_whitespace=True)

    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: int = Field(gt=0)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(gt=0)
    images_qty: int = Field(ge=0)


async def compute(item_id, verified, images):
    return await evaluate(verified, images)


from contextlib import asynccontextmanager
import asyncpg
from database import pool_lifetime
from clients.cache import cache
from services.model import ModelError, Busy
from telemetry import Metrics
from routes.health import router as health


@asynccontextmanager
async def lifespan(app):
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
app.include_router(health)
for exc in (
    ModelError,
    TimeoutError,
    ConnectionError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
):
    app.add_exception_handler(exc, unavailable)
app.include_router(router)
service = ModerationService(PredictionRepository())
logger = logging.getLogger(__name__)


def validate_item_id(value: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise ValueError("item_id must contain only decimal digits")
    return value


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


@app.post(
    "/predict",
    response_model=bool,
    summary="Есть ли в объявлении нарушение",
    responses={
        400: {"description": "Некорректные данные"},
        500: {"description": "Внутренняя ошибка"},
    },
)
async def predict(ad: AdRequest, background: BackgroundTasks) -> bool:
    value = await compute(ad.item_id, ad.is_verified_seller, ad.images_qty)
    background.add_task(audit, ad.item_id, value, "/predict")
    return value


@app.post(
    "/simple_predict",
    response_model=bool,
    summary="Есть ли нарушение в объявлении по его идентификатору",
    responses={
        400: {"description": "Некорректный идентификатор"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка"},
    },
)
async def simple_predict(
    background: BackgroundTasks,
    item_id: Annotated[
        int, Query(gt=0, le=2**63 - 1), BeforeValidator(validate_item_id)
    ],
) -> bool:
    value = await predictions.simple(item_id, compute)
    if value is None:
        raise HTTPException(404, "Item not found")
    background.add_task(audit, item_id, value, "/simple_predict")
    return value


# Валидация в этом API возвращает 400, поэтому убираем стандартный 422 из документации.
for path in ("/predict", "/simple_predict"):
    app.openapi()["paths"][path]["post"]["responses"].pop("422", None)
