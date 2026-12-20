from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from repositories import predictions
from services.audit import audit
from services.model import evaluate

router = APIRouter()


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


def validate_item_id(value: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise ValueError("item_id must contain only decimal digits")
    return value


@router.post(
    "/predict",
    response_model=bool,
    summary="Есть ли в объявлении нарушение",
    responses={
        400: {"description": "Некорректные данные"},
        503: {"description": "Model or database unavailable"},
        500: {"description": "Внутренняя ошибка"},
    },
)
async def predict(ad: AdRequest, background: BackgroundTasks) -> bool:
    value = await compute(ad.item_id, ad.is_verified_seller, ad.images_qty)
    background.add_task(audit, ad.item_id, value, "/predict")
    return value


@router.post(
    "/simple_predict",
    response_model=bool,
    summary="Есть ли нарушение в объявлении по его идентификатору",
    responses={
        400: {"description": "Некорректный идентификатор"},
        404: {"description": "Объявление не найдено"},
        503: {"description": "Model or database unavailable"},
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
