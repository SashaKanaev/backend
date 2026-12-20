from typing import Annotated

from fastapi import APIRouter, HTTPException, Path
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from repositories import predictions, tasks

router = APIRouter()


class ItemID(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    item_id: int = Field(gt=0, le=2**63 - 1)


def digits(value):
    if not value.isascii() or not value.isdecimal():
        raise ValueError("Expected positive integer")
    return value


@router.post("/async_predict")
async def submit(body: ItemID):
    task = await tasks.enqueue(body.item_id)
    if task is None:
        raise HTTPException(404, "Item not found")
    return task


@router.get("/moderation_result/{task_id}")
async def status(
    task_id: Annotated[int, Path(gt=0, le=2**63 - 1), BeforeValidator(digits)],
):
    row = await predictions.result(task_id)
    if row is None:
        raise HTTPException(404, "Task not found")
    return dict(row)


@router.post("/close")
async def close(body: ItemID):
    if not await predictions.close(body.item_id):
        raise HTTPException(404, "Item not found")
    return {"item_id": body.item_id, "is_closed": True}
