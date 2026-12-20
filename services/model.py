import asyncio
import random
from service import violation


async def evaluate(verified, images):
    await asyncio.sleep(random.uniform(0.1, 6))
    return violation(verified, images)
