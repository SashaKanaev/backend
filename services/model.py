import asyncio
import random

import settings as cfg
import telemetry as m
from services.rules import violation


class ModelError(Exception):
    pass


class Busy(ModelError):
    pass


class ModelTimeout(ModelError):
    pass


slots = asyncio.Semaphore(cfg.LIMIT)


async def evaluate(verified, images):
    try:
        await asyncio.wait_for(slots.acquire(), cfg.WAIT)
    except TimeoutError as exc:
        m.rejected.inc()
        raise Busy("Model busy") from exc
    try:
        with m.model_time.time(), m.running.track_inprogress():
            try:
                async with asyncio.timeout(cfg.TIMEOUT):
                    await asyncio.sleep(random.uniform(cfg.DELAY_MIN, cfg.DELAY_MAX))
                    if random.random() < cfg.FAILURE_RATE:
                        raise ModelError("Model failure")
                    value = violation(verified, images)
            except TimeoutError as exc:
                m.predictions.labels("timeout").inc()
                raise ModelTimeout("Model timeout") from exc
            except ModelError:
                m.predictions.labels("error").inc()
                raise
            m.predictions.labels("violation" if value else "ok").inc()
            return value
    finally:
        slots.release()
