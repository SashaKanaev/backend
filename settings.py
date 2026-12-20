import os

DELAY_MIN = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
DELAY_MAX = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
TIMEOUT = float(os.getenv("MODEL_TIMEOUT_S", "3"))
LIMIT = int(os.getenv("MODEL_CONCURRENCY", "8"))
WAIT = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
DB_WAIT = float(os.getenv("DB_ACQUIRE_TIMEOUT_S", "0.5"))
if not (
    0 <= DELAY_MIN <= DELAY_MAX
    and 0 <= FAILURE_RATE <= 1
    and min(TIMEOUT, LIMIT, WAIT, DB_WAIT) > 0
):
    raise ValueError("Check model settings and timeouts")
