import asyncio
import os
import random

import metrics

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))


class ModelError(Exception):
    pass


async def predict(service, item):
    with metrics.model_duration.time():
        try:
            async with asyncio.timeout(MODEL_TIMEOUT_S):
                delay = random.uniform(MODEL_DELAY_MIN_S, MODEL_DELAY_MAX_S)
                if delay:
                    await asyncio.sleep(delay)
                if random.random() < MODEL_FAILURE_RATE:
                    raise ModelError("Model unavailable")
                result = service.predict(item)
        except TimeoutError:
            metrics.predictions.labels("timeout").inc()
            raise
        except Exception:
            metrics.predictions.labels("error").inc()
            raise
        metrics.predictions.labels("violation" if result else "ok").inc()
        return result
