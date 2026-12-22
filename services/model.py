import asyncio
import random
from collections.abc import Callable
from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram

from schemas.prediction import PredictionRequest
from services.moderation import has_violations
from settings import settings

Predictor = Callable[[PredictionRequest], bool]

model_in_flight = Gauge("model_in_flight", "Active model calls")
model_rejected = Counter("model_rejected_total", "Calls rejected by the model bulkhead")
model_calls = Counter("model_calls_total", "Model calls after slot acquisition", ["outcome"])
model_duration = Histogram(
    "model_duration_seconds", "Model execution duration after slot acquisition", ["outcome"]
)


class ModelUnavailable(RuntimeError):
    def __init__(self, message: str, retry_after: int | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class Model:
    def __init__(
        self,
        predictor: Predictor | None = None,
        *,
        delay: float | None = None,
        error_rate: float | None = None,
        timeout: float | None = None,
        concurrency: int | None = None,
        queue_timeout: float | None = None,
    ) -> None:
        self.predictor = predictor or has_violations
        self.delay = settings.model_delay if delay is None else delay
        self.error_rate = settings.model_error_rate if error_rate is None else error_rate
        self.timeout = settings.model_timeout if timeout is None else timeout
        self.queue_timeout = (
            settings.model_queue_timeout if queue_timeout is None else queue_timeout
        )
        self._slots = asyncio.Semaphore(
            settings.model_concurrency if concurrency is None else concurrency
        )

    async def _infer(self, item: PredictionRequest, predictor: Predictor) -> bool:
        await asyncio.sleep(self.delay)
        if random.random() < self.error_rate:
            raise ModelUnavailable("Model unavailable")
        return predictor(item)

    async def predict(
        self, item: PredictionRequest, *, predictor: Predictor | None = None
    ) -> bool:
        try:
            await asyncio.wait_for(self._slots.acquire(), timeout=self.queue_timeout)
        except asyncio.TimeoutError as exc:
            model_rejected.inc()
            raise ModelUnavailable("Model overloaded", retry_after=1) from exc

        model_in_flight.inc()
        start = perf_counter()
        outcome = "error"
        try:
            result = await asyncio.wait_for(
                self._infer(item, predictor or self.predictor), timeout=self.timeout
            )
            outcome = "success"
            return result
        except asyncio.TimeoutError as exc:
            outcome = "timeout"
            raise ModelUnavailable("Model timed out") from exc
        finally:
            self._slots.release()
            model_in_flight.dec()
            model_calls.labels(outcome=outcome).inc()
            model_duration.labels(outcome=outcome).observe(perf_counter() - start)
