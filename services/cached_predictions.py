from collections.abc import Awaitable, Callable

from repositories.cache import PredictionCache
from schemas.prediction import PredictionRequest
from services.model import Model, Predictor


class CachedPredictionService:
    def __init__(self, cache: PredictionCache, model: Model) -> None:
        self.cache = cache
        self.model = model

    async def predict(
        self,
        item_id: int,
        load_item: Callable[[int], Awaitable[PredictionRequest | None]],
        *,
        predictor: Predictor | None = None,
    ) -> bool | None:
        lookup = await self.cache.lookup(item_id)
        if lookup.value is not None:
            return lookup.value

        item = await load_item(item_id)
        if item is None:
            return None
        result = await self.model.predict(item, predictor=predictor)
        if lookup.reservation is not None:
            await self.cache.store(item_id, lookup.reservation, result)
        return result

    async def close(
        self, item_id: int, close_item: Callable[[int], Awaitable[bool]]
    ) -> bool:
        if not await close_item(item_id):
            return False
        await self.cache.invalidate(item_id)
        return True
