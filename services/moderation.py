"""Naive advertisement moderation rules."""

from repositories.predictions import PredictionRecord, PredictionRepository
from schemas.prediction import PredictionRequest


def has_violations(item: PredictionRequest) -> bool:
    return not item.is_verified_seller and item.images_qty == 0


class ModerationService:
    def __init__(self, repository: PredictionRepository | None = None) -> None:
        self.repository = repository

    def predict(self, item: PredictionRequest) -> bool:
        result = has_violations(item)
        if self.repository is not None:
            self.repository.save(PredictionRecord(item_id=item.item_id, has_violations=result))
        return result
