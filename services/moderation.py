import random
import time

from repositories.moderation import ModerationRepository
from schemas import PredictionRequest


class ModerationService:
    def __init__(self, repository: ModerationRepository) -> None:
        self.repository = repository

    def predict(self, item: PredictionRequest) -> bool:
        time.sleep(random.uniform(0.1, 6.0))
        return self.repository.has_violation(item)


def get_moderation_service() -> ModerationService:
    return ModerationService(ModerationRepository())
