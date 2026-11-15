from schemas import PredictionRequest


class ModerationRepository:
    """Stateless rule source; no database is needed for the initial policy."""

    def has_violation(self, item: PredictionRequest) -> bool:
        return not item.is_verified_seller and item.images_qty == 0
