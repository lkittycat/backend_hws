import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException

from schemas import PredictionRequest
from services.moderation import ModerationService, get_moderation_service

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    responses={400: {"description": "Invalid request"}, 500: {"description": "Prediction failed"}},
    summary="Return whether an advertisement violates moderation rules",
)
def predict(
    item: PredictionRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        return service.predict(item)
    except Exception as exc:
        logger.exception("Prediction failed")
        raise HTTPException(status_code=500, detail="Internal server error") from exc
