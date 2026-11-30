import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException

from repositories.items import ItemRepository, get_item_repository
from schemas import PredictionRequest, SimplePredictionRequest
from services.moderation import ModerationService, get_moderation_service

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    responses={400: {"description": "Invalid request"}, 500: {"description": "Prediction failed"}},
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


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Invalid request"},
        404: {"description": "Advertisement not found"},
        500: {"description": "Prediction failed"},
    },
)
async def simple_predict(
    request: SimplePredictionRequest,
    repository: Annotated[ItemRepository, Depends(get_item_repository)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        item = await repository.get_prediction_data(request.item_id)
        if item is not None:
            return service.predict(item)
    except Exception as exc:
        logger.exception("Prediction by item ID failed")
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    raise HTTPException(status_code=404, detail="Advertisement not found")
