from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, StringConstraints

PositiveId = Annotated[StrictInt, Field(gt=0)]
NonEmptyText = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]


class PredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seller_id: PositiveId
    is_verified_seller: StrictBool
    item_id: PositiveId
    name: NonEmptyText
    description: NonEmptyText
    category: PositiveId
    images_qty: Annotated[StrictInt, Field(ge=0)]
