from pydantic import BaseModel, ConfigDict, Field

from schemas.identifiers import RecordId


class PredictionRequest(BaseModel):
    """input fields required to assess an advertisement"""

    model_config = ConfigDict(strict=True)

    seller_id: RecordId
    is_verified_seller: bool
    item_id: RecordId
    name: str
    description: str
    category: int 
    images_qty: int = Field(ge=0)
