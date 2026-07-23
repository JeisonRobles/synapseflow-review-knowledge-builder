from __future__ import annotations

from datetime import datetime
from typing import Any
from pydantic import BaseModel, ConfigDict, Field


class BusinessInput(BaseModel):
    model_config = ConfigDict(extra="allow")
    business_id: str
    business_name: str
    category: str
    subcategory: str | None = None
    province: str | None = None
    canton: str | None = None
    district: str | None = None
    address: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    google_maps_url: str | None = None
    google_place_id: str | None = None
    source_query: str | None = None
    active: bool = True


class RawReview(BaseModel):
    model_config = ConfigDict(extra="allow")
    business_id: str
    source_business_id: str | None = None
    source_review_id: str | None = None
    review_url: str | None = None
    rating: float | None = None
    review_text: str | None = None
    review_date: datetime | None = None
    author_name: str | None = None
    author_review_count: int | None = None
    author_local_guide: bool | None = None
    owner_response: str | None = None
    owner_response_date: datetime | None = None
    source_updated_at: datetime | None = None
    payload: dict[str, Any] = Field(default_factory=dict)


class ProviderResult(BaseModel):
    reviews: list[RawReview]
    request_id: str
    raw_payload: Any
    errors: list[str] = Field(default_factory=list)
    estimated_cost: float | None = None

