from __future__ import annotations

from typing import Protocol
from review_knowledge_builder.models import BusinessInput, ProviderResult


class ReviewProvider(Protocol):
    name: str

    def fetch_reviews(
        self, businesses: list[BusinessInput], limit_per_business: int | None = None
    ) -> ProviderResult: ...
