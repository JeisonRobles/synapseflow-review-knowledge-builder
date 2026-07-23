from __future__ import annotations

from datetime import datetime, timedelta, timezone
import uuid
from review_knowledge_builder.models import BusinessInput, ProviderResult, RawReview


TEXTS = [
    (5, "Excelente atención, precios buenos y el local muy limpio."),
    (2, "Las filas son muy largas y el parqueo es pequeño."),
    (4, "Good variety and friendly staff, but checkout was slow."),
    (3, "Buena ubicación y variedad. Algunos productos estaban agotados."),
    (1, "Servicio terrible, esperé mucho tiempo en caja."),
]


class MockReviewProvider:
    name = "mock"

    def fetch_reviews(self, businesses: list[BusinessInput],
                      limit_per_business: int | None = None) -> ProviderResult:
        now = datetime.now(timezone.utc)
        reviews: list[RawReview] = []
        for business in businesses:
            count = min(limit_per_business or len(TEXTS), len(TEXTS))
            for index, (rating, text) in enumerate(TEXTS[:count]):
                reviews.append(RawReview(
                    business_id=business.business_id,
                    source_business_id=f"mock-place-{business.business_id}",
                    source_review_id=f"mock-{business.business_id}-{index}",
                    rating=rating, review_text=text,
                    review_date=now - timedelta(days=index * 17),
                    author_name=f"Synthetic Author {index}",
                    author_review_count=index + 1,
                    author_local_guide=index % 2 == 0,
                    owner_response="Gracias por su visita" if index == 0 else None,
                    payload={"synthetic": True, "index": index},
                ))
        payload = [review.model_dump(mode="json") for review in reviews]
        return ProviderResult(reviews=reviews, request_id=uuid.uuid4().hex, raw_payload=payload)

