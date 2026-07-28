from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
import unicodedata
import httpx
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from review_knowledge_builder.models import BusinessInput, ProviderResult, RawReview

logger = logging.getLogger(__name__)

CATEGORY_TERMS = {
    "supermarket": {"supermercado", "hypermarket"},
    "retail": {"grandes almacenes", "department store"},
    "hardware_store": {"ferreteria", "hardware store", "home improvement"},
    "pharmacy": {"farmacia", "pharmacy"},
    "restaurante": {"restaurante", "restaurant"},
    "restaurant": {"restaurante", "restaurant"},
    "cafeteria": {"cafeteria", "cafe", "coffee shop"},
    "cafe": {"cafeteria", "cafe", "coffee shop"},
    "soda": {"restaurante", "restaurant"},
}


class OutscraperReviewProvider:
    name = "outscraper"

    def __init__(self, api_key: str, url: str, timeout: float = 120,
                 language: str = "es", region: str = "CR", sort: str = "newest") -> None:
        if not api_key:
            raise ValueError("OUTSCRAPER_API_KEY es obligatoria para el proveedor Outscraper")
        self.api_key, self.url, self.timeout = api_key, url, timeout
        self.language, self.region, self.sort = language, region, sort

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=10),
           retry=retry_if_exception_type((httpx.TimeoutException, httpx.NetworkError)))
    def _request(self, queries: list[str], limit: int) -> httpx.Response:
        response = httpx.get(self.url, headers={"X-API-KEY": self.api_key},
                             params={"query": queries, "reviewsLimit": limit, "limit": 1,
                                     "language": self.language, "region": self.region,
                                     "sort": self.sort, "source": "google", "async": "false"},
                             timeout=self.timeout)
        if response.status_code == 429:
            raise RuntimeError("Outscraper agotó el límite de uso (HTTP 429)")
        response.raise_for_status()
        return response

    def fetch_reviews(self, businesses: list[BusinessInput],
                      limit_per_business: int | None = None) -> ProviderResult:
        queries = [b.google_place_id or b.google_maps_url or b.source_query
                   or f"{b.business_name}, {b.canton or b.province or ''}" for b in businesses]
        response = self._request(queries, limit_per_business or 100)
        payload = response.json()
        request_id = (payload.get("id") if isinstance(payload, dict) else None) or \
            response.headers.get("x-request-id", uuid.uuid4().hex)
        rows = payload.get("data", payload) if isinstance(payload, dict) else payload
        reviews: list[RawReview] = []
        errors: list[str] = []
        for business, result in zip(businesses, rows if isinstance(rows, list) else []):
            if not isinstance(result, dict):
                errors.append(f"{business.business_id}: respuesta vacía o inválida")
                continue
            if not _matches_expected_category(business.category, result):
                actual = result.get("type") or result.get("category") or "desconocida"
                errors.append(
                    f"{business.business_id}: categoría incompatible; "
                    f"se esperaba {business.category} y Outscraper devolvió {actual}")
                continue
            source_business_id = str(result.get("place_id") or result.get("google_id") or "")
            for item in result.get("reviews_data", result.get("reviews", [])) or []:
                try:
                    reviews.append(RawReview(
                        business_id=business.business_id,
                        source_business_id=source_business_id,
                        source_review_id=str(item.get("review_id") or item.get("reviews_id")
                                             or item.get("review_link") or "") or None,
                        review_url=item.get("review_link"),
                        rating=item.get("review_rating") or item.get("rating"),
                        review_text=item.get("review_text") or item.get("text"),
                        review_date=_parse_datetime(item.get("review_datetime_utc")
                                                    or item.get("review_timestamp")),
                        author_name=item.get("author_title") or item.get("author_name"),
                        author_review_count=item.get("author_reviews_count"),
                        author_local_guide=item.get("author_is_local_guide"),
                        owner_response=item.get("owner_answer"),
                        owner_response_date=_parse_datetime(item.get("owner_answer_timestamp_datetime_utc")
                                                            or item.get("owner_answer_timestamp")),
                        payload=item,
                    ))
                except Exception as exc:
                    errors.append(f"{business.business_id}: {exc}")
        logger.info("Outscraper completado", extra={"provider": self.name,
                    "record_count": len(reviews), "status": "success"})
        return ProviderResult(reviews=reviews, request_id=request_id,
                              raw_payload=payload, errors=errors)


def _parse_datetime(value):
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, tz=timezone.utc)
    for pattern in ("%m/%d/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            parsed = datetime.strptime(str(value), pattern)
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return value


def _matches_expected_category(expected: str, result: dict) -> bool:
    terms = CATEGORY_TERMS.get(_normalize(expected))
    if not terms:
        return True
    actual = " ".join(str(result.get(key) or "") for key in ("type", "category", "subtypes"))
    normalized = _normalize(actual)
    return any(term in normalized for term in terms)


def _normalize(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value.casefold())
    return "".join(character for character in decomposed if not unicodedata.combining(character))
