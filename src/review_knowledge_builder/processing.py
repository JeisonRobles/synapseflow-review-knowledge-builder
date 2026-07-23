from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import re
import unicodedata
import pandas as pd
from langdetect import detect, DetectorFactory, LangDetectException
from review_knowledge_builder.models import BusinessInput, RawReview

DetectorFactory.seed = 0


def normalize_text(value: str | None) -> str:
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", value or "")).strip()


def author_hash(name: str | None, salt: str) -> str | None:
    return hashlib.sha256(f"{salt}|{normalize_text(name).casefold()}".encode()).hexdigest() if name else None


def fingerprint(review: RawReview) -> str:
    identity = review.source_review_id or "|".join([
        review.business_id, normalize_text(review.review_text).casefold(),
        str(review.rating or ""), str(review.review_date.date() if review.review_date else "")
    ])
    return hashlib.sha256(identity.encode()).hexdigest()


def detect_language(text: str) -> str:
    if len(text) < 4:
        return "unknown"
    try:
        language = detect(text)
        return language if language in {"es", "en"} else "unknown"
    except LangDetectException:
        return "unknown"


def normalize_reviews(raw: list[dict], businesses: list[BusinessInput], run_id: str,
                      provider: str, salt: str) -> pd.DataFrame:
    business_map = {b.business_id: b for b in businesses}
    now = datetime.now(timezone.utc)
    rows = []
    for item in raw:
        review = RawReview.model_validate(item)
        business = business_map.get(review.business_id)
        if not business:
            continue
        text = normalize_text(review.review_text)
        language = detect_language(text)
        flags = []
        if not text: flags.append("empty_text")
        elif len(text) < 12: flags.append("very_short_text")
        if language == "unknown" and text: flags.append("unsupported_language")
        if review.rating is None or not 1 <= review.rating <= 5: flags.append("invalid_rating")
        if not review.review_date: flags.append("missing_review_date")
        fp = fingerprint(review)
        rows.append({
            "review_id": fp[:24], "review_fingerprint": fp,
            **business.model_dump(exclude={"address", "google_maps_url", "google_place_id",
                                           "source_query", "active"}),
            "source": provider, "source_business_id": review.source_business_id,
            "source_review_id": review.source_review_id, "review_url": review.review_url,
            "rating": review.rating, "review_text": review.review_text or "",
            "review_text_normalized": text, "review_language": language,
            "review_date": review.review_date,
            "review_year": review.review_date.year if review.review_date else None,
            "review_month": review.review_date.month if review.review_date else None,
            "review_day_of_week": review.review_date.strftime("%A") if review.review_date else None,
            "author_hash": author_hash(review.author_name, salt),
            "author_review_count": review.author_review_count,
            "author_local_guide": review.author_local_guide,
            "owner_response": review.owner_response,
            "owner_response_date": review.owner_response_date,
            "has_owner_response": bool(review.owner_response),
            "extraction_run_id": run_id, "extracted_at": now,
            "source_updated_at": review.source_updated_at,
            "first_observed_at": now, "last_observed_at": now,
            "is_duplicate": False, "is_valid": "invalid_rating" not in flags,
            "quality_flags": flags,
        })
    frame = pd.DataFrame(rows)
    if not frame.empty:
        frame["is_duplicate"] = frame.duplicated("review_fingerprint", keep="first")
        frame.loc[frame.is_duplicate, "quality_flags"] = frame.loc[frame.is_duplicate, "quality_flags"].map(
            lambda flags: [*flags, "duplicate"])
    return frame
