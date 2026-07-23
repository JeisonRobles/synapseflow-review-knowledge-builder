from datetime import datetime, timezone
from review_knowledge_builder.models import RawReview
from review_knowledge_builder.processing import author_hash, detect_language, fingerprint, normalize_text


def test_normalization_hash_and_fingerprint_are_deterministic():
    assert normalize_text("  Hola\n mundo  ") == "Hola mundo"
    assert author_hash("Ana", "salt") == author_hash("Ana", "salt")
    review = RawReview(business_id="b1", source_review_id="r1", review_text="Texto")
    assert fingerprint(review) == fingerprint(review)


def test_language_detection():
    assert detect_language("Este supermercado tiene precios muy buenos y excelente atención") == "es"
    assert detect_language("This store has good prices and excellent customer service") == "en"
    assert detect_language("") == "unknown"

