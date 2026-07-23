from __future__ import annotations

from pathlib import Path
import re
import unicodedata
import pandas as pd
import yaml

POSITIVE = {"excelente", "bueno", "buena", "buenos", "amable", "limpio", "rápido",
            "recomiendo", "great", "good", "excellent", "friendly", "clean", "fast", "helpful"}
NEGATIVE = {"terrible", "malo", "mala", "caro", "sucio", "lento", "agotado", "grosero",
            "awful", "bad", "expensive", "dirty", "slow", "unavailable", "rude", "long"}


def _tokens(text: str) -> list[str]:
    normalized = unicodedata.normalize("NFKC", text.casefold())
    return re.findall(r"\b[\wáéíóúüñ]+\b", normalized)


def sentiment(text: str, rating: float | None = None) -> tuple[str, float, float]:
    tokens = _tokens(text)
    lexical = sum(token in POSITIVE for token in tokens) - sum(token in NEGATIVE for token in tokens)
    lexical_score = max(-1.0, min(1.0, lexical / max(2, len(tokens) ** 0.5)))
    star_score = ((rating - 3) / 2) if rating is not None and 1 <= rating <= 5 else 0
    score = lexical_score * 0.7 + star_score * 0.3 if text else star_score
    label = "positive" if score > .15 else "negative" if score < -.15 else "neutral"
    confidence = min(.95, .5 + abs(score) * .45)
    return label, round(score, 4), round(confidence, 4)


class TopicClassifier:
    def __init__(self, path: Path) -> None:
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        self.version = str(config.get("version", "1"))
        self.topics = config["topics"]

    def classify(self, reviews: pd.DataFrame) -> pd.DataFrame:
        rows = []
        for review in reviews.itertuples():
            if not review.review_text_normalized or review.is_duplicate:
                continue
            text = review.review_text_normalized.casefold()
            for topic_id, topic in self.topics.items():
                matched = sorted({term for term in [*topic.get("terms", []), *topic.get("phrases", [])]
                                  if re.search(rf"(?<!\w){re.escape(term.casefold())}(?!\w)", text)})
                if not matched:
                    continue
                label, score, _ = sentiment(text, review.rating)
                rows.append({"review_id": review.review_id, "business_id": review.business_id,
                             "topic_id": topic_id, "topic_match_method": "dictionary_phrase",
                             "topic_score": min(1.0, .5 + .1 * len(matched)),
                             "topic_sentiment_label": label, "topic_sentiment_score": score,
                             "matched_terms": matched, "model_version": self.version})
        return pd.DataFrame(rows, columns=[
            "review_id", "business_id", "topic_id", "topic_match_method", "topic_score",
            "topic_sentiment_label", "topic_sentiment_score", "matched_terms", "model_version"])


def enrich_reviews(reviews: pd.DataFrame) -> pd.DataFrame:
    enriched = reviews.copy()
    values = [sentiment(row.review_text_normalized, row.rating) for row in enriched.itertuples()]
    if values:
        enriched[["sentiment_label", "sentiment_score", "sentiment_confidence"]] = values
    else:
        enriched["sentiment_label"] = pd.Series(dtype="string")
        enriched["sentiment_score"] = pd.Series(dtype=float)
        enriched["sentiment_confidence"] = pd.Series(dtype=float)
    enriched["sentiment_model"] = "synapseflow-lexicon-stars-v1"
    return enriched

