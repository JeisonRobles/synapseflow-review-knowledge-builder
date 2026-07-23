from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import pandas as pd


def business_metrics(reviews: pd.DataFrame) -> pd.DataFrame:
    valid = reviews[(~reviews.is_duplicate) & reviews.is_valid]
    rows = []
    for keys, group in valid.groupby(["business_id", "business_name", "category", "canton"], dropna=False):
        counts = group.sentiment_label.value_counts()
        rows.append(dict(zip(["business_id", "business_name", "category", "canton"], keys)) | {
            "review_count": len(group), "text_review_count": int(group.review_text_normalized.ne("").sum()),
            "average_rating": group.rating.mean(),
            "positive_review_pct": counts.get("positive", 0) / len(group),
            "neutral_review_pct": counts.get("neutral", 0) / len(group),
            "negative_review_pct": counts.get("negative", 0) / len(group),
            "owner_response_rate": group.has_owner_response.mean(),
            "latest_review_date": group.review_date.max(),
            "earliest_review_date": group.review_date.min()})
    return pd.DataFrame(rows)


def business_topic_metrics(reviews: pd.DataFrame, topics: pd.DataFrame) -> pd.DataFrame:
    unique_reviews = reviews[(~reviews.is_duplicate) & reviews.is_valid]
    totals = unique_reviews.groupby("business_id").size()
    merged = topics.merge(unique_reviews[["review_id", "rating"]], on="review_id", how="left")
    rows = []
    for (business_id, topic_id), group in merged.groupby(["business_id", "topic_id"]):
        counts = group.topic_sentiment_label.value_counts()
        total = len(group)
        rows.append({"business_id": business_id, "topic_id": topic_id, "mention_count": total,
                     "mention_rate": total / totals.get(business_id, total),
                     "positive_mentions": counts.get("positive", 0), "neutral_mentions": counts.get("neutral", 0),
                     "negative_mentions": counts.get("negative", 0),
                     "positive_rate": counts.get("positive", 0) / total,
                     "negative_rate": counts.get("negative", 0) / total,
                     "average_topic_sentiment": group.topic_sentiment_score.mean(),
                     "average_rating_when_mentioned": group.rating.mean()})
    return pd.DataFrame(rows)


def category_topic_metrics(reviews: pd.DataFrame, topics: pd.DataFrame) -> pd.DataFrame:
    meta = reviews[["review_id", "business_id", "category", "canton"]].drop_duplicates("review_id")
    merged = topics.merge(meta, on=["review_id", "business_id"])
    review_totals = reviews[(~reviews.is_duplicate) & reviews.is_valid].groupby(["category", "canton"], dropna=False).size()
    rows = []
    for (category, canton, topic_id), group in merged.groupby(["category", "canton", "topic_id"], dropna=False):
        counts = group.topic_sentiment_label.value_counts()
        total = len(group)
        rows.append({"category": category, "canton": canton, "topic_id": topic_id,
                     "business_count": group.business_id.nunique(),
                     "review_count": int(review_totals.get((category, canton), total)),
                     "mention_count": total, "mention_rate": total / review_totals.get((category, canton), total),
                     "positive_rate": counts.get("positive", 0) / total,
                     "negative_rate": counts.get("negative", 0) / total,
                     "average_topic_sentiment": group.topic_sentiment_score.mean()})
    return pd.DataFrame(rows)


def benchmarks(metrics: pd.DataFrame, topic_metrics: pd.DataFrame) -> pd.DataFrame:
    rows = []
    def add(frame: pd.DataFrame, metric: str, name: str, invert: bool = False) -> None:
        for category, group in frame.groupby("category"):
            for row in group.itertuples():
                values = group[metric]
                percentile = float((values <= getattr(row, metric)).mean())
                if invert: percentile = 1 - percentile
                rows.append({"business_id": row.business_id, "metric_name": name,
                             "business_value": getattr(row, metric), "category_average": values.mean(),
                             "category_median": values.median(), "percentile": percentile,
                             "difference_vs_category": getattr(row, metric) - values.mean()})
    add(metrics, "average_rating", "average_rating")
    add(metrics, "positive_review_pct", "positive_review_pct")
    if not topic_metrics.empty:
        joined = topic_metrics.merge(metrics[["business_id", "category"]], on="business_id")
        for topic_id in ["waiting_time", "cleanliness", "price"]:
            subset = joined[joined.topic_id == topic_id]
            if not subset.empty:
                add(subset, "negative_rate" if topic_id != "cleanliness" else "positive_rate",
                    f"{topic_id}_{'positive' if topic_id == 'cleanliness' else 'negative'}_rate",
                    invert=topic_id != "cleanliness")
    return pd.DataFrame(rows)


def insights(metrics: pd.DataFrame, topic_metrics: pd.DataFrame, benchmark: pd.DataFrame,
             pipeline_version: str) -> pd.DataFrame:
    now = datetime.now(timezone.utc)
    rows = []
    names = metrics.set_index("business_id").business_name.to_dict()
    for item in benchmark.itertuples():
        if item.metric_name == "average_rating" and abs(item.difference_vs_category) >= .25:
            kind = "rating_above_category" if item.difference_vs_category > 0 else "rating_below_category"
            rows.append(_insight(item.business_id, kind, None, item.metric_name, item.business_value,
                                 item.category_average, item.difference_vs_category,
                                 "Valoración frente a categoría", "Rating versus category",
                                 f"{names[item.business_id]} está {abs(item.difference_vs_category):.2f} estrellas "
                                 f"{'por encima' if item.difference_vs_category > 0 else 'por debajo'} del promedio.",
                                 f"{names[item.business_id]} is {abs(item.difference_vs_category):.2f} stars "
                                 f"{'above' if item.difference_vs_category > 0 else 'below'} the category average.",
                                 now, pipeline_version))
    for item in topic_metrics.itertuples():
        if item.mention_rate >= .2 and item.negative_rate >= .5:
            rows.append(_insight(item.business_id, "topic_weakness", item.topic_id, "negative_rate",
                                 item.negative_rate, .5, item.negative_rate - .5,
                                 "Tema crítico frecuente", "Frequent critical topic",
                                 f"{item.topic_id} aparece con sentimiento negativo en {item.negative_rate:.0%} de sus menciones.",
                                 f"{item.topic_id} is negative in {item.negative_rate:.0%} of its mentions.",
                                 now, pipeline_version, "high"))
        elif item.mention_rate >= .2 and item.positive_rate >= .6:
            rows.append(_insight(item.business_id, "topic_strength", item.topic_id, "positive_rate",
                                 item.positive_rate, .6, item.positive_rate - .6,
                                 "Fortaleza temática", "Topic strength",
                                 f"{item.topic_id} es una fortaleza con {item.positive_rate:.0%} de menciones positivas.",
                                 f"{item.topic_id} is a strength with {item.positive_rate:.0%} positive mentions.",
                                 now, pipeline_version))
    return pd.DataFrame(rows)


def _insight(scope_id, kind, topic, metric, value, comparison, difference, title_es, title_en,
             description_es, description_en, generated_at, version, severity="medium"):
    identity = f"{scope_id}|{kind}|{topic}|{metric}"
    return {"insight_id": hashlib.sha256(identity.encode()).hexdigest()[:24],
            "scope_type": "business", "scope_id": scope_id, "insight_type": kind,
            "topic_id": topic, "metric_name": metric, "metric_value": value,
            "comparison_value": comparison, "difference": difference, "severity": severity,
            "confidence": .8, "title_es": title_es, "description_es": description_es,
            "title_en": title_en, "description_en": description_en,
            "generated_at": generated_at, "pipeline_version": version}
