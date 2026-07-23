import pandas as pd
from review_knowledge_builder.aggregation import business_metrics, benchmarks, insights


def test_metrics_benchmarks_and_insights():
    reviews = pd.DataFrame([
        {"business_id": "a", "business_name": "A", "category": "retail", "canton": "Cartago",
         "is_duplicate": False, "is_valid": True, "review_text_normalized": "bien",
         "rating": 5, "sentiment_label": "positive", "has_owner_response": True,
         "review_date": pd.Timestamp("2026-01-01")},
        {"business_id": "b", "business_name": "B", "category": "retail", "canton": "Cartago",
         "is_duplicate": False, "is_valid": True, "review_text_normalized": "mal",
         "rating": 2, "sentiment_label": "negative", "has_owner_response": False,
         "review_date": pd.Timestamp("2026-01-02")},
    ])
    metrics = business_metrics(reviews)
    bench = benchmarks(metrics, pd.DataFrame())
    result = insights(metrics, pd.DataFrame(), bench, "test")
    assert set(metrics.business_id) == {"a", "b"}
    assert not bench.empty
    assert {"rating_above_category", "rating_below_category"} == set(result.insight_type)

