from pathlib import Path
import pandas as pd
from review_knowledge_builder.nlp import TopicClassifier, sentiment


def test_sentiment_and_topics_are_explainable():
    label, score, confidence = sentiment("Excelente atención y local limpio", 5)
    assert label == "positive" and score > 0 and confidence >= .5
    reviews = pd.DataFrame([{"review_id": "r1", "business_id": "b1",
                             "review_text_normalized": "precios buenos y local limpio",
                             "rating": 5, "is_duplicate": False}])
    topics = TopicClassifier(Path("config/topics.yaml")).classify(reviews)
    assert {"price", "cleanliness"} <= set(topics.topic_id)
    assert topics.matched_terms.map(bool).all()

