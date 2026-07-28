from pathlib import Path

import pandas as pd

from review_knowledge_builder.config import load_config
from review_knowledge_builder.pipeline import PipelineRunner
from review_knowledge_builder.synapseflow import (
    build_synapseflow_tables, publish_synapseflow)


def _built_config(tmp_path: Path) -> dict:
    config = load_config()
    config["storage"]["base_path"] = str(tmp_path / "data")
    config["storage"]["s3_bucket"] = "example-bucket"
    config["storage"]["s3_prefix"] = "synapseflow/reviews/v1"
    config["synapseflow"]["min_group_size"] = 2
    input_path = tmp_path / "businesses.csv"
    pd.DataFrame([{
        "business_id": "b1",
        "business_name": "Café Demo",
        "category": "CAFETERIA",
        "latitude": 9.86,
        "longitude": -83.92,
    }]).to_csv(input_path, index=False)
    PipelineRunner(config).build(input_path, "mock", reviews_per_business=5)
    return config


def test_synapseflow_tables_are_geographic_and_privacy_safe(tmp_path: Path):
    config = _built_config(tmp_path)

    tables = build_synapseflow_tables(config, Path("config/topics.yaml"))

    assert set(tables) == {
        "dim_businesses", "fact_review_signals", "bridge_review_topics",
        "agg_business_knowledge", "agg_business_topic_knowledge",
        "agg_geo_sentiment", "agg_geo_industry_sentiment",
        "semantic_entities", "semantic_relations",
    }
    dimension = tables["dim_businesses"]
    assert dimension.loc[0, "industry"] == "food_service"
    assert dimension.loc[0, "geo_cell_id"].startswith("grid_")
    fact = tables["fact_review_signals"]
    assert len(fact) == 5
    assert not {
        "author_name", "author_hash", "review_text", "review_url",
        "owner_response",
    } & set(fact.columns)
    knowledge = tables["agg_business_knowledge"]
    assert {
        "polarization_score", "positive_sentiment_pct", "latitude", "longitude",
    } <= set(knowledge.columns)


def test_synapseflow_publication_writes_immutable_and_latest_packages(tmp_path: Path):
    config = _built_config(tmp_path)
    client = FakeS3Client()

    manifest = publish_synapseflow(
        config, Path("config/topics.yaml"), s3_client=client)

    run_id = manifest["run_id"]
    keys = [item["Key"] for item in client.objects]
    assert f"synapseflow/reviews/v1/runs/{run_id}/_SUCCESS.json" in keys
    assert "synapseflow/reviews/v1/latest/_SUCCESS.json" in keys
    assert "synapseflow/reviews/v1/latest/tables/dim_businesses.parquet" in keys
    assert keys[-1] == "synapseflow/reviews/v1/latest/_SUCCESS.json"
    assert manifest["privacy"]["minimum_aggregate_group_size"] == 2
    assert (tmp_path / "data/synapseflow/runs" / run_id /
            "metadata/dataset_manifest.json").exists()


class FakeS3Client:
    def __init__(self):
        self.objects = []

    def put_object(self, **kwargs):
        self.objects.append(kwargs)
        return {"ETag": '"test"'}
