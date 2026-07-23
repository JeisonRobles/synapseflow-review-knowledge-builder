from pathlib import Path
import pandas as pd
from review_knowledge_builder.config import load_config
from review_knowledge_builder.pipeline import PipelineRunner
from review_knowledge_builder.storage import LocalArtifactStore


def test_mock_pipeline_and_idempotency(tmp_path: Path):
    config = load_config()
    config["storage"]["base_path"] = str(tmp_path / "data")
    input_path = tmp_path / "businesses.csv"
    pd.DataFrame([{"business_id": "b1", "business_name": "Demo",
                   "category": "supermarket"}]).to_csv(input_path, index=False)
    runner = PipelineRunner(config)
    first = runner.build(input_path, "mock", reviews_per_business=5)
    second = runner.build(input_path, "mock", reviews_per_business=5)
    reviews = pd.read_parquet(tmp_path / "data/curated/reviews.parquet")
    assert first["status"] == second["status"] == "success"
    assert len(reviews) == 5
    assert reviews.review_fingerprint.is_unique
    assert (tmp_path / "data/curated/pipeline_manifest.json").exists()


def test_parquet_store_round_trip(tmp_path: Path):
    store = LocalArtifactStore(tmp_path)
    original = pd.DataFrame({"value": [1, 2]})
    store.write_dataframe("test.parquet", original)
    pd.testing.assert_frame_equal(store.read_dataframe("test.parquet"), original)

