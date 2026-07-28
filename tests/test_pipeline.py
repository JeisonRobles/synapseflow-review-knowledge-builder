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


def test_build_source_records_official_input(tmp_path: Path):
    config = load_config()
    config["storage"]["base_path"] = str(tmp_path / "data")
    input_path = tmp_path / "businesses.csv"
    pd.DataFrame([{"business_id": "b1", "business_name": "Demo",
                   "category": "supermarket"}]).to_csv(input_path, index=False)
    runner = PipelineRunner(config)

    result = runner.build_source(str(input_path), "mock", reviews_per_business=1)

    assert result["input_source"]["type"] == "local"
    assert result["input_source"]["uri"] == str(input_path)
    assert result["input_files"][0] == str(input_path)


def test_rebuild_from_raw_replaces_mixed_curated_data(tmp_path: Path):
    config = load_config()
    config["storage"]["base_path"] = str(tmp_path / "data")
    input_path = tmp_path / "businesses.csv"
    pd.DataFrame([{"business_id": "b1", "business_name": "Demo",
                   "category": "supermarket"}]).to_csv(input_path, index=False)
    runner = PipelineRunner(config)
    first = runner.build(input_path, "mock", reviews_per_business=5)
    raw_path = Path(first["input_files"][1])

    reviews_path = tmp_path / "data/curated/reviews.parquet"
    contaminated = pd.read_parquet(reviews_path)
    extra = contaminated.iloc[[0]].copy()
    extra["source"] = "other"
    extra["review_fingerprint"] = "other-fingerprint"
    extra["review_id"] = "other-review"
    pd.concat([contaminated, extra], ignore_index=True).to_parquet(reviews_path, index=False)

    rebuilt = runner.rebuild_from_raw(raw_path)
    reviews = pd.read_parquet(reviews_path)
    assert rebuilt["rebuilt_from_raw"] is True
    assert rebuilt["valid_review_count"] == 5
    assert set(reviews.source) == {"mock"}
    assert len(reviews) == 5


def test_merge_existing_excludes_other_providers(tmp_path: Path):
    config = load_config()
    config["storage"]["base_path"] = str(tmp_path / "data")
    runner = PipelineRunner(config)
    previous = pd.DataFrame({
        "source": ["mock"], "review_fingerprint": ["mock-review"],
        "extracted_at": pd.to_datetime(["2026-01-01"], utc=True),
        "first_observed_at": pd.to_datetime(["2026-01-01"], utc=True),
        "last_observed_at": pd.to_datetime(["2026-01-01"], utc=True),
        "is_duplicate": [False], "quality_flags": [[]],
    })
    current = previous.copy()
    current["source"] = "outscraper"
    current["review_fingerprint"] = "outscraper-review"
    runner.store.write_dataframe("curated/reviews.parquet", previous)

    merged = runner._merge_existing(current, "outscraper")
    assert set(merged.source) == {"outscraper"}
    assert len(merged) == 1


def test_rebuild_curated_uses_only_active_businesses(tmp_path: Path):
    config = load_config()
    config["storage"]["base_path"] = str(tmp_path / "data")
    input_path = tmp_path / "businesses.csv"
    pd.DataFrame([
        {"business_id": "b1", "business_name": "Activo", "category": "supermarket",
         "active": True},
        {"business_id": "b2", "business_name": "Excluir", "category": "supermarket",
         "active": True},
    ]).to_csv(input_path, index=False)
    runner = PipelineRunner(config)
    runner.build(input_path, "mock", reviews_per_business=2)
    frame = pd.read_csv(input_path)
    frame.loc[frame.business_id == "b2", "active"] = False
    frame.to_csv(input_path, index=False)

    rebuilt = runner.rebuild_curated(input_path, "mock")
    reviews = pd.read_parquet(tmp_path / "data/curated/reviews.parquet")
    assert rebuilt["processed_business_count"] == 1
    assert rebuilt["excluded_review_count"] == 2
    assert set(reviews.business_id) == {"b1"}


def test_parquet_store_round_trip(tmp_path: Path):
    store = LocalArtifactStore(tmp_path)
    original = pd.DataFrame({"value": [1, 2]})
    store.write_dataframe("test.parquet", original)
    pd.testing.assert_frame_equal(store.read_dataframe("test.parquet"), original)
