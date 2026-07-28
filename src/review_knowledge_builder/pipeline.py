from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import hashlib
import logging
import uuid
import pandas as pd
from review_knowledge_builder import __version__
from review_knowledge_builder.aggregation import (
    benchmarks, business_metrics, business_topic_metrics, category_topic_metrics, insights)
from review_knowledge_builder.config import config_hash
from review_knowledge_builder.ingestion import (
    load_businesses, read_raw_businesses, read_raw_metadata, read_raw_reviews, write_raw)
from review_knowledge_builder.input_sources import materialize_input
from review_knowledge_builder.nlp import TopicClassifier, enrich_reviews
from review_knowledge_builder.processing import normalize_reviews
from review_knowledge_builder.providers import MockReviewProvider, OutscraperReviewProvider
from review_knowledge_builder.storage import LocalArtifactStore

logger = logging.getLogger(__name__)


class PipelineRunner:
    def __init__(self, config: dict, config_dir: Path = Path("config")) -> None:
        self.config = config
        self.base = Path(config["storage"]["base_path"])
        self.store = LocalArtifactStore(self.base)
        self.topics_path = config_dir / "topics.yaml"

    def _provider(self, name: str):
        if name == "mock":
            return MockReviewProvider()
        if name == "outscraper":
            cfg = self.config["provider"]
            return OutscraperReviewProvider(
                cfg["api_key"], cfg["outscraper_url"],
                language=cfg.get("language", "es"), region=cfg.get("region", "CR"),
                sort=cfg.get("sort", "newest"))
        raise ValueError(f"Proveedor no soportado: {name}")

    def estimate(self, business_count: int, reviews_per_business: int, provider: str) -> dict:
        maximum = business_count * reviews_per_business
        cost_config = self.config.get("cost_estimation", {})
        rate = cost_config.get("estimated_price_per_1000_reviews")
        free_allowance = cost_config.get("free_review_allowance", 0)
        billable = max(0, maximum - free_allowance)
        return {"selected_businesses": business_count, "reviews_per_business": reviews_per_business,
                "maximum_reviews": maximum, "provider": provider,
                "currency": self.config.get("cost_estimation", {}).get("currency", "USD"),
                "free_review_allowance": free_allowance,
                "estimated_cost": billable / 1000 * rate if rate is not None else None}

    def configured_business_source(self, input_source: str | None = None) -> str:
        source = input_source or self.config.get("input", {}).get("businesses_uri")
        if not source:
            raise ValueError(
                "Indique --input o configure BUSINESSES_S3_URI con la base oficial")
        return str(source)

    def validate_business_source(self, input_source: str | None = None) -> dict:
        source = self.configured_business_source(input_source)
        input_config = self.config.get("input", {})
        with materialize_input(
            source,
            region=self.config.get("storage", {}).get("aws_region", ""),
            max_file_size_mb=input_config.get("max_file_size_mb", 10),
        ) as materialized:
            businesses = load_businesses(
                materialized.path, max_rows=input_config.get("max_rows", 10_000))
            return {
                "source": materialized.source,
                "source_metadata": materialized.metadata,
                "business_count": len(businesses),
                "active_business_count": sum(business.active for business in businesses),
            }

    def build_source(self, input_source: str | None = None,
                     provider_name: str | None = None,
                     limit_businesses: int | None = None,
                     reviews_per_business: int | None = None,
                     force: bool = False, dry_run: bool = False,
                     run_id: str | None = None) -> dict:
        source = self.configured_business_source(input_source)
        input_config = self.config.get("input", {})
        with materialize_input(
            source,
            region=self.config.get("storage", {}).get("aws_region", ""),
            max_file_size_mb=input_config.get("max_file_size_mb", 10),
        ) as materialized:
            return self.build(
                materialized.path, provider_name, limit_businesses,
                reviews_per_business, force, dry_run, run_id,
                input_reference=materialized.source,
                input_metadata=materialized.metadata,
            )

    def build(self, input_path: Path, provider_name: str | None = None,
              limit_businesses: int | None = None, reviews_per_business: int | None = None,
              force: bool = False, dry_run: bool = False, run_id: str | None = None,
              input_reference: str | None = None,
              input_metadata: dict | None = None) -> dict:
        started = datetime.now(timezone.utc)
        run_id = run_id or uuid.uuid4().hex
        pcfg = self.config["provider"]
        provider_name = provider_name or pcfg["name"]
        limit_businesses = limit_businesses or pcfg["max_businesses"]
        reviews_per_business = reviews_per_business or pcfg["max_reviews_per_business"]
        max_rows = self.config.get("input", {}).get("max_rows", 10_000)
        businesses = [
            business for business in load_businesses(input_path, max_rows=max_rows)
            if business.active
        ][:limit_businesses]
        input_reference = input_reference or str(input_path)
        input_metadata = input_metadata or {
            "type": "local", "uri": str(input_path),
            "size_bytes": input_path.stat().st_size,
        }
        estimate = self.estimate(len(businesses), reviews_per_business, provider_name)
        if dry_run:
            return {
                "run_id": run_id, "status": "dry_run", "estimate": estimate,
                "input_source": input_metadata,
            }
        provider = self._provider(provider_name)
        result = provider.fetch_reviews(businesses, reviews_per_business)
        raw_path = write_raw(result, businesses, self.base, provider_name, run_id, {
            "date": started.date().isoformat(), "run_id": run_id, "started_at": started,
            "status": "partial_success" if result.errors else "success",
            "business_count": len(businesses), "parameters": estimate, "force": force,
            "input_source": input_metadata})
        reviews, topic_relations, insight_frame, artifacts = self._curate(
            raw_path, businesses, run_id, provider_name, merge_existing=True)
        output_files = self._write_artifacts(artifacts)
        manifest = {
            "run_id": run_id, "pipeline_name": self.config["project"]["name"],
            "pipeline_version": __version__, "started_at": started,
            "finished_at": datetime.now(timezone.utc), "status": "success",
            "provider": provider_name, "input_business_count": len(businesses),
            "processed_business_count": int(reviews.business_id.nunique()) if not reviews.empty else 0,
            "raw_review_count": len(result.reviews),
            "valid_review_count": int((reviews.is_valid & ~reviews.is_duplicate).sum()) if not reviews.empty else 0,
            "duplicate_review_count": int(reviews.is_duplicate.sum()) if not reviews.empty else 0,
            "enriched_review_count": len(reviews), "topic_relation_count": len(topic_relations),
            "insight_count": len(insight_frame),
            "input_files": [input_reference, str(raw_path)],
            "input_source": input_metadata,
            "output_files": output_files, "configuration_hash": config_hash(self.config),
            "errors": result.errors, "warnings": [],
            "estimated_provider_cost": result.estimated_cost,
        }
        self.store.write_json("curated/pipeline_manifest.json", manifest)
        logger.info("Pipeline completo", extra={"run_id": run_id, "stage": "build",
                    "record_count": len(reviews), "status": "success"})
        return manifest

    def rebuild_from_raw(self, raw_path: Path) -> dict:
        metadata = read_raw_metadata(raw_path)
        businesses = read_raw_businesses(raw_path)
        raw_reviews = read_raw_reviews(raw_path)
        run_id = str(metadata.get("run_id") or raw_path.name.removeprefix("run_id="))
        provider_name = str(metadata.get("provider") or "unknown")
        started_value = metadata.get("started_at")
        started = datetime.fromisoformat(started_value) if isinstance(started_value, str) else \
            started_value or datetime.now(timezone.utc)
        reviews, topic_relations, insight_frame, artifacts = self._curate(
            raw_path, businesses, run_id, provider_name, merge_existing=False)
        output_files = self._write_artifacts(artifacts)
        manifest = {
            "run_id": run_id, "pipeline_name": self.config["project"]["name"],
            "pipeline_version": __version__, "started_at": started,
            "finished_at": datetime.now(timezone.utc), "status": "success",
            "provider": provider_name, "input_business_count": len(businesses),
            "processed_business_count": int(reviews.business_id.nunique()) if not reviews.empty else 0,
            "raw_review_count": len(raw_reviews),
            "valid_review_count": int((reviews.is_valid & ~reviews.is_duplicate).sum()) if not reviews.empty else 0,
            "duplicate_review_count": int(reviews.is_duplicate.sum()) if not reviews.empty else 0,
            "enriched_review_count": len(reviews), "topic_relation_count": len(topic_relations),
            "insight_count": len(insight_frame), "input_files": [str(raw_path)],
            "output_files": output_files, "configuration_hash": config_hash(self.config),
            "errors": metadata.get("errors", []),
            "warnings": ["Artefactos curados reconstruidos desde raw; no se consultó al proveedor"],
            "estimated_provider_cost": metadata.get("estimated_cost"),
            "rebuilt_from_raw": True,
        }
        self.store.write_json("curated/pipeline_manifest.json", manifest)
        logger.info("Curados reconstruidos desde raw", extra={"run_id": run_id, "stage": "rebuild",
                    "record_count": len(reviews), "status": "success"})
        return manifest

    def rebuild_curated_source(self, input_source: str | None,
                               provider_name: str) -> dict:
        source = self.configured_business_source(input_source)
        input_config = self.config.get("input", {})
        with materialize_input(
            source,
            region=self.config.get("storage", {}).get("aws_region", ""),
            max_file_size_mb=input_config.get("max_file_size_mb", 10),
        ) as materialized:
            return self.rebuild_curated(
                materialized.path, provider_name,
                input_reference=materialized.source,
                input_metadata=materialized.metadata,
            )

    def rebuild_curated(self, input_path: Path, provider_name: str,
                        input_reference: str | None = None,
                        input_metadata: dict | None = None) -> dict:
        started = datetime.now(timezone.utc)
        run_id = uuid.uuid4().hex
        max_rows = self.config.get("input", {}).get("max_rows", 10_000)
        businesses = [
            business for business in load_businesses(input_path, max_rows=max_rows)
            if business.active
        ]
        input_reference = input_reference or str(input_path)
        input_metadata = input_metadata or {
            "type": "local", "uri": str(input_path),
            "size_bytes": input_path.stat().st_size,
        }
        if not businesses:
            raise ValueError("No hay comercios activos para reconstruir los curados")
        if not self.store.exists("curated/reviews.parquet"):
            raise FileNotFoundError("No existe data/curated/reviews.parquet para reconstruir")
        previous = self.store.read_dataframe("curated/reviews.parquet")
        selected_ids = {business.business_id for business in businesses}
        reviews = previous[
            (previous.source == provider_name) & previous.business_id.isin(selected_ids)
        ].copy()
        if reviews.empty:
            raise ValueError("No hay reseñas que coincidan con el proveedor y comercios activos")
        excluded_count = len(previous) - len(reviews)
        reviews = self._refresh_business_metadata(reviews, businesses)
        reviews = enrich_reviews(reviews)
        business_frame = pd.DataFrame([business.model_dump() for business in businesses])
        topic_relations, insight_frame, artifacts = self._build_artifacts(
            reviews, business_frame)
        output_files = self._write_artifacts(artifacts)
        source_run_ids = sorted(reviews.extraction_run_id.dropna().astype(str).unique())
        raw_paths = []
        for source_run_id in source_run_ids:
            raw_paths.extend(str(path) for path in self.base.glob(
                f"raw/provider={provider_name}/extraction_date=*/run_id={source_run_id}"))
        manifest = {
            "run_id": run_id, "pipeline_name": self.config["project"]["name"],
            "pipeline_version": __version__, "started_at": started,
            "finished_at": datetime.now(timezone.utc), "status": "success",
            "provider": provider_name, "input_business_count": len(businesses),
            "processed_business_count": int(reviews.business_id.nunique()),
            "raw_review_count": len(reviews),
            "valid_review_count": int((reviews.is_valid & ~reviews.is_duplicate).sum()),
            "duplicate_review_count": int(reviews.is_duplicate.sum()),
            "enriched_review_count": len(reviews), "topic_relation_count": len(topic_relations),
            "insight_count": len(insight_frame),
            "input_files": [input_reference, *sorted(raw_paths)],
            "input_source": input_metadata,
            "output_files": output_files, "configuration_hash": config_hash(self.config),
            "errors": [],
            "warnings": [
                f"Curados reconstruidos sin consultar al proveedor; "
                f"se excluyeron {excluded_count} reseñas fuera del alcance activo"
            ],
            "estimated_provider_cost": 0.0,
            "rebuilt_from_curated": True,
            "source_run_ids": source_run_ids,
            "excluded_review_count": excluded_count,
        }
        self.store.write_json("curated/pipeline_manifest.json", manifest)
        logger.info("Curados reconstruidos desde selección activa", extra={
            "run_id": run_id, "stage": "rebuild", "record_count": len(reviews),
            "status": "success"})
        return manifest

    def _curate(self, raw_path: Path, businesses: list, run_id: str,
                provider_name: str, merge_existing: bool) -> tuple:
        normalized = normalize_reviews(
            read_raw_reviews(raw_path), businesses, run_id, provider_name,
            self.config["privacy"]["author_hash_salt"])
        reviews = enrich_reviews(normalized)
        if merge_existing:
            reviews = self._merge_existing(reviews, provider_name)
        business_frame = self._business_frame(businesses, reviews, merge_existing)
        topic_relations, insight_frame, artifacts = self._build_artifacts(
            reviews, business_frame)
        return reviews, topic_relations, insight_frame, artifacts

    def _build_artifacts(self, reviews: pd.DataFrame,
                         business_frame: pd.DataFrame) -> tuple:
        topic_relations = TopicClassifier(self.topics_path).classify(reviews)
        bm = business_metrics(reviews)
        btm = business_topic_metrics(reviews, topic_relations)
        ctm = category_topic_metrics(reviews, topic_relations)
        bench = benchmarks(bm, btm)
        insight_frame = insights(bm, btm, bench, __version__)
        artifacts = {
            "reviews.parquet": reviews, "review_topics.parquet": topic_relations,
            "businesses.parquet": business_frame, "business_metrics.parquet": bm,
            "business_topic_metrics.parquet": btm, "category_topic_metrics.parquet": ctm,
            "business_benchmarks.parquet": bench, "market_insights.parquet": insight_frame}
        return topic_relations, insight_frame, artifacts

    @staticmethod
    def _refresh_business_metadata(reviews: pd.DataFrame, businesses: list) -> pd.DataFrame:
        excluded = {"address", "google_maps_url", "google_place_id", "source_query", "active"}
        for business in businesses:
            selected = reviews.business_id == business.business_id
            for column, value in business.model_dump(exclude=excluded).items():
                if column in reviews.columns:
                    reviews.loc[selected, column] = value
        return reviews

    def _write_artifacts(self, artifacts: dict[str, pd.DataFrame]) -> list[dict]:
        output_files = []
        for name, frame in artifacts.items():
            path = self.store.write_dataframe(f"curated/{name}", frame)
            output_files.append({"path": str(path), "sha256": _checksum(path), "rows": len(frame)})
        return output_files

    def _business_frame(self, businesses: list, reviews: pd.DataFrame,
                        merge_existing: bool) -> pd.DataFrame:
        current = pd.DataFrame([business.model_dump() for business in businesses])
        if not merge_existing or not self.store.exists("curated/businesses.parquet"):
            return current
        previous = self.store.read_dataframe("curated/businesses.parquet")
        selected_ids = set(reviews.business_id) if not reviews.empty else set()
        previous = previous[previous.business_id.isin(selected_ids)]
        return pd.concat([previous, current], ignore_index=True).drop_duplicates(
            "business_id", keep="last").reset_index(drop=True)

    def _merge_existing(self, current: pd.DataFrame, provider_name: str) -> pd.DataFrame:
        if not self.store.exists("curated/reviews.parquet"):
            return current
        previous = self.store.read_dataframe("curated/reviews.parquet")
        if "source" in previous.columns:
            previous = previous[previous.source == provider_name]
        if previous.empty:
            return current
        if current.empty:
            return previous.reset_index(drop=True)
        combined = pd.concat([previous, current], ignore_index=True)
        combined = combined.sort_values("extracted_at")
        first = combined.groupby("review_fingerprint")["first_observed_at"].transform("min")
        last = combined.groupby("review_fingerprint")["last_observed_at"].transform("max")
        combined["first_observed_at"], combined["last_observed_at"] = first, last
        combined = combined.drop_duplicates("review_fingerprint", keep="last").reset_index(drop=True)
        combined["is_duplicate"] = False
        combined["quality_flags"] = combined.quality_flags.map(
            lambda flags: [flag for flag in flags if flag != "duplicate"])
        return combined


def _checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
