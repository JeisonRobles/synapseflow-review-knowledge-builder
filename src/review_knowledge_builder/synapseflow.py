from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import hashlib
import io
import json
import math
import re
import unicodedata

import pandas as pd
import yaml


SCHEMA_VERSION = "1.0.0"

TABLE_DEFINITIONS = {
    "dim_businesses": {
        "description": "Dimensión pública de comercios con industria y geolocalización.",
        "grain": "Una fila por comercio.",
    },
    "fact_review_signals": {
        "description": "Señales anonimizadas por reseña; excluye texto, autor y URL.",
        "grain": "Una fila por reseña válida y no duplicada.",
    },
    "bridge_review_topics": {
        "description": "Relación semántica entre reseñas anonimizadas y temas.",
        "grain": "Una fila por reseña y tema detectado.",
    },
    "agg_business_knowledge": {
        "description": "Métricas de reputación, sentimiento y polarización por comercio.",
        "grain": "Una fila por comercio con reseñas.",
    },
    "agg_business_topic_knowledge": {
        "description": "Conocimiento temático agregado por comercio.",
        "grain": "Una fila por comercio y tema con el mínimo de menciones.",
    },
    "agg_geo_sentiment": {
        "description": "Métricas de sentimiento por celda geográfica para heatmaps.",
        "grain": "Una fila por celda geográfica.",
    },
    "agg_geo_industry_sentiment": {
        "description": "Métricas de sentimiento por celda geográfica e industria.",
        "grain": "Una fila por celda geográfica, industria y subindustria.",
    },
    "semantic_entities": {
        "description": "Entidades consumibles por modelos de conocimiento.",
        "grain": "Una fila por entidad de comercio, industria, zona o tema.",
    },
    "semantic_relations": {
        "description": "Relaciones tipadas entre las entidades semánticas.",
        "grain": "Una fila por relación semántica.",
    },
}

INDUSTRY_TAXONOMY = {
    "mixto": ("food_service", "mixed_food_service"),
    "cafeteria": ("food_service", "cafe"),
    "cafe": ("food_service", "cafe"),
    "restaurante": ("food_service", "restaurant"),
    "restaurant": ("food_service", "restaurant"),
    "soda": ("food_service", "local_casual_restaurant"),
    "supermarket": ("retail", "supermarket"),
    "supermercado": ("retail", "supermarket"),
    "retail": ("retail", "general_retail"),
    "hardware_store": ("retail", "hardware_store"),
    "ferreteria": ("retail", "hardware_store"),
    "pharmacy": ("health_retail", "pharmacy"),
    "farmacia": ("health_retail", "pharmacy"),
}


def build_synapseflow_tables(config: dict[str, Any], topics_path: Path) -> dict[str, pd.DataFrame]:
    base = Path(config["storage"]["base_path"])
    reviews = pd.read_parquet(base / "curated/reviews.parquet")
    businesses = pd.read_parquet(base / "curated/businesses.parquet")
    review_topics = _read_optional(base / "curated/review_topics.parquet")
    business_topics = _read_optional(base / "curated/business_topic_metrics.parquet")
    places = _provider_places(base)
    settings = config.get("synapseflow", {})
    grid_degrees = float(settings.get("geo_grid_degrees", 0.01))
    min_group_size = int(settings.get("min_group_size", 5))

    dim = _business_dimension(businesses, reviews, places, config, grid_degrees)
    fact = _review_signals(reviews)
    bridge = _review_topic_bridge(review_topics, fact)
    business_knowledge = _business_knowledge(fact, dim, min_group_size)
    business_topic_knowledge = _business_topic_knowledge(
        business_topics, dim, min_group_size)
    geo = _geo_knowledge(fact, dim, min_group_size, include_industry=False)
    geo_industry = _geo_knowledge(fact, dim, min_group_size, include_industry=True)
    entities = _semantic_entities(dim, topics_path)
    relations = _semantic_relations(dim, business_topic_knowledge)

    return {
        "dim_businesses": dim,
        "fact_review_signals": fact,
        "bridge_review_topics": bridge,
        "agg_business_knowledge": business_knowledge,
        "agg_business_topic_knowledge": business_topic_knowledge,
        "agg_geo_sentiment": geo,
        "agg_geo_industry_sentiment": geo_industry,
        "semantic_entities": entities,
        "semantic_relations": relations,
    }


def publish_synapseflow(config: dict[str, Any], topics_path: Path,
                        s3_client=None) -> dict[str, Any]:
    base = Path(config["storage"]["base_path"])
    pipeline_manifest_path = base / "curated/pipeline_manifest.json"
    if not pipeline_manifest_path.exists():
        raise FileNotFoundError("No existe el manifiesto curado para publicar")
    source_manifest = json.loads(pipeline_manifest_path.read_text(encoding="utf-8"))
    run_id = str(source_manifest["run_id"])
    generated_at = datetime.now(timezone.utc)
    tables = build_synapseflow_tables(config, topics_path)
    table_payloads, table_entries = _serialize_tables(tables)

    local_root = base / "synapseflow" / "runs" / run_id
    table_root = local_root / "tables"
    table_root.mkdir(parents=True, exist_ok=True)
    for name, body in table_payloads.items():
        (table_root / f"{name}.parquet").write_bytes(body)

    catalog = _table_catalog(tables)
    manifest = {
        "dataset_name": "synapseflow_review_knowledge",
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "generated_at": generated_at.isoformat(),
        "status": "success",
        "source_pipeline": {
            "name": source_manifest.get("pipeline_name"),
            "version": source_manifest.get("pipeline_version"),
            "run_id": source_manifest.get("run_id"),
            "provider": source_manifest.get("provider"),
            "input_source": source_manifest.get("input_source"),
        },
        "privacy": {
            "classification": "public_business_aggregates_and_anonymized_review_signals",
            "excluded_fields": [
                "author_name", "author_hash", "author_profile", "review_text",
                "review_url", "owner_response_text", "exact_personal_identifiers",
            ],
            "minimum_aggregate_group_size": int(
                config.get("synapseflow", {}).get("min_group_size", 5)),
        },
        "geography": {
            "grid_degrees": float(
                config.get("synapseflow", {}).get("geo_grid_degrees", 0.01)),
            "approximate_grid_km": 1.1,
            "coordinate_system": "WGS84",
        },
        "polarization": {
            "formula": "extreme_rating_pct * (2 * min(low_rating_pct, high_rating_pct))",
            "range": [0.0, 1.0],
            "interpretation": "Alto únicamente cuando coexisten grupos bajos y altos en extremos.",
        },
        "tables": table_entries,
    }
    metadata_root = local_root / "metadata"
    metadata_root.mkdir(parents=True, exist_ok=True)
    (metadata_root / "table_catalog.json").write_text(
        json.dumps(catalog, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    (metadata_root / "dataset_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    bucket = str(config.get("storage", {}).get("s3_bucket") or "").strip()
    prefix = str(config.get("storage", {}).get("s3_prefix") or "").strip("/")
    if not bucket:
        raise ValueError("S3_BUCKET es obligatorio para publicar SynapseFlow")
    if not prefix:
        raise ValueError("S3_PREFIX es obligatorio para evitar publicar en la raíz del bucket")
    if s3_client is None:
        try:
            import boto3
        except ImportError as exc:
            raise RuntimeError("Instale el extra aws: pip install -e '.[aws]'") from exc
        s3_client = boto3.client(
            "s3", region_name=config.get("storage", {}).get("aws_region") or None)

    run_prefix = f"{prefix}/runs/{run_id}"
    latest_prefix = f"{prefix}/latest"
    published: list[dict[str, Any]] = []
    for name, body in table_payloads.items():
        for destination in (run_prefix, latest_prefix):
            key = f"{destination}/tables/{name}.parquet"
            _put(s3_client, bucket, key, body, "application/vnd.apache.parquet",
                 run_id, table_entries_by_name(table_entries)[name]["sha256"])
            published.append(_object_entry(bucket, key, body))

    catalog_body = json.dumps(
        catalog, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    manifest["s3"] = {
        "bucket": bucket,
        "immutable_prefix": f"s3://{bucket}/{run_prefix}",
        "latest_prefix": f"s3://{bucket}/{latest_prefix}",
    }
    manifest_body = json.dumps(
        manifest, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    for destination in (run_prefix, latest_prefix):
        catalog_key = f"{destination}/metadata/table_catalog.json"
        manifest_key = f"{destination}/metadata/dataset_manifest.json"
        _put(s3_client, bucket, catalog_key, catalog_body, "application/json", run_id)
        _put(s3_client, bucket, manifest_key, manifest_body, "application/json", run_id)
        published.extend([
            _object_entry(bucket, catalog_key, catalog_body),
            _object_entry(bucket, manifest_key, manifest_body),
        ])

    success = {
        "dataset_name": manifest["dataset_name"],
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "generated_at": generated_at.isoformat(),
        "manifest_uri": f"s3://{bucket}/{latest_prefix}/metadata/dataset_manifest.json",
    }
    success_body = json.dumps(success, ensure_ascii=False, indent=2).encode("utf-8")
    for destination in (run_prefix, latest_prefix):
        key = f"{destination}/_SUCCESS.json"
        _put(s3_client, bucket, key, success_body, "application/json", run_id)
        published.append(_object_entry(bucket, key, success_body))

    manifest["published_objects"] = published
    (metadata_root / "dataset_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return manifest


def _read_optional(path: Path) -> pd.DataFrame:
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()


def _provider_places(base: Path) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for business_path in sorted(base.glob(
            "raw/provider=outscraper/extraction_date=*/run_id=*/businesses.json")):
        response_path = business_path.with_name("response.json")
        if not response_path.exists():
            continue
        businesses = json.loads(business_path.read_text(encoding="utf-8"))
        response = json.loads(response_path.read_text(encoding="utf-8"))
        results = response.get("data", response) if isinstance(response, dict) else response
        if not isinstance(businesses, list) or not isinstance(results, list):
            continue
        for business, result in zip(businesses, results):
            if not isinstance(business, dict) or not isinstance(result, dict):
                continue
            rows.append({
                "business_id": str(business.get("business_id")),
                "provider_business_name": result.get("name"),
                "source_business_id": result.get("place_id") or result.get("google_id"),
                "provider_category": result.get("type") or result.get("category"),
                "source_locality": result.get("city") or result.get("borough"),
                "provider_region": result.get("state"),
                "provider_country_code": result.get("country_code"),
                "provider_latitude": result.get("latitude"),
                "provider_longitude": result.get("longitude"),
            })
    if not rows:
        return pd.DataFrame(columns=[
            "business_id", "provider_business_name", "source_business_id",
            "provider_category", "source_locality", "provider_region",
            "provider_country_code", "provider_latitude", "provider_longitude"])
    return pd.DataFrame(rows).drop_duplicates("business_id", keep="last")


def _business_dimension(businesses: pd.DataFrame, reviews: pd.DataFrame,
                        places: pd.DataFrame, config: dict[str, Any],
                        grid_degrees: float) -> pd.DataFrame:
    frame = businesses.copy()
    frame["business_id"] = frame["business_id"].astype(str)
    original_coordinates = (
        pd.to_numeric(frame.get("latitude"), errors="coerce").notna()
        & pd.to_numeric(frame.get("longitude"), errors="coerce").notna()
    )
    frame = frame.merge(places, on="business_id", how="left")
    frame["latitude"] = pd.to_numeric(frame.get("latitude"), errors="coerce").combine_first(
        pd.to_numeric(frame.get("provider_latitude"), errors="coerce"))
    frame["longitude"] = pd.to_numeric(frame.get("longitude"), errors="coerce").combine_first(
        pd.to_numeric(frame.get("provider_longitude"), errors="coerce"))
    frame["location_quality"] = "missing"
    frame.loc[frame.latitude.notna() & frame.longitude.notna(),
              "location_quality"] = "provider_coordinates"
    frame.loc[original_coordinates, "location_quality"] = "input_coordinates"

    default_country = config.get("project", {}).get("country", "CR")
    default_province = config.get("project", {}).get("default_province")
    frame["country_code"] = _series(frame, "provider_country_code").fillna(default_country)
    provider_province = _series(frame, "provider_region").map(_clean_province)
    frame["province"] = _series(frame, "province").combine_first(provider_province)
    frame["province"] = frame["province"].fillna(default_province)
    for column in ("canton", "district", "source_locality", "subcategory"):
        frame[column] = _series(frame, column)

    taxonomy = frame["category"].map(_industry)
    frame["industry"] = taxonomy.map(lambda value: value[0])
    frame["subindustry"] = taxonomy.map(lambda value: value[1])
    cells = [
        _geo_cell(latitude, longitude, grid_degrees)
        for latitude, longitude in zip(frame.latitude, frame.longitude)
    ]
    frame["geo_cell_id"] = [cell[0] for cell in cells]
    frame["geo_cell_latitude"] = [cell[1] for cell in cells]
    frame["geo_cell_longitude"] = [cell[2] for cell in cells]
    frame["zone_name"] = frame.apply(_zone_name, axis=1)
    frame["zone_id"] = frame.apply(_zone_id, axis=1)

    review_places = reviews.dropna(subset=["source_business_id"]).drop_duplicates(
        "business_id", keep="last").set_index("business_id")["source_business_id"]
    frame["source_business_id"] = _series(frame, "source_business_id").combine_first(
        frame["business_id"].map(review_places))
    frame["active"] = _series(frame, "active").fillna(True).astype(bool)
    frame["schema_version"] = SCHEMA_VERSION
    columns = [
        "business_id", "business_name", "source_business_id",
        "provider_business_name", "industry", "subindustry", "category",
        "subcategory", "provider_category", "country_code", "province", "canton",
        "district", "source_locality", "zone_id", "zone_name", "geo_cell_id",
        "latitude", "longitude", "geo_cell_latitude", "geo_cell_longitude",
        "location_quality", "active", "schema_version",
    ]
    return frame.reindex(columns=columns).sort_values("business_id").reset_index(drop=True)


def _review_signals(reviews: pd.DataFrame) -> pd.DataFrame:
    valid = reviews[(~reviews["is_duplicate"]) & reviews["is_valid"]].copy()
    text = _series(valid, "review_text_normalized").fillna("").astype(str)
    dates = pd.to_datetime(_series(valid, "review_date"), utc=True, errors="coerce")
    frame = pd.DataFrame({
        "review_id": valid["review_id"].astype(str),
        "business_id": valid["business_id"].astype(str),
        "source": _series(valid, "source"),
        "rating": pd.to_numeric(_series(valid, "rating"), errors="coerce"),
        "review_date": dates.dt.date,
        "review_year": dates.dt.year.astype("Int64"),
        "review_month": dates.dt.month.astype("Int64"),
        "review_language": _series(valid, "review_language"),
        "has_review_text": text.ne(""),
        "review_text_length": text.str.len(),
        "sentiment_label": _series(valid, "sentiment_label"),
        "sentiment_score": pd.to_numeric(_series(valid, "sentiment_score"), errors="coerce"),
        "sentiment_confidence": pd.to_numeric(
            _series(valid, "sentiment_confidence"), errors="coerce"),
        "sentiment_model": _series(valid, "sentiment_model"),
        "has_owner_response": _series(valid, "has_owner_response").fillna(False).astype(bool),
        "extraction_run_id": _series(valid, "extraction_run_id"),
        "schema_version": SCHEMA_VERSION,
    })
    return frame.sort_values(["business_id", "review_date", "review_id"]).reset_index(drop=True)


def _review_topic_bridge(review_topics: pd.DataFrame,
                         fact: pd.DataFrame) -> pd.DataFrame:
    columns = [
        "review_id", "business_id", "topic_id", "topic_match_method",
        "topic_score", "topic_sentiment_label", "topic_sentiment_score",
        "model_version",
    ]
    if review_topics.empty:
        return pd.DataFrame(columns=[*columns, "schema_version"])
    frame = review_topics[
        review_topics["review_id"].astype(str).isin(set(fact["review_id"]))
    ].copy()
    frame["review_id"] = frame["review_id"].astype(str)
    frame["business_id"] = frame["business_id"].astype(str)
    frame["schema_version"] = SCHEMA_VERSION
    return frame.reindex(columns=[*columns, "schema_version"]).reset_index(drop=True)


def _business_knowledge(fact: pd.DataFrame, dim: pd.DataFrame,
                        min_group_size: int) -> pd.DataFrame:
    rows = []
    for business_id, group in fact.groupby("business_id"):
        metrics = _signal_metrics(group, min_group_size)
        metrics["business_id"] = business_id
        rows.append(metrics)
    metrics = pd.DataFrame(rows)
    if metrics.empty:
        return metrics
    dimensions = dim[[
        "business_id", "business_name", "industry", "subindustry", "country_code",
        "province", "canton", "district", "source_locality", "zone_id", "zone_name",
        "geo_cell_id", "latitude", "longitude",
    ]]
    result = dimensions.merge(metrics, on="business_id", how="inner")
    result["schema_version"] = SCHEMA_VERSION
    return result.sort_values("business_id").reset_index(drop=True)


def _business_topic_knowledge(business_topics: pd.DataFrame, dim: pd.DataFrame,
                              min_group_size: int) -> pd.DataFrame:
    if business_topics.empty:
        return pd.DataFrame()
    frame = business_topics[
        pd.to_numeric(business_topics["mention_count"], errors="coerce") >= min_group_size
    ].copy()
    dimensions = dim[[
        "business_id", "business_name", "industry", "subindustry",
        "zone_id", "zone_name", "geo_cell_id", "latitude", "longitude",
    ]]
    frame["business_id"] = frame["business_id"].astype(str)
    result = dimensions.merge(frame, on="business_id", how="inner")
    result["schema_version"] = SCHEMA_VERSION
    return result.sort_values(["business_id", "topic_id"]).reset_index(drop=True)


def _geo_knowledge(fact: pd.DataFrame, dim: pd.DataFrame, min_group_size: int,
                   include_industry: bool) -> pd.DataFrame:
    dimensions = dim[[
        "business_id", "geo_cell_id", "geo_cell_latitude", "geo_cell_longitude",
        "country_code", "province", "zone_name", "industry", "subindustry",
    ]]
    joined = fact.merge(dimensions, on="business_id", how="left")
    joined = joined[joined["geo_cell_id"].notna()]
    group_columns = ["geo_cell_id"]
    if include_industry:
        group_columns.extend(["industry", "subindustry"])
    rows = []
    for keys, group in joined.groupby(group_columns, dropna=False):
        if len(group) < min_group_size:
            continue
        key_values = keys if isinstance(keys, tuple) else (keys,)
        row = dict(zip(group_columns, key_values))
        row.update(_signal_metrics(group, min_group_size))
        row.update({
            "geo_cell_latitude": group["geo_cell_latitude"].iloc[0],
            "geo_cell_longitude": group["geo_cell_longitude"].iloc[0],
            "country_code": _joined_unique(group["country_code"]),
            "province": _joined_unique(group["province"]),
            "zone_names": _joined_unique(group["zone_name"]),
            "business_count": int(group["business_id"].nunique()),
            "schema_version": SCHEMA_VERSION,
        })
        rows.append(row)
    return pd.DataFrame(rows).sort_values(group_columns).reset_index(drop=True) \
        if rows else pd.DataFrame()


def _signal_metrics(group: pd.DataFrame, min_group_size: int) -> dict[str, Any]:
    rating = pd.to_numeric(group["rating"], errors="coerce").dropna()
    count = len(group)
    low = float(rating.between(1, 2).mean()) if len(rating) else 0.0
    neutral_rating = float(rating.eq(3).mean()) if len(rating) else 0.0
    high = float(rating.between(4, 5).mean()) if len(rating) else 0.0
    extreme = float(rating.isin([1, 5]).mean()) if len(rating) else 0.0
    balance = 2 * min(low, high)
    polarization = round(extreme * balance, 6)
    sentiment = group["sentiment_label"].value_counts()
    return {
        "review_count": count,
        "text_review_count": int(group["has_review_text"].sum()),
        "average_rating": float(rating.mean()) if len(rating) else None,
        "rating_stddev": float(rating.std(ddof=0)) if len(rating) else None,
        "low_rating_pct": low,
        "neutral_rating_pct": neutral_rating,
        "high_rating_pct": high,
        "extreme_rating_pct": extreme,
        "positive_sentiment_pct": float(sentiment.get("positive", 0) / count),
        "neutral_sentiment_pct": float(sentiment.get("neutral", 0) / count),
        "negative_sentiment_pct": float(sentiment.get("negative", 0) / count),
        "average_sentiment_score": float(group["sentiment_score"].mean()),
        "average_sentiment_confidence": float(group["sentiment_confidence"].mean()),
        "owner_response_rate": float(group["has_owner_response"].mean()),
        "earliest_review_date": group["review_date"].min(),
        "latest_review_date": group["review_date"].max(),
        "polarization_score": polarization,
        "polarization_label": _polarization_label(polarization, count, min_group_size),
        "minimum_group_size_met": count >= min_group_size,
    }


def _polarization_label(score: float, count: int, minimum: int) -> str:
    if count < minimum:
        return "insufficient_data"
    if score >= 0.5:
        return "high"
    if score >= 0.25:
        return "medium"
    return "low"


def _semantic_entities(dim: pd.DataFrame, topics_path: Path) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for item in dim.itertuples():
        rows.append({
            "entity_id": f"business:{item.business_id}", "entity_type": "business",
            "entity_name": item.business_name, "entity_name_en": None,
            "business_id": item.business_id, "industry": item.industry,
            "subindustry": item.subindustry, "geo_cell_id": item.geo_cell_id,
            "latitude": item.latitude, "longitude": item.longitude,
            "topic_id": None, "schema_version": SCHEMA_VERSION,
        })
    for industry in sorted(dim["industry"].dropna().unique()):
        rows.append({
            "entity_id": f"industry:{industry}", "entity_type": "industry",
            "entity_name": industry, "entity_name_en": industry,
            "business_id": None, "industry": industry, "subindustry": None,
            "geo_cell_id": None, "latitude": None, "longitude": None,
            "topic_id": None, "schema_version": SCHEMA_VERSION,
        })
    zones = dim.dropna(subset=["geo_cell_id"]).drop_duplicates("geo_cell_id")
    for item in zones.itertuples():
        rows.append({
            "entity_id": f"geo_zone:{item.geo_cell_id}", "entity_type": "geo_zone",
            "entity_name": item.zone_name, "entity_name_en": item.zone_name,
            "business_id": None, "industry": None, "subindustry": None,
            "geo_cell_id": item.geo_cell_id, "latitude": item.geo_cell_latitude,
            "longitude": item.geo_cell_longitude, "topic_id": None,
            "schema_version": SCHEMA_VERSION,
        })
    topic_config = yaml.safe_load(topics_path.read_text(encoding="utf-8"))["topics"]
    for topic_id, topic in topic_config.items():
        rows.append({
            "entity_id": f"topic:{topic_id}", "entity_type": "topic",
            "entity_name": topic.get("name_es", topic_id),
            "entity_name_en": topic.get("name_en", topic_id),
            "business_id": None, "industry": None, "subindustry": None,
            "geo_cell_id": None, "latitude": None, "longitude": None,
            "topic_id": topic_id, "schema_version": SCHEMA_VERSION,
        })
    return pd.DataFrame(rows).drop_duplicates("entity_id").reset_index(drop=True)


def _semantic_relations(dim: pd.DataFrame,
                        business_topics: pd.DataFrame) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for item in dim.itertuples():
        rows.append(_relation(
            f"business:{item.business_id}", "BELONGS_TO",
            f"industry:{item.industry}", item.business_id))
        if item.geo_cell_id:
            rows.append(_relation(
                f"business:{item.business_id}", "LOCATED_IN",
                f"geo_zone:{item.geo_cell_id}", item.business_id))
    if not business_topics.empty:
        for item in business_topics.itertuples():
            rows.append(_relation(
                f"business:{item.business_id}", "HAS_TOPIC",
                f"topic:{item.topic_id}", item.business_id,
                strength=float(item.mention_rate),
                sentiment_score=float(item.average_topic_sentiment),
                positive_rate=float(item.positive_rate),
                negative_rate=float(item.negative_rate),
                observation_count=int(item.mention_count),
            ))
    return pd.DataFrame(rows).reset_index(drop=True)


def _relation(source: str, relation_type: str, target: str, business_id: str,
              strength: float | None = None, sentiment_score: float | None = None,
              positive_rate: float | None = None, negative_rate: float | None = None,
              observation_count: int | None = None) -> dict[str, Any]:
    return {
        "source_entity_id": source, "relation_type": relation_type,
        "target_entity_id": target, "business_id": business_id,
        "relation_strength": strength, "sentiment_score": sentiment_score,
        "positive_rate": positive_rate, "negative_rate": negative_rate,
        "observation_count": observation_count, "schema_version": SCHEMA_VERSION,
    }


def _serialize_tables(tables: dict[str, pd.DataFrame]) -> tuple[dict[str, bytes], list[dict]]:
    payloads: dict[str, bytes] = {}
    entries = []
    for name, frame in tables.items():
        stream = io.BytesIO()
        frame.to_parquet(stream, index=False)
        body = stream.getvalue()
        digest = hashlib.sha256(body).hexdigest()
        payloads[name] = body
        entries.append({
            "name": name,
            "relative_path": f"tables/{name}.parquet",
            "rows": len(frame),
            "columns": len(frame.columns),
            "sha256": digest,
            **TABLE_DEFINITIONS[name],
        })
    return payloads, entries


def _table_catalog(tables: dict[str, pd.DataFrame]) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "tables": [{
            "name": name,
            **TABLE_DEFINITIONS[name],
            "pii_status": "safe_derivative_no_direct_personal_identifiers",
            "columns": [
                {"name": column, "dtype": str(dtype)}
                for column, dtype in frame.dtypes.items()
            ],
        } for name, frame in tables.items()],
    }


def table_entries_by_name(entries: list[dict]) -> dict[str, dict]:
    return {entry["name"]: entry for entry in entries}


def _put(client, bucket: str, key: str, body: bytes, content_type: str,
         run_id: str, sha256: str | None = None) -> None:
    metadata = {"schema-version": SCHEMA_VERSION, "run-id": run_id}
    if sha256:
        metadata["sha256"] = sha256
    client.put_object(
        Bucket=bucket, Key=key, Body=body, ContentType=content_type,
        Metadata=metadata)


def _object_entry(bucket: str, key: str, body: bytes) -> dict[str, Any]:
    return {
        "uri": f"s3://{bucket}/{key}",
        "size_bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
    }


def _industry(value: Any) -> tuple[str, str]:
    normalized = _normalize(value)
    return INDUSTRY_TAXONOMY.get(normalized, ("other", normalized or "unknown"))


def _normalize(value: Any) -> str:
    decomposed = unicodedata.normalize("NFKD", str(value or "").strip().casefold())
    ascii_value = "".join(
        character for character in decomposed
        if not unicodedata.combining(character))
    return re.sub(r"_+", "_", re.sub(r"[^a-z0-9]+", "_", ascii_value)).strip("_")


def _clean_province(value: Any) -> Any:
    if pd.isna(value) or value in (None, ""):
        return None
    return re.sub(r"(?i)^provincia de\s+", "", str(value)).strip()


def _geo_cell(latitude: Any, longitude: Any,
              resolution: float) -> tuple[str | None, float | None, float | None]:
    if pd.isna(latitude) or pd.isna(longitude):
        return None, None, None
    lat_index = math.floor(float(latitude) / resolution)
    lon_index = math.floor(float(longitude) / resolution)
    resolution_code = str(resolution).replace(".", "")
    return (
        f"grid_{resolution_code}_{lat_index}_{lon_index}",
        round((lat_index + 0.5) * resolution, 6),
        round((lon_index + 0.5) * resolution, 6),
    )


def _zone_name(row: pd.Series) -> str:
    for field in ("district", "canton", "source_locality", "province", "geo_cell_id"):
        value = row.get(field)
        if pd.notna(value) and value not in (None, ""):
            return str(value)
    return "unknown"


def _zone_id(row: pd.Series) -> str:
    if pd.notna(row.get("geo_cell_id")):
        return f"geo:{row['geo_cell_id']}"
    parts = [
        _normalize(row.get(field))
        for field in ("country_code", "province", "canton", "district")
        if pd.notna(row.get(field)) and row.get(field) not in (None, "")
    ]
    return "admin:" + ":".join(parts) if parts else "admin:unknown"


def _joined_unique(series: pd.Series) -> str | None:
    values = sorted({str(value) for value in series.dropna() if str(value)})
    return "|".join(values) if values else None


def _series(frame: pd.DataFrame, column: str) -> pd.Series:
    return frame[column] if column in frame else pd.Series(
        [None] * len(frame), index=frame.index, dtype="object")
