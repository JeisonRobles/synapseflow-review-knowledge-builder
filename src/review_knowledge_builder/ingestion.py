from __future__ import annotations

from pathlib import Path
from typing import Any
import json
import pandas as pd
from review_knowledge_builder.models import BusinessInput, ProviderResult

REQUIRED = {"business_id", "business_name", "category"}


def load_businesses(path: Path) -> list[BusinessInput]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        frame = pd.read_csv(path)
    elif suffix in {".xlsx", ".xls"}:
        frame = pd.read_excel(path)
    elif suffix == ".parquet":
        frame = pd.read_parquet(path)
    else:
        raise ValueError(f"Formato no soportado: {suffix}")
    missing = REQUIRED - set(frame.columns)
    if missing:
        raise ValueError(f"Faltan columnas obligatorias: {sorted(missing)}")
    if frame.empty:
        raise ValueError("El archivo de comercios está vacío")
    records = [
        {key: None if pd.isna(value) else value for key, value in row.items()}
        for row in frame.to_dict("records")
    ]
    return [BusinessInput.model_validate(row) for row in records]


def write_raw(result: ProviderResult, businesses: list[BusinessInput], base: Path,
              provider: str, run_id: str, metadata: dict[str, Any]) -> Path:
    target = base / "raw" / f"provider={provider}" / f"extraction_date={metadata['date']}" / f"run_id={run_id}"
    if target.exists():
        raise FileExistsError(f"La ejecución raw ya existe y es inmutable: {target}")
    target.mkdir(parents=True)
    (target / "response.json").write_text(json.dumps(result.raw_payload, ensure_ascii=False,
                                                      indent=2, default=str), encoding="utf-8")
    (target / "businesses.json").write_text(json.dumps([b.model_dump(mode="json") for b in businesses],
                                                        ensure_ascii=False, indent=2), encoding="utf-8")
    audit = {**metadata, "request_id": result.request_id, "provider": provider,
             "review_count": len(result.reviews), "errors": result.errors,
             "estimated_cost": result.estimated_cost}
    (target / "extraction.json").write_text(json.dumps(audit, ensure_ascii=False,
                                                       indent=2, default=str), encoding="utf-8")
    (target / "reviews.jsonl").write_text("\n".join(
        json.dumps(review.model_dump(mode="json"), ensure_ascii=False)
        for review in result.reviews), encoding="utf-8")
    return target


def read_raw_reviews(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in (path / "reviews.jsonl").read_text(encoding="utf-8").splitlines() if line]


def read_raw_businesses(path: Path) -> list[BusinessInput]:
    payload = json.loads((path / "businesses.json").read_text(encoding="utf-8"))
    if not isinstance(payload, list) or not payload:
        raise ValueError(f"El raw no contiene comercios válidos: {path}")
    return [BusinessInput.model_validate(item) for item in payload]


def read_raw_metadata(path: Path) -> dict[str, Any]:
    payload = json.loads((path / "extraction.json").read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Los metadatos raw son inválidos: {path}")
    return payload
