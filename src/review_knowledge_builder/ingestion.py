from __future__ import annotations

from pathlib import Path
from typing import Any
import json
import re
import unicodedata
import pandas as pd
from review_knowledge_builder.models import BusinessInput, ProviderResult

REQUIRED = {"business_id", "business_name", "category"}
HEADER_ALIASES = {
    "id": "business_id",
    "id_comercio": "business_id",
    "identificador_comercio": "business_id",
    "nombre_comercio": "business_name",
    "nombre_negocio": "business_name",
    "categoria": "category",
    "subcategoria": "subcategory",
    "provincia": "province",
    "canton": "canton",
    "distrito": "district",
    "direccion": "address",
    "direccion_maps": "address",
    "latitud": "latitude",
    "longitud": "longitude",
    "url_google_maps": "google_maps_url",
    "google_maps": "google_maps_url",
    "id_google_place": "google_place_id",
    "consulta_busqueda": "source_query",
    "consulta_fuente": "source_query",
    "activo": "active",
}


def load_businesses(path: Path, max_rows: int = 10_000) -> list[BusinessInput]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        frame = pd.read_csv(path)
    elif suffix == ".tsv":
        frame = pd.read_csv(path, sep="\t")
    elif suffix == ".xlsx":
        frame = pd.read_excel(path)
    elif suffix == ".parquet":
        frame = pd.read_parquet(path)
    elif suffix == ".json":
        try:
            frame = pd.read_json(path)
        except ValueError:
            frame = pd.read_json(path, lines=True)
    else:
        raise ValueError(f"Formato no soportado: {suffix}")
    frame.columns = _normalize_headers(frame.columns)
    missing = REQUIRED - set(frame.columns)
    if missing:
        raise ValueError(f"Faltan columnas obligatorias: {sorted(missing)}")
    if frame.empty:
        raise ValueError("El archivo de comercios está vacío")
    if len(frame) > max_rows:
        raise ValueError(f"El archivo supera el límite de {max_rows:,} filas")
    if frame["business_id"].isna().any():
        raise ValueError("business_id no puede contener valores vacíos")
    frame["business_id"] = frame["business_id"].map(_normalize_business_id)
    duplicate_ids = frame.loc[frame["business_id"].duplicated(), "business_id"].astype(str).unique()
    if len(duplicate_ids):
        raise ValueError(f"business_id duplicados: {sorted(duplicate_ids.tolist())}")
    if "active" in frame:
        frame["active"] = frame["active"].map(_normalize_active)
    records = [
        {
            key: None if pd.isna(value) else value.strip() if isinstance(value, str) else value
            for key, value in row.items()
        }
        for row in frame.to_dict("records")
    ]
    return [BusinessInput.model_validate(row) for row in records]


def _normalize_headers(columns) -> list[str]:
    normalized = [HEADER_ALIASES.get(_normalize_header(column), _normalize_header(column))
                  for column in columns]
    if len(normalized) != len(set(normalized)):
        raise ValueError("Hay columnas duplicadas después de normalizar encabezados")
    return normalized


def _normalize_header(value: Any) -> str:
    decomposed = unicodedata.normalize("NFKD", str(value).strip().casefold())
    ascii_value = "".join(character for character in decomposed
                          if not unicodedata.combining(character))
    return re.sub(r"_+", "_", re.sub(r"[^a-z0-9]+", "_", ascii_value)).strip("_")


def _normalize_active(value: Any) -> Any:
    if pd.isna(value) or isinstance(value, bool):
        return value
    normalized = _normalize_header(value)
    if normalized in {"si", "yes", "true", "1", "activo"}:
        return True
    if normalized in {"no", "false", "0", "inactivo"}:
        return False
    return value


def _normalize_business_id(value: Any) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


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
