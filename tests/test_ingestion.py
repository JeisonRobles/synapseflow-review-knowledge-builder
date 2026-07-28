from pathlib import Path

import pandas as pd
import pytest

from review_knowledge_builder.ingestion import load_businesses


def test_spanish_headers_and_active_values_are_normalized(tmp_path: Path):
    path = tmp_path / "comercios.csv"
    pd.DataFrame([{
        "ID Comercio": "b1",
        "Nombre Comercio": "Comercio Oficial",
        "Categoría": "pharmacy",
        "Consulta Búsqueda": "Comercio Oficial, Cartago, Costa Rica",
        "Activo": "sí",
    }]).to_csv(path, index=False)

    businesses = load_businesses(path)

    assert len(businesses) == 1
    assert businesses[0].business_id == "b1"
    assert businesses[0].business_name == "Comercio Oficial"
    assert businesses[0].source_query == "Comercio Oficial, Cartago, Costa Rica"
    assert businesses[0].active is True


def test_official_s3_schema_aliases_are_normalized(tmp_path: Path):
    path = tmp_path / "Comercios.xlsx"
    pd.DataFrame([{
        "id": 1,
        "nombre_comercio": "Café Oficial",
        "categoria": "CAFETERIA",
        "direccion_maps": "Cartago, Costa Rica",
        "url_google_maps": "https://maps.google.com/example",
    }]).to_excel(path, index=False)

    business = load_businesses(path)[0]

    assert business.business_id == "1"
    assert business.business_name == "Café Oficial"
    assert business.address == "Cartago, Costa Rica"
    assert business.google_maps_url == "https://maps.google.com/example"


def test_row_limit_and_duplicate_ids_are_enforced(tmp_path: Path):
    path = tmp_path / "businesses.csv"
    pd.DataFrame([
        {"business_id": "b1", "business_name": "Uno", "category": "retail"},
        {"business_id": "b1", "business_name": "Dos", "category": "retail"},
    ]).to_csv(path, index=False)

    with pytest.raises(ValueError, match="límite"):
        load_businesses(path, max_rows=1)
    with pytest.raises(ValueError, match="duplicados"):
        load_businesses(path, max_rows=10)
