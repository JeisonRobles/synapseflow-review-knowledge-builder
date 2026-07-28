# Contrato de integración con SynapseFlow

Versión de esquema: `1.0.0`. Los artefactos de consumo usan Parquet y se publican
en:

```text
s3://<bucket>/<prefix>/runs/<run_id>/
s3://<bucket>/<prefix>/latest/
```

El consumidor debe comprobar primero `_SUCCESS.json` y luego usar
`metadata/dataset_manifest.json` como catálogo y linaje. `review_id`,
`business_id`, `topic_id`, `entity_id` y `geo_cell_id` son claves de relación.

## Artefactos

| Archivo | Grano | Clave |
|---|---|---|
| `dim_businesses.parquet` | un comercio | `business_id` |
| `fact_review_signals.parquet` | una reseña anonimizada | `review_id` |
| `bridge_review_topics.parquet` | una relación reseña-tema | `review_id, topic_id` |
| `agg_business_knowledge.parquet` | métricas de comercio | `business_id` |
| `agg_business_topic_knowledge.parquet` | comercio y tema | `business_id, topic_id` |
| `agg_geo_sentiment.parquet` | celda geográfica | `geo_cell_id` |
| `agg_geo_industry_sentiment.parquet` | celda, industria y subindustria | `geo_cell_id, industry, subindustry` |
| `semantic_entities.parquet` | entidad de conocimiento | `entity_id` |
| `semantic_relations.parquet` | relación semántica tipada | `source_entity_id, relation_type, target_entity_id` |

`dim_businesses` contiene industria, subindustria, zona, latitud, longitud y una
celda estable de aproximadamente 1.1 km. Las tablas geográficas permiten construir
heatmaps sin exponer personas.

`fact_review_signals` excluye texto, autor, hash de autor, perfiles, URL y respuesta
textual del propietario. Conserva únicamente rating, fecha generalizada al día,
idioma, indicadores, sentimiento y trazabilidad de ejecución.

La polarización usa:

```text
extreme_rating_pct * (2 * min(low_rating_pct, high_rating_pct))
```

El resultado está entre 0 y 1 y solo aumenta cuando coexisten suficientes ratings
bajos y altos. Los agregados con menos de cinco observaciones se excluyen o se
marcan como insuficientes.

Los consumidores deben tolerar columnas nuevas en versiones menores; cambios
incompatibles elevan la versión mayor.

## Consultas

```python
import pandas as pd

prefix = "s3://bucket/prefix/latest/tables"
heatmap = pd.read_parquet(f"{prefix}/agg_geo_sentiment.parquet")
knowledge = pd.read_parquet(f"{prefix}/agg_business_knowledge.parquet")
relations = pd.read_parquet(f"{prefix}/semantic_relations.parquet")

assert knowledge["business_id"].is_unique
assert heatmap["review_count"].ge(5).all()
```

Ejemplo de respuesta derivada para una API futura:

```json
{
  "business_id": "cartago-super-001",
  "strengths": [{"topic_id": "cleanliness", "positive_rate": 0.82}],
  "weaknesses": [{"topic_id": "waiting_time", "negative_rate": 0.64}],
  "benchmark": {"metric": "average_rating", "percentile": 0.75}
}
```
