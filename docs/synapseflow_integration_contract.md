# Contrato de integración con SynapseFlow

Versión de esquema: `1.0.0`. Los artefactos contractuales están en `data/curated/`,
usan Parquet y deben consumirse únicamente cuando `pipeline_manifest.json.status`
sea `success`. `review_id`, `business_id` y `topic_id` son claves de relación.

## Artefactos

| Archivo | Grano | Clave |
|---|---|---|
| `reviews.parquet` | una reseña deduplicada | `review_id` |
| `review_topics.parquet` | una relación reseña-tema | `review_id, topic_id` |
| `businesses.parquet` | un comercio del lote | `business_id` |
| `business_metrics.parquet` | métricas de comercio | `business_id` |
| `business_topic_metrics.parquet` | comercio y tema | `business_id, topic_id` |
| `category_topic_metrics.parquet` | categoría, cantón y tema | `category, canton, topic_id` |
| `business_benchmarks.parquet` | comercio y métrica | `business_id, metric_name` |
| `market_insights.parquet` | hallazgo determinístico | `insight_id` |

Los campos clave, métricas y trazabilidad son obligatorios. Geografía detallada,
respuesta del propietario y metadatos de autor son opcionales. Los consumidores
deben tolerar columnas nuevas en versiones menores; cambios incompatibles elevan
la versión mayor.

## Consultas

```python
import pandas as pd

topics = pd.read_parquet("data/curated/business_topic_metrics.parquet")
top_reasons = topics.sort_values("mention_count", ascending=False).groupby("business_id").head(3)

reviews = pd.read_parquet("data/curated/reviews.parquet")
assert reviews["review_fingerprint"].is_unique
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

