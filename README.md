# SynapseFlow Review Knowledge Builder

Pipeline batch independiente que convierte reseñas públicas en activos de datos
trazables para análisis de mercado. No es parte del backend ni una interfaz del
SaaS: SynapseFlow consumirá sus Parquet publicados.

## Arquitectura

`providers` aísla Mock/Outscraper; `ingestion` conserva respuestas raw inmutables;
`processing` normaliza, protege autores y deduplica; `nlp` detecta idioma,
sentimiento y temas configurables; `aggregation` crea métricas, benchmarks e
insights; `storage` publica localmente y deja disponible un backend S3 opcional;
`synapseflow` genera un contrato seguro de conocimiento y lo publica en S3;
`pipeline` coordina esas capas. El manifiesto enlaza entrada, raw y salidas.

## Preparación

Requiere Python 3.11+.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env
```

El archivo de entrada puede ser CSV, TSV, XLSX, Parquet o JSON tabular. Requiere
`business_id`, `business_name` y `category`; el resto de campos del ejemplo
`data/input/businesses.csv` es opcional.

## Base oficial desde Amazon S3

Instale el soporte opcional de AWS:

```bash
python -m pip install -e ".[dev,aws]"
```

Configure la URI oficial y la autenticación en `.env`. No guarde access keys en
el repositorio; Boto3 utiliza la cadena estándar de credenciales de AWS:

```dotenv
BUSINESSES_S3_URI=s3://mi-bucket/ruta/comercios.csv
AWS_PROFILE=mi-perfil
AWS_REGION=us-east-1
```

El rol o usuario necesita como mínimo `s3:GetObject` sobre el objeto:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": "s3:GetObject",
    "Resource": "arn:aws:s3:::mi-bucket/ruta/comercios.csv"
  }]
}
```

Si el objeto usa una llave KMS administrada por el cliente, el rol también
necesita `kms:Decrypt` para esa llave.

Validar la base oficial sin consultar Outscraper:

```bash
python -m review_knowledge_builder.cli validate-input \
  --config config/cartago_pilot.yaml
```

Hacer el cálculo y luego la carga usando la misma fuente configurada:

```bash
python -m review_knowledge_builder.cli build \
  --provider outscraper \
  --config config/cartago_pilot.yaml \
  --dry-run

python -m review_knowledge_builder.cli build \
  --provider outscraper \
  --config config/cartago_pilot.yaml
```

También puede pasar la URI explícitamente con
`--input s3://mi-bucket/ruta/comercios.csv`. Se aceptan CSV, TSV, XLSX,
Parquet y JSON tabular. La configuración aplica un máximo predeterminado de
10 MB y 10.000 filas, exige `business_id` único y reconoce encabezados comunes
en español, como `ID Comercio`, `Nombre Comercio`, `Categoría` y
`Consulta Búsqueda`.

Antes de descargar, el pipeline consulta el tamaño con `head_object`. El archivo
se procesa en un directorio temporal que se elimina al finalizar; el manifiesto
conserva la URI, ETag, VersionId, tamaño y fecha de modificación para
trazabilidad.

## Uso

Validar y ejecutar sin créditos externos:

```bash
review-knowledge-builder validate-input --input data/input/businesses.csv
review-knowledge-builder build --input data/input/businesses.csv --provider mock --reviews-per-business 5
review-knowledge-builder inspect --dataset data/curated/business_topic_metrics.parquet
```

Previsualizar volumen/costo sin extraer:

```bash
review-knowledge-builder build --input data/input/businesses.csv --provider outscraper --dry-run
```

Para Outscraper, defina `OUTSCRAPER_API_KEY` en `.env` y ejecute:

```bash
review-knowledge-builder build --input data/input/businesses.csv \
  --provider outscraper --limit-businesses 20 --reviews-per-business 250
```

Piloto conservador de Cartago (12 comercios, máximo teórico de 360 reseñas):

```bash
python3 -m review_knowledge_builder.cli validate-input \
  --input data/input/cartago_pilot_businesses.csv \
  --config config/cartago_pilot.yaml

python3 -m review_knowledge_builder.cli build \
  --input data/input/cartago_pilot_businesses.csv \
  --provider outscraper \
  --config config/cartago_pilot.yaml \
  --dry-run

python3 -m review_knowledge_builder.cli build \
  --input data/input/cartago_pilot_businesses.csv \
  --provider outscraper \
  --config config/cartago_pilot.yaml
```

Reconstruir los artefactos curados de una extracción raw sin volver a consumir
el proveedor:

```bash
python3 -m review_knowledge_builder.cli rebuild-from-raw \
  --raw data/raw/provider=outscraper/extraction_date=AAAA-MM-DD/run_id=RUN_ID \
  --config config/cartago_pilot.yaml
```

Reconstruir los curados usando únicamente los comercios activos del archivo de
entrada, sin llamar de nuevo al proveedor:

```bash
python3 -m review_knowledge_builder.cli rebuild-curated \
  --input data/input/cartago_pilot_businesses.csv \
  --provider outscraper \
  --config config/cartago_pilot.yaml
```

La franquicia gratuita configurada representa el máximo publicado por Outscraper,
no el saldo real de la cuenta. Revise el panel antes de ejecutar: cualquier uso
previo durante el ciclo reduce las reseñas gratuitas disponibles.

La tarifa no se inventa: configure
`cost_estimation.estimated_price_per_1000_reviews` en `config/default.yaml` para
obtener un monto; sin ella solo se presenta el volumen máximo.

## Resultados

El contrato consta de `reviews`, `review_topics`, `businesses`,
`business_metrics`, `business_topic_metrics`, `category_topic_metrics`,
`business_benchmarks` y `market_insights`, todos bajo `data/curated/*.parquet`,
más `pipeline_manifest.json`. Raw queda particionado por proveedor, fecha y
`run_id`. Consulte [el contrato](docs/synapseflow_integration_contract.md).

## Alimentador de SynapseFlow

Configure un prefijo exclusivo de salida:

```dotenv
S3_BUCKET=synapseflowcostarica
S3_PREFIX=synapseflow/review-knowledge-builder/v1
```

Después de construir los curados, publique el paquete seguro:

```bash
python -m review_knowledge_builder.cli publish-synapseflow \
  --config config/cartago_pilot.yaml
```

La publicación crea una copia inmutable y un puntero lógico al último paquete:

```text
s3://<bucket>/<prefix>/runs/<run_id>/
s3://<bucket>/<prefix>/latest/
```

SynapseFlow debe comprobar `latest/_SUCCESS.json` y después leer
`latest/metadata/dataset_manifest.json`. El paquete contiene dimensión de
comercios, señales anonimizadas de reseñas, conocimiento agregado por comercio y
tema, agregados geográficos para heatmaps, y entidades/relaciones semánticas.
La salida S3 no incluye texto de reseña, autor, hash de autor, URL de reseña ni
respuesta textual del propietario.

Permiso mínimo de publicación para el prefijo:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListSynapseFlowOutput",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::synapseflowcostarica",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "synapseflow/review-knowledge-builder/v1",
            "synapseflow/review-knowledge-builder/v1/*"
          ]
        }
      }
    },
    {
      "Sid": "ReadWriteSynapseFlowOutput",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": "arn:aws:s3:::synapseflowcostarica/synapseflow/review-knowledge-builder/v1/*"
    }
  ]
}
```

## Privacidad, trazabilidad e idempotencia

El nombre del autor no llega al dataset analítico; se convierte en SHA-256
estable con salt en la capa curada local. La capa local conserva el texto para
procesamiento reproducible, pero la publicación de consumo SynapseFlow lo excluye
junto con cualquier identificador de autor. Cada reseña tiene fingerprint, fuente,
run de extracción y fechas de observación. Ejecuciones repetidas actualizan la
observación sin duplicar el registro analítico. No se registran API keys.

## Pruebas

```bash
pytest
python scripts/validate_outputs.py
```

## Límites del MVP

El sentimiento es un clasificador local, transparente y liviano basado en léxico
más estrellas; no sustituye un modelo contextual validado. La taxonomía usa reglas,
sin embeddings por defecto. El adaptador Outscraper tolera payloads comunes, pero
debe validarse con una respuesta real antes de producción. S3 es opcional y no se
requiere para el demo. No hay frontend, tiempo real, LLM por reseña ni scraper propio.

Próximos pasos: validar el payload y costos de Outscraper, crear un corpus etiquetado
de evaluación español/inglés, añadir pruebas contractuales del proveedor y activar
particionado S3 cuando el piloto de Cartago sea estable.
