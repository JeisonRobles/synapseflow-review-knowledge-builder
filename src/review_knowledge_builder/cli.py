from __future__ import annotations

from pathlib import Path
from typing import Optional
import json
import pandas as pd
import typer
from review_knowledge_builder.config import load_config
from review_knowledge_builder.logging_config import configure_logging
from review_knowledge_builder.pipeline import PipelineRunner
from review_knowledge_builder.synapseflow import publish_synapseflow

app = typer.Typer(help="Construye conocimiento de mercado desde reseñas públicas.", no_args_is_help=True)


def _runner(config: Path, log_level: str) -> PipelineRunner:
    configure_logging(log_level)
    return PipelineRunner(load_config(config), config.parent)


@app.command("validate-input")
def validate_input(input: Optional[str] = typer.Option(None),
                   config: Path = typer.Option(Path("config/default.yaml"))):
    runner = _runner(config, "INFO")
    result = runner.validate_business_source(input)
    typer.echo(f"Entrada válida: {result['business_count']} comercios; "
               f"{result['active_business_count']} activos\n"
               f"Fuente: {result['source']}")


@app.command()
def build(input: Optional[str] = typer.Option(None),
          provider: Optional[str] = typer.Option(None),
          limit_businesses: Optional[int] = typer.Option(None),
          reviews_per_business: Optional[int] = typer.Option(None),
          dry_run: bool = typer.Option(False), force: bool = typer.Option(False),
          run_id: Optional[str] = typer.Option(None),
          config: Path = typer.Option(Path("config/default.yaml")),
          log_level: str = typer.Option("INFO")):
    result = _runner(config, log_level).build_source(
        input, provider, limit_businesses, reviews_per_business, force, dry_run, run_id)
    estimate = result.get("estimate")
    if estimate:
        typer.echo(f"Comercios seleccionados: {estimate['selected_businesses']}\n"
                   f"Máximo por comercio: {estimate['reviews_per_business']}\n"
                   f"Máximo teórico: {estimate['maximum_reviews']}\nProveedor: {estimate['provider']}\n"
                   f"Franquicia gratuita configurada: {estimate.get('free_review_allowance', 0)} reseñas\n"
                   f"Costo estimado: {estimate['estimated_cost'] if estimate['estimated_cost'] is not None else 'no configurado'}")
    else:
        typer.echo(f"Pipeline completo: run_id={result['run_id']}, "
                   f"reseñas válidas={result['valid_review_count']}, insights={result['insight_count']}")


@app.command("inspect")
def inspect_dataset(dataset: Path = typer.Option(..., exists=True, dir_okay=False),
                    limit: int = typer.Option(10)):
    frame = pd.read_parquet(dataset)
    typer.echo(f"{len(frame)} filas × {len(frame.columns)} columnas\n")
    typer.echo(frame.head(limit).to_string(index=False))


@app.command("show-manifest")
def show_manifest(path: Path = typer.Option(Path("data/curated/pipeline_manifest.json"))):
    typer.echo(json.dumps(json.loads(path.read_text()), ensure_ascii=False, indent=2))


@app.command("rebuild-from-raw")
def rebuild_from_raw(raw: Path = typer.Option(..., exists=True, file_okay=False),
                     config: Path = typer.Option(Path("config/default.yaml")),
                     log_level: str = typer.Option("INFO")):
    result = _runner(config, log_level).rebuild_from_raw(raw)
    typer.echo(f"Curados reconstruidos: run_id={result['run_id']}, "
               f"reseñas válidas={result['valid_review_count']}, "
               f"insights={result['insight_count']}")


@app.command("rebuild-curated")
def rebuild_curated(input: Optional[str] = typer.Option(None),
                    provider: str = typer.Option(...),
                    config: Path = typer.Option(Path("config/default.yaml")),
                    log_level: str = typer.Option("INFO")):
    result = _runner(config, log_level).rebuild_curated_source(input, provider)
    typer.echo(f"Curados reconstruidos: run_id={result['run_id']}, "
               f"comercios={result['processed_business_count']}, "
               f"reseñas válidas={result['valid_review_count']}, "
               f"excluidas={result['excluded_review_count']}")


@app.command("publish-synapseflow")
def publish_synapseflow_command(
        config: Path = typer.Option(Path("config/default.yaml")),
        log_level: str = typer.Option("INFO")):
    loaded = load_config(config)
    configure_logging(log_level)
    result = publish_synapseflow(loaded, config.parent / "topics.yaml")
    typer.echo(
        f"SynapseFlow publicado: run_id={result['run_id']}, "
        f"tablas={len(result['tables'])}, "
        f"latest={result['s3']['latest_prefix']}")


if __name__ == "__main__":
    app()
