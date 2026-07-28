from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Iterator
from urllib.parse import unquote, urlparse

SUPPORTED_EXTENSIONS = {".csv", ".tsv", ".xlsx", ".parquet", ".json"}


@dataclass(frozen=True)
class MaterializedInput:
    path: Path
    source: str
    metadata: dict[str, Any]


def parse_s3_uri(value: str) -> tuple[str, str]:
    parsed = urlparse(value)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"URI S3 inválida: {value}")
    if parsed.query or parsed.fragment:
        raise ValueError("La URI S3 no debe contener query string ni fragmento")
    key = unquote(parsed.path.lstrip("/"))
    if not key or key.endswith("/"):
        raise ValueError("La URI S3 debe apuntar a un archivo, no a un prefijo")
    _validate_extension(key)
    return parsed.netloc, key


@contextmanager
def materialize_input(source: str | Path, region: str = "",
                      max_file_size_mb: float = 10,
                      s3_client: Any | None = None) -> Iterator[MaterializedInput]:
    source_text = str(source)
    maximum_bytes = int(max_file_size_mb * 1024 * 1024)
    if maximum_bytes <= 0:
        raise ValueError("max_file_size_mb debe ser mayor que cero")
    if source_text.startswith("s3://"):
        bucket, key = parse_s3_uri(source_text)
        client = s3_client or _create_s3_client(region)
        try:
            head = client.head_object(Bucket=bucket, Key=key)
        except Exception as exc:
            raise RuntimeError(
                f"No se pudo consultar el objeto S3 {source_text}: {exc}") from exc
        size = int(head.get("ContentLength", 0))
        _validate_size(size, maximum_bytes, source_text)
        version_id = head.get("VersionId")
        with TemporaryDirectory(prefix="review-kb-s3-") as temporary:
            local_path = Path(temporary) / f"businesses{Path(key).suffix.lower()}"
            extra_args = {"VersionId": version_id} if version_id else None
            try:
                with local_path.open("wb") as stream:
                    if extra_args:
                        client.download_fileobj(bucket, key, stream, ExtraArgs=extra_args)
                    else:
                        client.download_fileobj(bucket, key, stream)
                head_after = client.head_object(Bucket=bucket, Key=key)
            except Exception as exc:
                raise RuntimeError(
                    f"No se pudo descargar el objeto S3 {source_text}: {exc}") from exc
            downloaded_size = local_path.stat().st_size
            _validate_size(downloaded_size, maximum_bytes, source_text)
            if downloaded_size != size:
                raise RuntimeError(
                    f"El tamaño descargado de {source_text} no coincide con head_object")
            if head.get("ETag") and head_after.get("ETag") != head.get("ETag"):
                raise RuntimeError(f"El objeto S3 cambió durante la descarga: {source_text}")
            yield MaterializedInput(
                path=local_path,
                source=source_text,
                metadata={
                    "type": "s3",
                    "uri": source_text,
                    "bucket": bucket,
                    "key": key,
                    "size_bytes": size,
                    "etag": str(head.get("ETag", "")).strip('"') or None,
                    "version_id": version_id,
                    "last_modified": _serialize_datetime(head.get("LastModified")),
                },
            )
        return

    local_path = Path(source_text).expanduser()
    if not local_path.exists() or not local_path.is_file():
        raise FileNotFoundError(f"No existe el archivo de entrada: {local_path}")
    _validate_extension(local_path.name)
    size = local_path.stat().st_size
    _validate_size(size, maximum_bytes, str(local_path))
    yield MaterializedInput(
        path=local_path,
        source=str(local_path),
        metadata={"type": "local", "uri": str(local_path), "size_bytes": size},
    )


def _create_s3_client(region: str):
    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError(
            "Instale el soporte AWS con: python -m pip install -e '.[aws]'") from exc
    return boto3.client("s3", region_name=region or None)


def _validate_extension(value: str) -> None:
    suffix = Path(value).suffix.lower()
    if suffix not in SUPPORTED_EXTENSIONS:
        supported = ", ".join(sorted(SUPPORTED_EXTENSIONS))
        raise ValueError(f"Formato no soportado: {suffix or 'sin extensión'}; use {supported}")


def _validate_size(size: int, maximum_bytes: int, source: str) -> None:
    if size <= 0:
        raise ValueError(f"El archivo de entrada está vacío: {source}")
    if size > maximum_bytes:
        limit_mb = maximum_bytes / 1024 / 1024
        raise ValueError(f"El archivo supera el límite de {limit_mb:g} MB: {source}")


def _serialize_datetime(value: Any) -> str | None:
    return value.isoformat() if isinstance(value, datetime) else None
