from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol
import json
import pandas as pd


class ArtifactStore(Protocol):
    def write_dataframe(self, relative_path: str, frame: pd.DataFrame) -> Path: ...
    def read_dataframe(self, relative_path: str) -> pd.DataFrame: ...
    def write_json(self, relative_path: str, value: Any) -> Path: ...
    def exists(self, relative_path: str) -> bool: ...
    def list_artifacts(self, prefix: str = "") -> list[str]: ...


class LocalArtifactStore:
    def __init__(self, base_path: Path) -> None:
        self.base_path = base_path

    def _path(self, relative_path: str) -> Path:
        return self.base_path / relative_path

    def write_dataframe(self, relative_path: str, frame: pd.DataFrame) -> Path:
        path = self._path(relative_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path, index=False)
        return path

    def read_dataframe(self, relative_path: str) -> pd.DataFrame:
        return pd.read_parquet(self._path(relative_path))

    def write_json(self, relative_path: str, value: Any) -> Path:
        path = self._path(relative_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        return path

    def exists(self, relative_path: str) -> bool:
        return self._path(relative_path).exists()

    def list_artifacts(self, prefix: str = "") -> list[str]:
        root = self._path(prefix)
        return [str(path.relative_to(self.base_path)) for path in root.rglob("*") if path.is_file()] if root.exists() else []


class S3ArtifactStore:
    """Optional S3 backend; boto3 is imported only when this backend is used."""

    def __init__(self, bucket: str, prefix: str = "", region: str | None = None) -> None:
        try:
            import boto3
        except ImportError as exc:
            raise RuntimeError("Instale el extra aws: pip install -e '.[aws]'") from exc
        self.bucket, self.prefix = bucket, prefix.strip("/")
        self.client = boto3.client("s3", region_name=region or None)

    def _key(self, relative_path: str) -> str:
        return "/".join(part for part in (self.prefix, relative_path.lstrip("/")) if part)

    def write_dataframe(self, relative_path: str, frame: pd.DataFrame) -> Path:
        import io
        stream = io.BytesIO()
        frame.to_parquet(stream, index=False)
        self.client.put_object(Bucket=self.bucket, Key=self._key(relative_path), Body=stream.getvalue())
        return Path(f"s3/{self.bucket}/{self._key(relative_path)}")

    def read_dataframe(self, relative_path: str) -> pd.DataFrame:
        import io
        obj = self.client.get_object(Bucket=self.bucket, Key=self._key(relative_path))
        return pd.read_parquet(io.BytesIO(obj["Body"].read()))

    def write_json(self, relative_path: str, value: Any) -> Path:
        body = json.dumps(value, ensure_ascii=False, indent=2, default=str).encode()
        self.client.put_object(Bucket=self.bucket, Key=self._key(relative_path), Body=body,
                               ContentType="application/json")
        return Path(f"s3/{self.bucket}/{self._key(relative_path)}")

    def exists(self, relative_path: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=self._key(relative_path))
            return True
        except self.client.exceptions.ClientError:
            return False

    def list_artifacts(self, prefix: str = "") -> list[str]:
        result = self.client.list_objects_v2(Bucket=self.bucket, Prefix=self._key(prefix))
        return [item["Key"] for item in result.get("Contents", [])]

