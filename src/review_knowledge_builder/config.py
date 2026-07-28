from __future__ import annotations

from pathlib import Path
from typing import Any
import copy
import hashlib
import json
import os
import yaml
from dotenv import load_dotenv


def load_config(path: Path = Path("config/default.yaml")) -> dict[str, Any]:
    load_dotenv()
    config = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    config["_config_path"] = str(path)
    config.setdefault("provider", {})["api_key"] = os.getenv("OUTSCRAPER_API_KEY", "")
    input_config = config.setdefault("input", {})
    configured_uri = os.getenv("BUSINESSES_S3_URI", "")
    if configured_uri:
        input_config["businesses_uri"] = configured_uri
    config.setdefault("storage", {})["aws_region"] = os.getenv("AWS_REGION", "")
    config["storage"]["s3_bucket"] = os.getenv("S3_BUCKET", "")
    config["storage"]["s3_prefix"] = os.getenv("S3_PREFIX", "")
    return config


def config_hash(config: dict[str, Any]) -> str:
    safe = copy.deepcopy({k: v for k, v in config.items() if k != "_config_path"})
    safe.get("provider", {}).pop("api_key", None)
    return hashlib.sha256(json.dumps(safe, sort_keys=True, default=str).encode()).hexdigest()
