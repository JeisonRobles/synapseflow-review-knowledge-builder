from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from review_knowledge_builder.input_sources import materialize_input, parse_s3_uri


class FakeS3Client:
    def __init__(self, content: bytes) -> None:
        self.content = content
        self.downloaded = False

    def head_object(self, Bucket: str, Key: str) -> dict:
        assert Bucket == "official-data"
        assert Key == "inputs/businesses.csv"
        return {
            "ContentLength": len(self.content),
            "ETag": '"test-etag"',
            "VersionId": "version-1",
            "LastModified": datetime(2026, 7, 27, tzinfo=timezone.utc),
        }

    def download_fileobj(self, bucket: str, key: str, stream,
                         ExtraArgs: dict | None = None) -> None:
        assert bucket == "official-data"
        assert key == "inputs/businesses.csv"
        assert ExtraArgs == {"VersionId": "version-1"}
        stream.write(self.content)
        self.downloaded = True


def test_parse_s3_uri():
    assert parse_s3_uri("s3://official-data/inputs/businesses.csv") == (
        "official-data", "inputs/businesses.csv")
    with pytest.raises(ValueError, match="archivo"):
        parse_s3_uri("s3://official-data/inputs/")


def test_s3_input_is_temporary_and_traceable():
    content = b"business_id,business_name,category\\nb1,Demo,supermarket\\n"
    client = FakeS3Client(content)
    temporary_path: Path | None = None
    with materialize_input(
        "s3://official-data/inputs/businesses.csv", s3_client=client
    ) as materialized:
        temporary_path = materialized.path
        assert temporary_path.read_bytes() == content
        assert materialized.metadata["etag"] == "test-etag"
        assert materialized.metadata["version_id"] == "version-1"
        assert materialized.source == "s3://official-data/inputs/businesses.csv"
    assert client.downloaded
    assert temporary_path is not None and not temporary_path.exists()


def test_s3_size_is_checked_before_download():
    client = FakeS3Client(b"x" * 100)
    with pytest.raises(ValueError, match="límite"):
        with materialize_input(
            "s3://official-data/inputs/businesses.csv",
            max_file_size_mb=0.00001,
            s3_client=client,
        ):
            pass
    assert not client.downloaded
