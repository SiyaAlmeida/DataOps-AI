"""Local or MinIO-backed Parquet object storage for medallion layers."""

import io
import json
import os
import shutil
from datetime import date, datetime
from pathlib import Path, PurePosixPath
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


class ParquetObjectStore:
    """Write/read Parquet records using immutable Bronze batch objects."""

    def __init__(
        self,
        backend: str | None = None,
        local_root: Path | str | None = None,
        endpoint: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        bucket: str | None = None,
        secure: bool | None = None,
    ) -> None:
        self.backend = (
            backend or os.getenv("MEDALLION_STORAGE_BACKEND", "local")
        ).lower()
        self.local_root = Path(
            local_root or os.getenv("MEDALLION_LOCAL_ROOT", "storage")
        ).resolve()
        self.bucket = bucket or os.getenv("MINIO_BUCKET", "dataops-medallion")
        self.client = None
        if self.backend == "minio":
            from minio import Minio

            resolved_access_key = access_key or os.getenv("MINIO_ACCESS_KEY")
            resolved_secret_key = secret_key or os.getenv("MINIO_SECRET_KEY")
            if not resolved_access_key or not resolved_secret_key:
                raise ValueError(
                    "MINIO_ACCESS_KEY and MINIO_SECRET_KEY are required for MinIO storage."
                )
            self.client = Minio(
                endpoint or os.getenv("MINIO_ENDPOINT", "localhost:9000"),
                access_key=resolved_access_key,
                secret_key=resolved_secret_key,
                secure=secure
                if secure is not None
                else os.getenv("MINIO_SECURE", "false").lower() == "true",
            )
        elif self.backend != "local":
            raise ValueError("MEDALLION_STORAGE_BACKEND must be 'local' or 'minio'.")

    def ensure_bucket(self) -> None:
        """Create the configured MinIO bucket if it does not yet exist."""
        if self.backend == "minio":
            assert self.client is not None
            if not self.client.bucket_exists(self.bucket):
                self.client.make_bucket(self.bucket)

    def check_connection(self) -> bool:
        """Check configured MinIO connectivity; local storage is always available."""
        if self.backend == "local":
            self.local_root.mkdir(parents=True, exist_ok=True)
            return self.local_root.is_dir()
        assert self.client is not None
        self.client.list_buckets()
        return True

    @staticmethod
    def _safe_segment(value: str) -> str:
        if (
            not value
            or value in {".", ".."}
            or any(char in value for char in ("/", "\\", "\0"))
        ):
            raise ValueError(f"Unsafe storage path segment: {value!r}")
        return value

    @staticmethod
    def _safe_object_path(value: str) -> PurePosixPath:
        path = PurePosixPath(value)
        if (
            path.is_absolute()
            or not path.parts
            or path.parts[0] not in {"bronze", "silver", "gold"}
            or any(part in {"", ".", ".."} or "\\" in part for part in path.parts)
        ):
            raise ValueError(f"Unsafe medallion object path: {value!r}")
        return path

    @staticmethod
    def _json_default(value: Any) -> str:
        if isinstance(value, (datetime, date, UUID)):
            return (
                value.isoformat() if isinstance(value, (datetime, date)) else str(value)
            )
        if hasattr(value, "as_tuple"):
            return str(value)
        raise TypeError(f"Cannot serialize {type(value).__name__} to medallion JSON.")

    @classmethod
    def _same_records(
        cls, existing: list[dict[str, Any]], incoming: list[dict[str, Any]]
    ) -> bool:
        def encode(records: list[dict[str, Any]]) -> list[str]:
            return [
                json.dumps(
                    record,
                    default=cls._json_default,
                    separators=(",", ":"),
                    ensure_ascii=False,
                )
                for record in records
            ]

        return encode(existing) == encode(incoming)

    def write_records(
        self,
        layer: str,
        dataset: str,
        ingestion_date: date | str,
        batch_id: str | UUID,
        records: list[dict[str, Any]],
        immutable: bool = False,
        part: int = 0,
    ) -> str | None:
        """Write one Parquet part and return its object key/path."""
        if not records:
            return None
        if layer not in {"bronze", "silver", "gold"}:
            raise ValueError(f"Invalid medallion layer {layer!r}.")
        dataset = self._safe_segment(dataset)
        date_text = (
            ingestion_date.isoformat()
            if isinstance(ingestion_date, date)
            else str(ingestion_date)
        )
        if len(date_text) != 10 or date_text[4] != "-" or date_text[7] != "-":
            raise ValueError(f"Invalid ingestion date {date_text!r}.")
        batch_text = self._safe_segment(str(batch_id))
        key = str(
            PurePosixPath(layer)
            / dataset
            / f"ingestion_date={date_text}"
            / f"batch_id={batch_text}"
            / f"part-{part:05d}.parquet"
        )
        encoded = [
            {
                "record_json": json.dumps(
                    record,
                    default=self._json_default,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ),
            }
            for record in records
        ]
        table = pa.Table.from_pylist(
            encoded, schema=pa.schema([("record_json", pa.string())])
        )
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression="snappy")
        payload = buffer.getvalue()
        if self.backend == "local":
            target = self.local_root / Path(*PurePosixPath(key).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            if immutable and target.exists():
                if self._same_records(self.read_records(key), records):
                    return key
                raise FileExistsError(
                    f"Refusing to overwrite immutable Bronze object: {target}"
                )
            target.write_bytes(payload)
        else:
            assert self.client is not None
            self.ensure_bucket()
            if immutable:
                try:
                    self.client.stat_object(self.bucket, key)
                except Exception as exc:
                    from minio.error import S3Error

                    if not isinstance(exc, S3Error) or exc.code not in {
                        "NoSuchKey",
                        "NoSuchObject",
                        "NotFound",
                    }:
                        raise
                else:
                    if self._same_records(self.read_records(key), records):
                        return key
                    raise FileExistsError(
                        f"Refusing to overwrite immutable Bronze object: {key}"
                    )
            self.client.put_object(
                self.bucket,
                key,
                io.BytesIO(payload),
                length=len(payload),
                content_type="application/vnd.apache.parquet",
            )
        return key

    def list_parquet(self, layer: str, dataset: str | None = None) -> list[str]:
        """Return sorted Parquet object paths from a layer/dataset prefix."""
        if layer not in {"bronze", "silver", "gold"}:
            raise ValueError(f"Invalid medallion layer {layer!r}.")
        prefix = layer if dataset is None else f"{layer}/{self._safe_segment(dataset)}"
        if self.backend == "local":
            root = self.local_root / Path(*PurePosixPath(prefix).parts)
            if not root.exists():
                return []
            return sorted(
                path.relative_to(self.local_root).as_posix()
                for path in root.rglob("*.parquet")
            )
        assert self.client is not None
        return sorted(
            obj.object_name
            for obj in self.client.list_objects(
                self.bucket, prefix=f"{prefix}/", recursive=True
            )
            if obj.object_name.endswith(".parquet")
        )

    def read_records(self, object_path: str) -> list[dict[str, Any]]:
        """Read a Parquet part and decode its JSON record envelope."""
        safe_path = self._safe_object_path(object_path)
        if self.backend == "local":
            target = self.local_root / Path(*safe_path.parts)
            table = pq.read_table(target)
        else:
            assert self.client is not None
            response = self.client.get_object(self.bucket, str(safe_path))
            try:
                table = pq.read_table(io.BytesIO(response.read()))
            finally:
                response.close()
                response.release_conn()
        return [json.loads(row["record_json"]) for row in table.to_pylist()]

    def download_object(self, object_path: str, target_path: Path | str) -> Path:
        """Copy one validated Parquet object to a local working directory."""
        safe_path = self._safe_object_path(object_path)
        target = Path(target_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        if self.backend == "local":
            source = self.local_root / Path(*safe_path.parts)
            shutil.copyfile(source, target)
        else:
            assert self.client is not None
            response = self.client.get_object(self.bucket, str(safe_path))
            try:
                with target.open("wb") as stream:
                    shutil.copyfileobj(response, stream)
            finally:
                response.close()
                response.release_conn()
        return target

    def write_parquet_file(
        self,
        layer: str,
        dataset: str,
        ingestion_date: str,
        batch_id: str,
        source_path: Path | str,
        part: int = 0,
    ) -> str:
        """Upload/copy an existing Spark Parquet part without materializing its rows."""
        if layer not in {"bronze", "silver", "gold"}:
            raise ValueError(f"Invalid medallion layer {layer!r}.")
        dataset = self._safe_segment(dataset)
        date_text = (
            ingestion_date.isoformat()
            if hasattr(ingestion_date, "isoformat")
            else str(ingestion_date)
        )
        if len(date_text) != 10 or date_text[4] != "-" or date_text[7] != "-":
            raise ValueError(f"Invalid ingestion date {date_text!r}.")
        batch_text = self._safe_segment(str(batch_id))
        key = str(
            PurePosixPath(layer)
            / dataset
            / f"ingestion_date={date_text}"
            / f"batch_id={batch_text}"
            / f"part-{part:05d}.parquet"
        )
        source = Path(source_path)
        if not source.is_file():
            raise FileNotFoundError(f"Spark Parquet part does not exist: {source}")
        if self.backend == "local":
            target = self.local_root / Path(*PurePosixPath(key).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
        else:
            assert self.client is not None
            self.ensure_bucket()
            with source.open("rb") as stream:
                self.client.put_object(
                    self.bucket,
                    key,
                    stream,
                    length=source.stat().st_size,
                    content_type="application/vnd.apache.parquet",
                )
        return key

    def delete_batch(
        self,
        layer: str,
        dataset: str,
        ingestion_date: str,
        batch_id: str,
    ) -> int:
        """Remove only one derived layer batch so Spark retries remain idempotent."""
        if layer == "bronze":
            raise ValueError(
                "Bronze objects are immutable and cannot be deleted by this helper."
            )
        if layer not in {"silver", "gold"}:
            raise ValueError(f"Invalid medallion layer {layer!r}.")
        dataset = self._safe_segment(dataset)
        date_text = (
            ingestion_date.isoformat()
            if hasattr(ingestion_date, "isoformat")
            else str(ingestion_date)
        )
        batch_text = self._safe_segment(batch_id)
        prefix = str(
            PurePosixPath(layer)
            / dataset
            / f"ingestion_date={date_text}"
            / f"batch_id={batch_text}"
        )
        if self.backend == "local":
            target = self.local_root / Path(*PurePosixPath(prefix).parts)
            if not target.exists():
                return 0
            count = sum(1 for path in target.rglob("*.parquet") if path.is_file())
            shutil.rmtree(target)
            return count
        assert self.client is not None
        objects = list(
            self.client.list_objects(self.bucket, prefix=f"{prefix}/", recursive=True)
        )
        for obj in objects:
            self.client.remove_object(self.bucket, obj.object_name)
        return len(objects)

    def delete_layer(self, layer: str, dataset: str) -> None:
        """Remove a single derived dataset prefix; never use for Bronze."""
        if layer == "bronze":
            raise ValueError(
                "Bronze objects are immutable and cannot be deleted by this helper."
            )
        if layer not in {"silver", "gold"}:
            raise ValueError(f"Invalid medallion layer {layer!r}.")
        prefix = f"{layer}/{self._safe_segment(dataset)}/"
        if self.backend == "local":
            root = self.local_root / Path(*PurePosixPath(prefix.rstrip("/")).parts)
            if root.exists():
                for child in sorted(root.rglob("*"), reverse=True):
                    if child.is_file():
                        child.unlink()
                    elif child.is_dir():
                        child.rmdir()
                root.rmdir()
            return
        assert self.client is not None
        for obj in self.client.list_objects(self.bucket, prefix=prefix, recursive=True):
            self.client.remove_object(self.bucket, obj.object_name)
