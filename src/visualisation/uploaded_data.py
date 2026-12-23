"""Read-only discovery of user-uploaded datasets in HDFS staging."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    NumericType,
    StringType,
    TimestampType,
)

from src.storage.hdfs_client import HDFSClient
from src.visualisation import data_access


STAGING_UPLOADS_DIRECTORY = "/trafficflow/staging/uploads"
_UPLOAD_ID_PATTERN = re.compile(r"^[0-9a-fA-F]{32}$")
_SUPPORTED_FORMATS = {".csv": "csv", ".parquet": "parquet"}


class UploadedDataDiscoveryError(RuntimeError):
    """Raised when the staging directory cannot be inspected safely."""


class UploadedDataReadError(RuntimeError):
    """Raised when an eligible staged dataset cannot be inspected."""


DEFAULT_PREVIEW_ROWS = 100
DEFAULT_SAMPLE_ROWS = 10_000
MAX_PREVIEW_ROWS = 100
MAX_SAMPLE_ROWS = 10_000


def _modification_time(value: Any) -> str | None:
    """Convert WebHDFS millisecond timestamps to an ISO-8601 UTC string."""
    if value is None:
        return None

    try:
        return datetime.fromtimestamp(
            float(value) / 1000,
            tz=timezone.utc,
        ).isoformat(timespec="seconds")
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        raise UploadedDataDiscoveryError(
            f"Invalid WebHDFS modification time: {value!r}"
        ) from exc


def _column_category(data_type: Any) -> str:
    """Classify a Spark SQL type for exploratory analysis."""
    if isinstance(data_type, NumericType):
        return "numeric"
    if isinstance(data_type, (DateType,)):
        return "date"
    if isinstance(data_type, TimestampType):
        return "timestamp"
    if isinstance(data_type, (StringType, BooleanType)):
        return "categorical"
    return "unsupported"


def classify_columns(schema: Any) -> list[dict[str, str]]:
    """Return names, Spark type names, and supported analysis categories."""
    return [
        {
            "name": field.name,
            "type": field.dataType.simpleString(),
            "category": _column_category(field.dataType),
        }
        for field in schema.fields
    ]


def _sample_statistics(
    sample: pd.DataFrame,
    columns: list[dict[str, str]],
) -> list[dict[str, Any]]:
    """Calculate descriptive summaries over the bounded sample only."""
    statistics: list[dict[str, Any]] = []
    for column in columns:
        name = column["name"]
        category = column["category"]
        values = sample[name]
        non_null = values.dropna()
        result: dict[str, Any] = {
            "column": name,
            "category": category,
            "sample_non_null_count": int(non_null.count()),
            "sample_null_count": int(values.isna().sum()),
        }

        if category == "numeric":
            numeric = pd.to_numeric(non_null, errors="coerce").dropna()
            result.update(
                {
                    "sample_mean": float(numeric.mean()) if not numeric.empty else None,
                    "sample_std": float(numeric.std()) if len(numeric) > 1 else None,
                    "sample_min": numeric.min().item() if not numeric.empty else None,
                    "sample_max": numeric.max().item() if not numeric.empty else None,
                }
            )
        elif category == "categorical":
            top_values = non_null.astype("string").value_counts().head(10)
            result.update(
                {
                    "sample_distinct_count": int(non_null.nunique()),
                    "sample_top_values": [
                        {"value": str(value), "count": int(count)}
                        for value, count in top_values.items()
                    ],
                }
            )
        elif category in {"date", "timestamp"}:
            parsed = pd.to_datetime(non_null, errors="coerce").dropna()
            result.update(
                {
                    "sample_min": parsed.min().isoformat() if not parsed.empty else None,
                    "sample_max": parsed.max().isoformat() if not parsed.empty else None,
                }
            )
        else:
            result["note"] = "Unsupported type; only sample null counts are shown."

        statistics.append(result)
    return statistics


def _validate_discovered_upload(
    uploaded_file: dict[str, Any],
    discovered_files: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Require a canonical entry returned by staging discovery.

    Callers that have already discovered the current upload listing may pass
    it to avoid repeating WebHDFS directory requests during inspection.
    """
    path = uploaded_file.get("hdfs_path")
    if not isinstance(path, str):
        raise UploadedDataReadError("A discovered HDFS path is required.")

    if discovered_files is None:
        try:
            discovered_files = discover_uploaded_files()
        except UploadedDataDiscoveryError as exc:
            raise UploadedDataReadError(
                f"Unable to verify staged upload: {exc}"
            ) from exc

    match = next(
        (item for item in discovered_files if item["hdfs_path"] == path),
        None,
    )
    if match is None or match.get("format") not in _SUPPORTED_FORMATS.values():
        raise UploadedDataReadError(
            "This dataset is not a currently discovered CSV or Parquet upload "
            "under the HDFS staging directory."
        )
    return match


def inspect_uploaded_file(
    spark: SparkSession,
    uploaded_file: dict[str, Any],
    *,
    preview_limit: int = DEFAULT_PREVIEW_ROWS,
    sample_limit: int = DEFAULT_SAMPLE_ROWS,
    discovered_files: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Read a discovered staged dataset and summarize a bounded sample.

    Returned preview and statistics are sample-based. No full dataset is
    collected into Python; only ``sample_limit`` rows are converted.
    """
    if not 1 <= preview_limit <= MAX_PREVIEW_ROWS:
        raise ValueError(f"preview_limit must be between 1 and {MAX_PREVIEW_ROWS}.")
    if not 1 <= sample_limit <= MAX_SAMPLE_ROWS:
        raise ValueError(f"sample_limit must be between 1 and {MAX_SAMPLE_ROWS}.")

    discovered = _validate_discovered_upload(uploaded_file, discovered_files)
    path = discovered["hdfs_path"]
    file_format = discovered["format"]

    try:
        if file_format == "csv":
            frame = (
                spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(path)
            )
        elif file_format == "parquet":
            frame = spark.read.parquet(path)
        else:
            raise UploadedDataReadError(
                f"Unsupported staged file format: {file_format!r}."
            )

        if not frame.columns:
            raise UploadedDataReadError("The uploaded dataset has no columns.")
        columns = classify_columns(frame.schema)
        if not any(column["category"] != "unsupported" for column in columns):
            raise UploadedDataReadError(
                "The dataset schema has no supported numeric, categorical, "
                "date, or timestamp columns."
            )

        sample_rows = frame.limit(sample_limit).collect()
        if not sample_rows:
            raise UploadedDataReadError("The uploaded dataset contains no rows.")
        sample = pd.DataFrame(
            [row.asDict(recursive=True) for row in sample_rows],
            columns=frame.columns,
        )
        if sample.empty:
            raise UploadedDataReadError(
                "The uploaded dataset contains no readable rows."
            )

        return {
            "filename": discovered["filename"],
            "format": file_format,
            "hdfs_path": path,
            "columns": columns,
            "preview": sample.head(preview_limit).copy(),
            "sample": sample,
            "preview_limit": preview_limit,
            "sample_limit": sample_limit,
            "sample_rows": len(sample),
            "sample_based": True,
            "statistics_scope": (
                f"Statistics below describe only the bounded sample "
                f"(up to {sample_limit:,} rows), not necessarily the full dataset."
            ),
            "statistics": _sample_statistics(sample, columns),
        }
    except UploadedDataReadError:
        raise
    except Exception as exc:
        raise UploadedDataReadError(
            f"Unable to read staged {file_format} dataset '{path}': {exc}"
        ) from exc


def discover_uploaded_files(
    client: HDFSClient | None = None,
) -> list[dict[str, Any]]:
    """List supported files inside valid upload-ID directories only.

    The function reads directory metadata only; it never opens or downloads
    uploaded data. A client passed by the caller remains caller-owned.
    """
    owns_client = client is None
    hdfs = client or HDFSClient(
        namenode_url=data_access.HDFS_WEBHDFS_URL,
        datanode_host=data_access.HDFS_DATANODE_HOST,
    )

    try:
        if not hdfs.exists(STAGING_UPLOADS_DIRECTORY):
            return []

        uploaded_files: list[dict[str, Any]] = []
        for directory in hdfs.list_directory(STAGING_UPLOADS_DIRECTORY):
            upload_id = directory.get("pathSuffix", "")
            if (
                directory.get("type") != "DIRECTORY"
                or not _UPLOAD_ID_PATTERN.fullmatch(upload_id)
            ):
                continue

            upload_directory = f"{STAGING_UPLOADS_DIRECTORY}/{upload_id}"
            for entry in hdfs.list_directory(upload_directory):
                filename = entry.get("pathSuffix", "")
                extension = filename.rsplit(".", 1)[-1].lower()
                extension = f".{extension}" if "." in filename else ""
                file_format = _SUPPORTED_FORMATS.get(extension)

                if entry.get("type") != "FILE" or file_format is None:
                    continue

                uploaded_files.append(
                    {
                        "filename": filename,
                        "format": file_format,
                        "hdfs_path": f"{upload_directory}/{filename}",
                        "modification_time": _modification_time(
                            entry.get("modificationTime")
                        ),
                    }
                )

        return sorted(
            uploaded_files,
            key=lambda item: (item["filename"].casefold(), item["hdfs_path"]),
        )
    except UploadedDataDiscoveryError:
        raise
    except Exception as exc:
        raise UploadedDataDiscoveryError(
            f"Unable to discover uploaded files under "
            f"'{STAGING_UPLOADS_DIRECTORY}': {exc}"
        ) from exc
    finally:
        if owns_client:
            hdfs.close()
