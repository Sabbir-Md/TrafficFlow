
"""Metadata catalog management for TrafficFlow data products."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from src.products.product_registry import (
    ProductRegistryError,
    get_enabled_products,
    load_product_registry,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_METADATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "reports"
    / "product_metadata_catalog.json"
)

METADATA_VERSION = "1.0"


class MetadataManagerError(RuntimeError):
    """Raised when metadata generation or storage fails."""


def _resolve_path(value: str | Path) -> Path:
    """Resolve an absolute or project-relative path."""
    path = Path(value)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return path.resolve()


def _calculate_sha256(
    file_path: Path,
    chunk_size: int = 1024 * 1024,
) -> str:
    """Calculate a file's SHA-256 checksum without loading it entirely."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive.")

    checksum = hashlib.sha256()

    with file_path.open("rb") as file:
        while chunk := file.read(chunk_size):
            checksum.update(chunk)

    return checksum.hexdigest()


def _extract_schema(parquet_schema: Any) -> list[dict[str, Any]]:
    """Extract actual top-level column metadata from a PyArrow schema."""
    return [
        {
            "name": field.name,
            "type": str(field.type),
            "nullable": field.nullable,
        }
        for field in parquet_schema
    ]


def generate_product_metadata(
    product: dict[str, Any],
    hdfs_path: str | None = None,
) -> dict[str, Any]:
    """Generate metadata for one registered local Parquet product."""
    product_name = product.get("name")

    if not product_name:
        raise MetadataManagerError(
            "Registered product has no name."
        )

    data_path_value = product.get("data_path")

    if not data_path_value:
        raise MetadataManagerError(
            f"Product '{product_name}' has no configured data path."
        )

    data_path = _resolve_path(data_path_value)

    if not data_path.exists():
        raise MetadataManagerError(
            f"Product file does not exist: {data_path}"
        )

    if not data_path.is_file():
        raise MetadataManagerError(
            f"Product path is not a file: {data_path}"
        )

    product_format = str(product.get("format") or "").lower()

    if product_format != "parquet":
        raise MetadataManagerError(
            f"Unsupported product format for '{product_name}': "
            f"{product_format or 'unspecified'}"
        )

    try:
        file_size = data_path.stat().st_size

        parquet_file = pq.ParquetFile(data_path)
        parquet_metadata = parquet_file.metadata
        arrow_schema = parquet_file.schema_arrow

        row_count = parquet_metadata.num_rows
        column_count = len(arrow_schema.names)

        if row_count <= 0:
            raise ValueError("Product contains no data rows.")

        if column_count <= 0:
            raise ValueError("Product contains no columns.")

        columns = _extract_schema(arrow_schema)
        checksum = _calculate_sha256(data_path)

        # Detect changes to the file during metadata extraction.
        final_stat = data_path.stat()

        if final_stat.st_size != file_size:
            raise ValueError(
                "Product file changed during metadata extraction."
            )

    except Exception as exc:
        raise MetadataManagerError(
            f"Unable to generate metadata for '{product_name}': {exc}"
        ) from exc

    return {
        "product_name": product_name,
        "version": product.get("version"),
        "layer": product.get("layer"),
        "format": product_format,
        "description": product.get("description"),
        "status": "available",
        "storage": {
            "local_path": data_path.as_posix(),
            "hdfs_path": hdfs_path,
        },
        "file": {
            "file_name": data_path.name,
            "file_size_bytes": file_size,
            "row_count": row_count,
            "column_count": column_count,
            "sha256": checksum,
        },
        "schema": {
            "columns": columns,
        },
        "generated_at": datetime.now(timezone.utc).isoformat(
            timespec="seconds"
        ),
    }


def generate_metadata_catalog(
    config_path: str | Path | None = None,
    output_path: str | Path = DEFAULT_METADATA_PATH,
    hdfs_paths: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Generate and save a metadata catalog for enabled products.

    Args:
        config_path: Optional quality_rules.yaml path.
        output_path: Destination JSON catalog path.
        hdfs_paths: Optional mapping of product names to HDFS paths.

    Returns:
        The generated metadata catalog.
    """
    try:
        if config_path is None:
            registry = load_product_registry()
        else:
            registry = load_product_registry(
                config_path=config_path
            )

        enabled_products = get_enabled_products(registry=registry)

    except (ProductRegistryError, FileNotFoundError) as exc:
        raise MetadataManagerError(
            f"Unable to load registered products: {exc}"
        ) from exc

    hdfs_paths = hdfs_paths or {}

    products: dict[str, Any] = {}

    for product in enabled_products:
        product_name = product["name"]

        try:
            products[product_name] = generate_product_metadata(
                product=product,
                hdfs_path=hdfs_paths.get(product_name),
            )
        except MetadataManagerError as exc:
            products[product_name] = {
                "product_name": product_name,
                "status": "failed",
                "error": str(exc),
                "generated_at": datetime.now(
                    timezone.utc
                ).isoformat(timespec="seconds"),
            }

    successful_count = sum(
        item.get("status") == "available"
        for item in products.values()
    )

    failed_count = len(products) - successful_count

    catalog = {
        "project": "TrafficFlow",
        "metadata_version": METADATA_VERSION,
        "catalog_type": "data_product_metadata",
        "generated_at": datetime.now(timezone.utc).isoformat(
            timespec="seconds"
        ),
        "overall_status": (
            "passed" if failed_count == 0 else "failed"
        ),
        "total_products": len(products),
        "successful_products": successful_count,
        "failed_products": failed_count,
        "products": products,
    }

    destination = _resolve_path(output_path)

    try:
        destination.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        with destination.open("w", encoding="utf-8") as file:
            json.dump(
                catalog,
                file,
                indent=4,
                ensure_ascii=False,
            )
            file.write("\n")

    except OSError as exc:
        raise MetadataManagerError(
            f"Unable to save metadata catalog: {exc}"
        ) from exc

    catalog["catalog_path"] = destination.as_posix()

    return catalog


def load_metadata_catalog(
    catalog_path: str | Path = DEFAULT_METADATA_PATH,
) -> dict[str, Any]:
    """Load and validate a previously generated metadata catalog."""
    path = _resolve_path(catalog_path)

    if not path.is_file():
        raise MetadataManagerError(
            f"Metadata catalog not found: {path}"
        )

    try:
        with path.open("r", encoding="utf-8") as file:
            catalog = json.load(file)

    except (OSError, json.JSONDecodeError) as exc:
        raise MetadataManagerError(
            f"Unable to load metadata catalog: {exc}"
        ) from exc

    if not isinstance(catalog, dict):
        raise MetadataManagerError(
            "Metadata catalog must contain a JSON object."
        )

    if not isinstance(catalog.get("products"), dict):
        raise MetadataManagerError(
            "Metadata catalog must contain a products mapping."
        )

    return catalog


if __name__ == "__main__":
    result = generate_metadata_catalog()

    print("\n========== PRODUCT METADATA CATALOG ==========")
    print("Overall status:", result["overall_status"])
    print("Total products:", result["total_products"])
    print("Successful:", result["successful_products"])
    print("Failed:", result["failed_products"])
    print("Catalog:", result["catalog_path"])

    for name, metadata in result["products"].items():
        print(f"{name}: {metadata['status']}")

        if metadata["status"] == "available":
            print("  Rows:", metadata["file"]["row_count"])
            print(
                "  Size:",
                metadata["file"]["file_size_bytes"],
                "bytes",
            )
            print("  SHA-256:", metadata["file"]["sha256"])
        else:
            print("  Error:", metadata["error"])
