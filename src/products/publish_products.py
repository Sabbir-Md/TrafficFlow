
"""Publish and validate registered TrafficFlow data products."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.products.product_registry import (
    ProductRegistryError,
    get_enabled_products,
    load_product_registry,
    validate_product_registry,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_REPORT_PATH = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "reports"
    / "product_publish_report.json"
)

logger = logging.getLogger(__name__)


class ProductPublishingError(RuntimeError):
    """Raised when product publishing cannot be completed."""


def _resolve_path(value: str | Path) -> Path:
    """Resolve project-relative or absolute paths."""
    path = Path(value)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return path.resolve()



def _normalize_type(data_type: Any) -> str:
    """Normalize contract strings and PyArrow types for comparison."""

    aliases = {
        "timestamp": "timestamp",
        "datetime": "timestamp",
        "string": "string",
        "str": "string",
        "large_string": "string",
        "int": "int64",
        "integer": "int64",
        "int64": "int64",
        "float": "float64",
        "double": "float64",
        "float64": "float64",
        "bool": "bool",
        "boolean": "bool",
        "list": "list",
    }

    # Contract types arrive as strings.
    if isinstance(data_type, str):
        value = data_type.lower().strip()
        return aliases.get(value, value)

    # Actual Parquet types arrive as PyArrow DataType objects.
    if isinstance(data_type, pa.DataType):

        if pa.types.is_timestamp(data_type):
            return "timestamp"

        if (
            pa.types.is_string(data_type)
            or pa.types.is_large_string(data_type)
        ):
            return "string"

        if pa.types.is_dictionary(data_type):
            return _normalize_type(data_type.value_type)

        if (
            pa.types.is_list(data_type)
            or pa.types.is_large_list(data_type)
            or pa.types.is_fixed_size_list(data_type)
        ):
            return "list"

        if pa.types.is_int64(data_type):
            return "int64"

        if pa.types.is_float64(data_type):
            return "float64"

        if pa.types.is_boolean(data_type):
            return "bool"

    value = str(data_type).lower().strip()
    return aliases.get(value, value)


def _check_parquet_file(
    product: dict[str, Any],
) -> dict[str, Any]:
    """Check that the product file exists and is readable."""
    product_name = product["name"]
    data_path_value = product.get("data_path")

    if not data_path_value:
        return {
            "success": False,
            "product_name": product_name,
            "error": "No data path configured.",
        }

    data_path = _resolve_path(data_path_value)

    if not data_path.exists():
        return {
            "success": False,
            "product_name": product_name,
            "path": data_path.as_posix(),
            "error": "Product data file does not exist.",
        }

    if not data_path.is_file():
        return {
            "success": False,
            "product_name": product_name,
            "path": data_path.as_posix(),
            "error": "Product data path is not a file.",
        }

    try:
        parquet_file = pq.ParquetFile(data_path)
        arrow_schema = parquet_file.schema_arrow
        metadata = parquet_file.metadata

        row_count = metadata.num_rows
        column_names = arrow_schema.names

        if row_count <= 0:
            raise ValueError("Product contains no data rows.")

        if not column_names:
            raise ValueError("Product contains no columns.")

        return {
            "success": True,
            "product_name": product_name,
            "path": data_path.as_posix(),
            "row_count": row_count,
            "column_count": len(column_names),
            "columns": column_names,
            "arrow_schema": arrow_schema,
            "file_size_bytes": data_path.stat().st_size,
            "format": "parquet",
            "error": None,
        }

    except Exception as exc:
        return {
            "success": False,
            "product_name": product_name,
            "path": data_path.as_posix(),
            "error": f"Unable to read Parquet file: {exc}",
        }


def _validate_product_schema(
    product: dict[str, Any],
    file_result: dict[str, Any],
) -> dict[str, Any]:
    """Compare actual Parquet metadata with the product contract."""
    product_name = product["name"]

    if not file_result.get("success"):
        return {
            "success": False,
            "product_name": product_name,
            "errors": [
                "Cannot validate schema because the data file is unavailable."
            ],
        }

    schema_info = product.get("schema") or {}
    expected_columns = schema_info.get("columns") or []

    arrow_schema = file_result["arrow_schema"]
    actual_columns = arrow_schema.names

    errors: list[str] = []

    expected_names = [
        column["name"] if isinstance(column, dict) else str(column)
        for column in expected_columns
    ]

    if expected_names:
        missing_columns = [
            name for name in expected_names
            if name not in actual_columns
        ]

        unexpected_columns = [
            name for name in actual_columns
            if name not in expected_names
        ]

        if missing_columns:
            errors.append(f"Missing columns: {missing_columns}")

        if unexpected_columns:
            errors.append(f"Unexpected columns: {unexpected_columns}")

    actual_fields = {
        field.name: field
        for field in arrow_schema
    }

    for column in expected_columns:
        if not isinstance(column, dict):
            continue

        column_name = column["name"]

        if column_name not in actual_fields:
            continue

        expected_type = _normalize_type(column.get("type", ""))
        actual_type = _normalize_type(
            actual_fields[column_name].type
        )

        if expected_type and expected_type != actual_type:
            errors.append(
                f"Column '{column_name}' type mismatch: "
                f"expected {expected_type}, found {actual_type}."
            )

    expected_row_count = schema_info.get("row_count")
    actual_row_count = file_result["row_count"]

    if expected_row_count is not None:
        if actual_row_count != expected_row_count:
            errors.append(
                f"Row count mismatch: expected {expected_row_count}, "
                f"found {actual_row_count}."
            )

    return {
        "success": not errors,
        "product_name": product_name,
        "expected_row_count": expected_row_count,
        "actual_row_count": actual_row_count,
        "expected_column_count": len(expected_columns),
        "actual_column_count": file_result["column_count"],
        "errors": errors,
    }


def publish_product(
    product: dict[str, Any],
) -> dict[str, Any]:
    """Validate one registered product and determine its publish status."""
    product_name = product["name"]

    file_result = _check_parquet_file(product)
    schema_result = _validate_product_schema(
        product,
        file_result,
    )

    success = (
        file_result["success"]
        and schema_result["success"]
    )

    return {
        "product_name": product_name,
        "version": product.get("version"),
        "layer": product.get("layer"),
        "format": product.get("format"),
        "status": "published" if success else "failed",
        "success": success,
        "file_check": {
            key: value
            for key, value in file_result.items()
            if key != "arrow_schema"
        },
        "schema_check": schema_result,
        "published_at": (
            datetime.now(timezone.utc).isoformat()
            if success
            else None
        ),
    }


def publish_all_products(
    output_path: str | Path = DEFAULT_REPORT_PATH,
    config_path: str | Path | None = None,
) -> dict[str, Any]:
    """Validate and publish every enabled registered product."""
    try:
        if config_path is None:
            registry = load_product_registry()
        else:
            registry = load_product_registry(
                config_path=config_path
            )

        registry_validation = validate_product_registry(registry)

        if not registry_validation["success"]:
            raise ProductPublishingError(
                "Product registry validation failed: "
                + "; ".join(registry_validation["errors"])
            )

        enabled_products = get_enabled_products(
            registry=registry
        )

        results = []

        for product in enabled_products:
            product_name = product["name"]

            logger.info("Publishing product: %s", product_name)

            result = publish_product(product)
            results.append(result)

            if result["success"]:
                logger.info("Product published: %s", product_name)
            else:
                logger.error(
                    "Product publishing failed: %s",
                    product_name,
                )

        published_count = sum(
            item["success"] for item in results
        )
        failed_count = len(results) - published_count

        report = {
            "project": "TrafficFlow",
            "report_type": "product_publishing",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "overall_status": (
                "passed" if failed_count == 0 else "failed"
            ),
            "total_products": len(results),
            "published_products": published_count,
            "failed_products": failed_count,
            "registry_validation": registry_validation,
            "products": results,
        }

        report_path = _resolve_path(output_path)
        report_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        with report_path.open(
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(
                report,
                file,
                indent=4,
                ensure_ascii=False,
            )

        report["report_path"] = report_path.as_posix()

        logger.info(
            "Publishing completed: %s published, %s failed.",
            published_count,
            failed_count,
        )

        return report

    except ProductRegistryError as exc:
        raise ProductPublishingError(
            f"Unable to load product registry: {exc}"
        ) from exc


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(levelname)s: %(message)s",
    )

    try:
        result = publish_all_products()

        print("\n========== PRODUCT PUBLISHING REPORT ==========")
        print("Overall status:", result["overall_status"])
        print("Total products:", result["total_products"])
        print("Published:", result["published_products"])
        print("Failed:", result["failed_products"])

        for item in result["products"]:
            print(
                f"{item['product_name']} -> {item['status']}"
            )

            if not item["success"]:
                print(
                    "  Errors:",
                    item["schema_check"]["errors"],
                )

        print("Report:", result["report_path"])

    except ProductPublishingError as exc:
        print("Publishing error:", exc)
        raise
