
"""Independent verification of TrafficFlow data products."""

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

DEFAULT_PUBLISH_REPORT = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "reports"
    / "product_publish_report.json"
)

DEFAULT_VERIFICATION_REPORT = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "reports"
    / "product_verification_report.json"
)

logger = logging.getLogger(__name__)


class ProductVerificationError(RuntimeError):
    """Raised when product verification cannot be completed."""


def _resolve_path(value: str | Path) -> Path:
    """Resolve absolute and project-relative paths."""
    path = Path(value)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return path.resolve()


def _normalize_type(data_type: Any) -> str:
    """Normalize contract and PyArrow data types."""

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

    if isinstance(data_type, str):
        value = data_type.lower().strip()
        return aliases.get(value, value)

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


def _load_json_report(
    report_path: str | Path,
) -> dict[str, Any]:
    """Load a JSON publishing report."""
    path = _resolve_path(report_path)

    if not path.exists():
        raise ProductVerificationError(
            f"Publishing report not found: {path}"
        )

    try:
        with path.open("r", encoding="utf-8") as file:
            report = json.load(file)
    except (OSError, json.JSONDecodeError) as exc:
        raise ProductVerificationError(
            f"Unable to read publishing report: {exc}"
        ) from exc

    if not isinstance(report, dict):
        raise ProductVerificationError(
            "Publishing report must contain a JSON object."
        )

    return report


def _verify_published_report(
    publish_report: dict[str, Any],
    enabled_products: list[dict[str, Any]],
) -> dict[str, Any]:
    """Check publishing report consistency with the registry."""

    errors: list[str] = []

    if publish_report.get("overall_status") != "passed":
        errors.append(
            "Publishing report overall status is not passed."
        )

    published_items = publish_report.get("products", [])

    if not isinstance(published_items, list):
        published_items = []
        errors.append(
            "Publishing report products field is not a list."
        )

    report_products = {
        item.get("product_name"): item
        for item in published_items
        if isinstance(item, dict)
    }

    expected_names = {
        product["name"]
        for product in enabled_products
    }

    actual_names = set(report_products)

    missing_products = sorted(expected_names - actual_names)
    unexpected_products = sorted(actual_names - expected_names)

    if missing_products:
        errors.append(
            f"Missing products in publishing report: {missing_products}"
        )

    if unexpected_products:
        errors.append(
            f"Unexpected products in publishing report: {unexpected_products}"
        )

    for name, item in report_products.items():

        if item.get("status") != "published":
            errors.append(
                f"{name} is not marked as published."
            )

        if item.get("success") is not True:
            errors.append(
                f"{name} does not have a successful publishing result."
            )

    expected_count = len(enabled_products)

    if publish_report.get("total_products") != expected_count:
        errors.append(
            "Publishing report total_products does not match "
            "the enabled registry product count."
        )

    if publish_report.get("published_products") != expected_count:
        errors.append(
            "Publishing report published_products does not match "
            "the enabled registry product count."
        )

    if publish_report.get("failed_products") != 0:
        errors.append(
            "Publishing report contains failed products."
        )

    return {
        "success": not errors,
        "expected_products": expected_count,
        "reported_products": len(report_products),
        "errors": errors,
    }


def _verify_product_file(
    product: dict[str, Any],
) -> dict[str, Any]:
    """Verify an individual product's file and contract schema."""

    product_name = product["name"]
    errors: list[str] = []

    data_path_value = product.get("data_path")

    if not data_path_value:
        return {
            "product_name": product_name,
            "success": False,
            "errors": ["No product data path configured."],
        }

    data_path = _resolve_path(data_path_value)

    if not data_path.exists():
        return {
            "product_name": product_name,
            "success": False,
            "path": data_path.as_posix(),
            "errors": ["Product data file does not exist."],
        }

    if not data_path.is_file():
        return {
            "product_name": product_name,
            "success": False,
            "path": data_path.as_posix(),
            "errors": ["Product path is not a file."],
        }

    try:
        parquet_file = pq.ParquetFile(data_path)
        arrow_schema = parquet_file.schema_arrow

        actual_rows = parquet_file.metadata.num_rows
        actual_columns = arrow_schema.names

        if actual_rows <= 0:
            errors.append("Product contains no data rows.")

        if not actual_columns:
            errors.append("Product contains no columns.")

        schema_info = product.get("schema") or {}
        expected_columns = schema_info.get("columns") or []

        expected_names = [
            column["name"] if isinstance(column, dict) else str(column)
            for column in expected_columns
        ]

        missing_columns = [
            name for name in expected_names
            if name not in actual_columns
        ]

        unexpected_columns = [
            name for name in actual_columns
            if name not in expected_names
        ]

        if missing_columns:
            errors.append(
                f"Missing contract columns: {missing_columns}"
            )

        if unexpected_columns:
            errors.append(
                f"Unexpected columns: {unexpected_columns}"
            )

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

            expected_type = _normalize_type(
                column.get("type", "")
            )

            actual_type = _normalize_type(
                actual_fields[column_name].type
            )

            if expected_type and expected_type != actual_type:
                errors.append(
                    f"{column_name}: expected type {expected_type}, "
                    f"found {actual_type}."
                )

            expected_nullable = column.get("nullable")

            if expected_nullable is False:
                null_count = pq.read_table(
                    data_path,
                    columns=[column_name],
                ).column(column_name).null_count

                if null_count > 0:
                    errors.append(
                        f"{column_name}: contract requires non-null values, "
                        f"but found {null_count} null values."
                    )

        expected_rows = schema_info.get("row_count")

        if expected_rows is not None and actual_rows != expected_rows:
            errors.append(
                f"Row count mismatch: expected {expected_rows}, "
                f"found {actual_rows}."
            )

        return {
            "product_name": product_name,
            "success": not errors,
            "path": data_path.as_posix(),
            "row_count": actual_rows,
            "column_count": len(actual_columns),
            "file_size_bytes": data_path.stat().st_size,
            "format": "parquet",
            "errors": errors,
        }

    except Exception as exc:
        return {
            "product_name": product_name,
            "success": False,
            "path": data_path.as_posix(),
            "errors": [
                f"Unable to verify Parquet file: {exc}"
            ],
        }


def verify_all_products(
    publish_report_path: str | Path = DEFAULT_PUBLISH_REPORT,
    output_path: str | Path = DEFAULT_VERIFICATION_REPORT,
    config_path: str | Path | None = None,
) -> dict[str, Any]:
    """Verify the registry, publishing report, and all enabled products."""

    try:
        if config_path is None:
            registry = load_product_registry()
        else:
            registry = load_product_registry(
                config_path=config_path
            )

        registry_result = validate_product_registry(registry)

        if not registry_result["success"]:
            raise ProductVerificationError(
                "Registry validation failed: "
                + "; ".join(registry_result["errors"])
            )

        enabled_products = get_enabled_products(
            registry=registry
        )

        publish_report = _load_json_report(
            publish_report_path
        )

        publishing_result = _verify_published_report(
            publish_report,
            enabled_products,
        )

        product_results = []

        for product in enabled_products:
            logger.info(
                "Verifying product: %s",
                product["name"],
            )

            result = _verify_product_file(product)
            product_results.append(result)

            if result["success"]:
                logger.info(
                    "Product verification passed: %s",
                    product["name"],
                )
            else:
                logger.error(
                    "Product verification failed: %s",
                    product["name"],
                )

        passed_count = sum(
            item["success"] for item in product_results
        )

        failed_count = (
            len(product_results) - passed_count
        )

        overall_success = (
            registry_result["success"]
            and publishing_result["success"]
            and failed_count == 0
        )

        report = {
            "project": "TrafficFlow",
            "report_type": "product_verification",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "overall_status": (
                "passed" if overall_success else "failed"
            ),
            "registry_validation": registry_result,
            "publishing_report_validation": publishing_result,
            "total_products": len(product_results),
            "verified_products": passed_count,
            "failed_products": failed_count,
            "products": product_results,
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

        return report

    except ProductRegistryError as exc:
        raise ProductVerificationError(
            f"Unable to load product registry: {exc}"
        ) from exc


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(levelname)s: %(message)s",
    )

    try:
        result = verify_all_products()

        print("\n========== PRODUCT VERIFICATION REPORT ==========")
        print("Overall status:", result["overall_status"])
        print("Total products:", result["total_products"])
        print("Verified:", result["verified_products"])
        print("Failed:", result["failed_products"])

        print(
            "Registry valid:",
            result["registry_validation"]["success"],
        )

        print(
            "Publishing report valid:",
            result["publishing_report_validation"]["success"],
        )

        for item in result["products"]:
            print(
                f"{item['product_name']} -> "
                f"{'verified' if item['success'] else 'failed'}"
            )

            for error in item["errors"]:
                print("  Error:", error)

        print("Report:", result["report_path"])

    except ProductVerificationError as exc:
        print("Verification error:", exc)
        raise
