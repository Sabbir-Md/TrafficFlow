"""Safely publish enabled TrafficFlow data products to HDFS."""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from src.products.product_registry import (
    PROJECT_ROOT,
    get_enabled_products,
)
from src.storage.storage_manager import StorageManager


HDFS_GOLD_DIRECTORY = "/trafficflow/products/gold"
REPORT_PATH = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "reports"
    / "hdfs_product_publish_report.json"
)
VERIFICATION_DIRECTORY = (
    PROJECT_ROOT / "data" / "processed" / ".hdfs_verification"
)


def calculate_sha256(file_path: Path) -> str:
    """Calculate a file's SHA-256 checksum."""
    digest = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def resolve_local_path(data_path: str | Path) -> Path:
    """Resolve a product path relative to the project root."""
    path = Path(data_path)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return path.resolve()


def publish_product(
    product: dict[str, Any],
    storage: StorageManager,
) -> dict[str, Any]:
    """Publish one product and verify its HDFS copy."""
    product_name = product["name"]
    local_path = resolve_local_path(product["data_path"])
    hdfs_path = f"{HDFS_GOLD_DIRECTORY}/{local_path.name}"

    result: dict[str, Any] = {
        "product": product_name,
        "local_path": str(local_path),
        "hdfs_path": hdfs_path,
        "status": "failed",
    }

    if not local_path.is_file():
        raise FileNotFoundError(
            f"Product file does not exist: {local_path}"
        )

    if product.get("format", "").lower() != "parquet":
        raise ValueError(
            f"Unsupported product format: {product.get('format')}"
        )

    local_checksum = calculate_sha256(local_path)
    result["local_size_bytes"] = local_path.stat().st_size
    result["local_sha256"] = local_checksum

    already_exists = storage.exists(hdfs_path)

    if already_exists:
        result["upload_action"] = "skipped_existing_file"
    else:
        storage.upload_file(
            local_path=local_path,
            hdfs_path=hdfs_path,
            overwrite=False,
        )
        result["upload_action"] = "uploaded"

    if not storage.exists(hdfs_path):
        raise RuntimeError(
            f"HDFS file was not found after upload: {hdfs_path}"
        )

    VERIFICATION_DIRECTORY.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(
        prefix=f"{product_name}_",
        dir=VERIFICATION_DIRECTORY,
    ) as temporary_directory:
        downloaded_path = (
            Path(temporary_directory) / local_path.name
        )

        storage.download_file(
            hdfs_path=hdfs_path,
            local_path=downloaded_path,
        )

        downloaded_checksum = calculate_sha256(downloaded_path)
        result["hdfs_size_bytes"] = downloaded_path.stat().st_size
        result["hdfs_sha256"] = downloaded_checksum

    if downloaded_checksum != local_checksum:
        result["status"] = "checksum_mismatch"
        raise RuntimeError(
            f"SHA-256 mismatch for product '{product_name}'. "
            "The existing HDFS file was left untouched."
        )

    result["status"] = (
        "already_present_verified"
        if already_exists
        else "uploaded_and_verified"
    )

    return result


def main() -> int:
    """Publish all enabled products and write a report."""
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

    products = get_enabled_products()

    report: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "hdfs_directory": HDFS_GOLD_DIRECTORY,
        "total_products": len(products),
        "successful": 0,
        "failed": 0,
        "products": [],
    }

    if not products:
        report["status"] = "failed"
        report["error"] = "No enabled products were found."
        REPORT_PATH.write_text(
            json.dumps(report, indent=2),
            encoding="utf-8",
        )
        print(json.dumps(report, indent=2))
        return 1

    try:
        with StorageManager() as storage:
            storage.create_directory(HDFS_GOLD_DIRECTORY)

            for product in products:
                try:
                    result = publish_product(product, storage)
                except Exception as error:
                    result = {
                        "product": product.get("name", "unknown"),
                        "status": "failed",
                        "error": str(error),
                    }

                report["products"].append(result)

                if result["status"] in {
                    "uploaded_and_verified",
                    "already_present_verified",
                }:
                    report["successful"] += 1
                else:
                    report["failed"] += 1

    except Exception as error:
        report["infrastructure_error"] = str(error)
        report["failed"] += (
            report["total_products"] - report["successful"]
            - report["failed"]
        )

    report["status"] = (
        "passed" if report["failed"] == 0 else "failed"
    )

    REPORT_PATH.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    print(json.dumps(report, indent=2))
    print(f"\nReport saved to: {REPORT_PATH}")

    return 0 if report["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())