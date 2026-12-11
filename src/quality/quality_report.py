
"""Generate consolidated data quality reports for TrafficFlow."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from src.quality.quality_rules import validate_quality_rules
from src.quality.schema_validator import validate_parquet_schema


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_CONFIG_PATH = PROJECT_ROOT / "configs" / "quality_rules.yaml"


def _load_quality_config(config_path: str | Path) -> dict:
    """Load and validate the centralized quality configuration."""
    config_path = Path(config_path)

    if not config_path.is_file():
        raise FileNotFoundError(
            f"Quality configuration not found: {config_path}"
        )

    with config_path.open("r", encoding="utf-8-sig") as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict):
        raise ValueError("Quality configuration must be a YAML mapping.")

    if not isinstance(config.get("products"), dict):
        raise ValueError("Configuration must contain a products mapping.")

    return config


def _resolve_path(value: str | Path | None) -> Path | None:
    """Resolve a configured path relative to the project root."""
    if value is None:
        return None

    path = Path(value)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return path


def _get_enabled_products(config: dict) -> dict:
    """Build product configurations from enabled YAML entries."""
    products = {}

    for product_name, settings in config["products"].items():
        if not isinstance(settings, dict):
            raise ValueError(
                f"Configuration for {product_name} must be a mapping."
            )

        if not settings.get("enabled", True):
            continue

        if "data_path" not in settings or "contract" not in settings:
            raise ValueError(
                f"{product_name} requires data_path and contract."
            )

        products[product_name] = {
            "parquet": _resolve_path(settings["data_path"]),
            "contract": _resolve_path(settings["contract"]),
            "reference": _resolve_path(
                settings.get("reference_path")
            ),
        }

    return products


def _normalize_result(result: Any) -> dict:
    """Convert validator results into dictionaries."""
    if isinstance(result, dict):
        return result

    if hasattr(result, "to_dict"):
        return result.to_dict()

    if hasattr(result, "__dict__"):
        return vars(result)

    raise TypeError(
        f"Unsupported validator result type: {type(result).__name__}"
    )


def _extract_checks(result: dict, validation_type: str) -> list[dict]:
    """Extract individual validation checks."""
    normalized = []

    for index, check in enumerate(result.get("checks", [])):
        if isinstance(check, dict):
            item = check.copy()
        else:
            item = {"details": str(check)}

        item.setdefault(
            "check",
            f"{validation_type}_check_{index + 1}",
        )

        item["validation_type"] = validation_type
        item["passed"] = bool(item.get("passed", False))

        normalized.append(item)

    return normalized


def generate_quality_report(
    products: dict | None = None,
    output_path: str | Path | None = None,
    config_path: str | Path = DEFAULT_CONFIG_PATH,
) -> dict:
    """
    Generate a consolidated quality report.

    Parameters
    ----------
    products:
        Optional custom product configurations. When omitted,
        enabled products are loaded from the YAML configuration.

    output_path:
        Optional JSON report destination.

    config_path:
        Centralized quality configuration file.

    Returns
    -------
    dict
        Consolidated validation report.
    """
    config = _load_quality_config(config_path)

    settings = config.get("settings", {})
    if not isinstance(settings, dict):
        raise ValueError("Configuration settings must be a mapping.")

    batch_size = settings.get("batch_size", 2048)

    if not isinstance(batch_size, int) or isinstance(batch_size, bool):
        raise ValueError("batch_size must be a positive integer.")

    if batch_size <= 0:
        raise ValueError("batch_size must be a positive integer.")

    product_configs = (
        products if products is not None
        else _get_enabled_products(config)
    )

    if not isinstance(product_configs, dict) or not product_configs:
        raise ValueError("products must be a non-empty dictionary.")

    report = {
        "project": config.get("project", {}).get(
            "name", "TrafficFlow"
        ),
        "report_generated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "overall_status": "passed",
        "total_products": len(product_configs),
        "products_passed": 0,
        "products_failed": 0,
        "total_checks": 0,
        "passed_checks": 0,
        "failed_checks": 0,
        "products": {},
    }

    for product_name, product_config in product_configs.items():
        result = {
            "product": product_name,
            "status": "passed",
            "schema_validation": {},
            "quality_validation": {},
            "checks": [],
            "total_checks": 0,
            "passed_checks": 0,
            "failed_checks": 0,
            "errors": [],
        }

        try:
            if not isinstance(product_config, dict):
                raise TypeError(
                    f"Configuration for {product_name} "
                    "must be a dictionary."
                )

            if (
                "parquet" not in product_config
                or "contract" not in product_config
            ):
                raise ValueError(
                    f"{product_name} requires parquet and contract paths."
                )

            parquet_path = Path(product_config["parquet"])
            contract_path = Path(product_config["contract"])

            reference_value = product_config.get("reference")
            reference_path = (
                Path(reference_value)
                if reference_value is not None
                else None
            )

            schema_result = _normalize_result(
                validate_parquet_schema(
                    parquet_path=parquet_path,
                    contract_path=contract_path,
                )
            )

            quality_result = _normalize_result(
                validate_quality_rules(
                    parquet_path=parquet_path,
                    contract_path=contract_path,
                    reference_path=reference_path,
                    batch_size=batch_size,
                )
            )

            result["schema_validation"] = schema_result
            result["quality_validation"] = quality_result

            result["checks"].extend(
                _extract_checks(schema_result, "schema")
            )
            result["checks"].extend(
                _extract_checks(quality_result, "quality")
            )

            result["total_checks"] = len(result["checks"])

            result["passed_checks"] = sum(
                check["passed"] for check in result["checks"]
            )

            result["failed_checks"] = (
                result["total_checks"] - result["passed_checks"]
            )

            if (
                not schema_result.get("success", False)
                or not quality_result.get("success", False)
                or result["failed_checks"] > 0
            ):
                result["status"] = "failed"

        except Exception as exc:
            result["status"] = "failed"
            result["errors"].append(
                f"{type(exc).__name__}: {exc}"
            )

        if result["status"] == "passed":
            report["products_passed"] += 1
        else:
            report["products_failed"] += 1
            report["overall_status"] = "failed"

        report["total_checks"] += result["total_checks"]
        report["passed_checks"] += result["passed_checks"]
        report["failed_checks"] += result["failed_checks"]

        report["products"][product_name] = result

    if output_path is not None:
        destination = Path(output_path)

        if not destination.is_absolute():
            destination = PROJECT_ROOT / destination

        destination.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        with destination.open("w", encoding="utf-8") as file:
            json.dump(
                report,
                file,
                indent=4,
                ensure_ascii=False,
                default=str,
            )

    return report


# Backward-compatible product configuration for existing tests/imports.
DEFAULT_PRODUCTS = _get_enabled_products(
    _load_quality_config(DEFAULT_CONFIG_PATH)
)
