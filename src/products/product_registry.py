
"""Centralized data product registry for TrafficFlow."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "configs" / "quality_rules.yaml"


class ProductRegistryError(ValueError):
    """Raised when product registry configuration is invalid."""


def _resolve_path(value: str | Path | None) -> Path | None:
    """Resolve a configured path relative to the project root."""
    if value is None:
        return None

    path = Path(value)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return path.resolve()


def _display_path(value: str | Path | None) -> str | None:
    """Return a portable path representation for registry metadata."""
    if value is None:
        return None

    return Path(value).as_posix()


def _load_yaml(path: Path) -> dict[str, Any]:
    """Load a YAML file and ensure its root is a mapping."""
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")

    with path.open("r", encoding="utf-8-sig") as file:
        content = yaml.safe_load(file)

    if not isinstance(content, dict):
        raise ProductRegistryError(
            f"YAML file must contain a mapping: {path}"
        )

    return content


def _load_product_contract(
    product_name: str,
    contract_path: Path,
    enabled: bool,
) -> dict[str, Any] | None:
    """Load a product contract and validate its metadata.

    Disabled products may have incomplete contracts because they
    can represent products planned for future development.
    """
    if not contract_path.is_file() or contract_path.stat().st_size == 0:
        if enabled:
            raise ProductRegistryError(
                f"Enabled product '{product_name}' has a missing "
                f"or empty contract: {contract_path}"
            )
        return None

    try:
        contract = _load_yaml(contract_path)
    except (ValueError, yaml.YAMLError, OSError) as exc:
        if enabled:
            raise ProductRegistryError(
                f"Unable to load contract for '{product_name}': {exc}"
            ) from exc
        return None

    metadata = contract.get("product")

    if not isinstance(metadata, dict):
        if enabled:
            raise ProductRegistryError(
                f"Contract for '{product_name}' must contain "
                "a product mapping."
            )
        return None

    contract_name = metadata.get("name")

    if contract_name != product_name:
        if enabled:
            raise ProductRegistryError(
                f"Product name mismatch: configuration specifies "
                f"'{product_name}', but contract specifies "
                f"'{contract_name}'."
            )
        return None

    schema = contract.get("schema")

    if not isinstance(schema, dict):
        if enabled:
            raise ProductRegistryError(
                f"Contract for '{product_name}' must contain "
                "a schema mapping."
            )
        return None

    return contract


def load_product_registry(
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    include_disabled: bool = True,
) -> dict[str, Any]:
    """Discover configured products and build the registry.

    The centralized quality configuration controls product enablement
    and storage paths. Product contracts provide product metadata,
    schemas, and contract-level quality rules.

    Args:
        config_path: Path to quality_rules.yaml.
        include_disabled: Whether to include disabled products.

    Returns:
        A dictionary containing project metadata and registered products.
    """
    config_path = Path(config_path)

    if not config_path.is_absolute():
        config_path = PROJECT_ROOT / config_path

    config = _load_yaml(config_path)

    project_config = config.get("project", {})
    product_configs = config.get("products")

    if not isinstance(product_configs, dict):
        raise ProductRegistryError(
            "Configuration must contain a products mapping."
        )

    products: dict[str, Any] = {}

    for product_name, settings in product_configs.items():
        if not isinstance(settings, dict):
            raise ProductRegistryError(
                f"Configuration for '{product_name}' must be a mapping."
            )

        enabled = settings.get("enabled", True)

        if not isinstance(enabled, bool):
            raise ProductRegistryError(
                f"'enabled' must be a boolean for '{product_name}'."
            )

        if not enabled and not include_disabled:
            continue

        if not settings.get("contract") or not settings.get("data_path"):
            raise ProductRegistryError(
                f"Product '{product_name}' requires contract "
                "and data_path settings."
            )

        contract_relative = settings["contract"]
        data_relative = settings["data_path"]
        reference_relative = settings.get("reference_path")

        contract_path = _resolve_path(contract_relative)

        contract = _load_product_contract(
            product_name=product_name,
            contract_path=contract_path,
            enabled=enabled,
        )

        if contract is None:
            metadata = {}
            schema = None
            contract_rules = {}
        else:
            metadata = contract["product"]
            schema = contract["schema"]
            contract_rules = contract.get("quality_rules", {})

            if not isinstance(contract_rules, dict):
                raise ProductRegistryError(
                    f"Contract quality_rules for '{product_name}' "
                    "must be a mapping."
                )

        config_rules = settings.get("rules", {})

        if not isinstance(config_rules, dict):
            raise ProductRegistryError(
                f"Configured rules for '{product_name}' "
                "must be a mapping."
            )

        products[product_name] = {
            "name": product_name,
            "version": metadata.get("version"),
            "layer": metadata.get("layer"),
            "format": metadata.get("format"),
            "description": metadata.get("description"),
            "enabled": enabled,
            "status": "registered" if enabled else "disabled",
            "contract_available": contract is not None,
            "contract_path": _display_path(contract_relative),
            "data_path": _display_path(data_relative),
            "reference_path": _display_path(reference_relative),
            "schema": schema,
            "quality_rules": contract_rules,
            "configured_rules": config_rules,
        }

    return {
        "registry_version": "1.0",
        "project": {
            "name": project_config.get("name", "TrafficFlow"),
            "version": project_config.get("version", "1.0"),
        },
        "created_at": datetime.now(timezone.utc).isoformat(
            timespec="seconds"
        ),
        "total_products": len(products),
        "enabled_products": sum(
            1 for product in products.values()
            if product["enabled"]
        ),
        "disabled_products": sum(
            1 for product in products.values()
            if not product["enabled"]
        ),
        "products": products,
    }


def list_products(
    registry: dict[str, Any] | None = None,
    enabled_only: bool = False,
    config_path: str | Path = DEFAULT_CONFIG_PATH,
) -> list[dict[str, Any]]:
    """Return registered products as a list."""
    if registry is None:
        registry = load_product_registry(config_path)

    products = registry.get("products")

    if not isinstance(products, dict):
        raise ProductRegistryError(
            "Registry must contain a products mapping."
        )

    result = []

    for product in products.values():
        if enabled_only and not product.get("enabled", False):
            continue

        result.append(product)

    return result


def get_product(
    product_name: str,
    registry: dict[str, Any] | None = None,
    config_path: str | Path = DEFAULT_CONFIG_PATH,
) -> dict[str, Any]:
    """Retrieve one product by its registered name."""
    if registry is None:
        registry = load_product_registry(config_path)

    products = registry.get("products", {})

    if product_name not in products:
        raise KeyError(
            f"Product '{product_name}' is not registered."
        )

    return products[product_name]


def get_enabled_products(
    registry: dict[str, Any] | None = None,
    config_path: str | Path = DEFAULT_CONFIG_PATH,
) -> list[dict[str, Any]]:
    """Return only products enabled for publication."""
    return list_products(
        registry=registry,
        enabled_only=True,
        config_path=config_path,
    )


def save_product_registry(
    output_path: str | Path,
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    include_disabled: bool = True,
) -> dict[str, Any]:
    """Save a registry snapshot as a JSON file."""
    registry = load_product_registry(
        config_path=config_path,
        include_disabled=include_disabled,
    )

    output_path = Path(output_path)

    if not output_path.is_absolute():
        output_path = PROJECT_ROOT / output_path

    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8") as file:
        json.dump(
            registry,
            file,
            indent=4,
            ensure_ascii=False,
        )
        file.write("\n")

    return registry


def validate_product_registry(
    registry: dict[str, Any],
) -> dict[str, Any]:
    """Perform structural checks on a registry snapshot."""
    errors: list[str] = []
    products = registry.get("products")

    if not isinstance(products, dict):
        errors.append("Registry must contain a products mapping.")
        products = {}

    for product_name, product in products.items():
        if not isinstance(product, dict):
            errors.append(
                f"Product '{product_name}' must be a mapping."
            )
            continue

        if product.get("name") != product_name:
            errors.append(
                f"Product key/name mismatch for '{product_name}'."
            )

        if not product.get("contract_path"):
            errors.append(
                f"Product '{product_name}' has no contract path."
            )

        if not product.get("data_path"):
            errors.append(
                f"Product '{product_name}' has no data path."
            )

        if product.get("enabled"):
            if not product.get("contract_available"):
                errors.append(
                    f"Enabled product '{product_name}' "
                    "has no available contract."
                )

            if not isinstance(product.get("schema"), dict):
                errors.append(
                    f"Enabled product '{product_name}' "
                    "has no valid schema."
                )

    return {
        "success": len(errors) == 0,
        "total_products": len(products),
        "enabled_products": sum(
            1 for product in products.values()
            if isinstance(product, dict)
            and product.get("enabled")
        ),
        "errors": errors,
    }
