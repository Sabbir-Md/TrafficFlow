
import json

import pytest

from src.quality.quality_report import (
    DEFAULT_PRODUCTS,
    generate_quality_report,
)


def test_generate_quality_report_for_all_products(tmp_path):
    """All completed products should pass schema and quality validation."""
    output_path = tmp_path / "quality_report.json"

    report = generate_quality_report(
        output_path=output_path,
    )

    assert report["project"] == "TrafficFlow"
    assert report["overall_status"] == "passed"
    assert report["total_products"] == 3
    assert report["products_passed"] == 3
    assert report["products_failed"] == 0

    assert report["total_checks"] > 0
    assert report["passed_checks"] == report["total_checks"]
    assert report["failed_checks"] == 0

    assert output_path.is_file()

    saved_report = json.loads(
        output_path.read_text(encoding="utf-8")
    )

    assert saved_report["overall_status"] == "passed"
    assert saved_report["total_products"] == 3


@pytest.mark.parametrize(
    "product_name",
    [
        "traffic_hourly_v1",
        "traffic_features_v1",
        "road_image_manifest_v1",
    ],
)
def test_each_product_passes_individually(product_name):
    """Each product should pass when validated independently."""
    report = generate_quality_report(
        products={
            product_name: DEFAULT_PRODUCTS[product_name]
        }
    )

    assert report["overall_status"] == "passed"
    assert report["products_passed"] == 1
    assert report["products_failed"] == 0

    product_result = report["products"][product_name]

    assert product_result["status"] == "passed"
    assert product_result["failed_checks"] == 0


def test_empty_products_raises_error():
    """An empty product configuration must be rejected."""
    with pytest.raises(ValueError):
        generate_quality_report(products={})


def test_invalid_product_configuration_is_reported():
    """Invalid product configuration should produce a failed report."""
    report = generate_quality_report(
        products={
            "invalid_product": {}
        }
    )

    assert report["overall_status"] == "failed"
    assert report["products_failed"] == 1
    assert report["products_passed"] == 0

    result = report["products"]["invalid_product"]

    assert result["status"] == "failed"
    assert len(result["errors"]) > 0


def test_report_contains_product_validation_details():
    """The report should retain schema and quality validation results."""
    report = generate_quality_report(
        products={
            "traffic_hourly_v1": DEFAULT_PRODUCTS[
                "traffic_hourly_v1"
            ]
        }
    )

    product = report["products"]["traffic_hourly_v1"]

    assert product["schema_validation"]["success"] is True
    assert product["quality_validation"]["success"] is True

    assert len(product["checks"]) > 0
    assert product["total_checks"] == len(product["checks"])

    assert all(
        check["passed"] is True
        for check in product["checks"]
    )
