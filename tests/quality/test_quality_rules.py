
from pathlib import Path

import pytest

from src.quality.quality_rules import validate_quality_rules


PROJECT_ROOT = Path(__file__).resolve().parents[2]

CONTRACTS_DIR = PROJECT_ROOT / "contracts"
GOLD_DIR = PROJECT_ROOT / "data" / "processed" / "gold"
SILVER_DIR = PROJECT_ROOT / "data" / "processed" / "silver"

REFERENCE_TRAFFIC = SILVER_DIR / "traffic_weather_joined.parquet"


def assert_all_checks_pass(result):
    """Verify that the quality validation completed successfully."""
    assert result["success"] is True
    assert result["failed"] == 0
    assert result["passed"] == result["total_checks"]
    assert result["total_checks"] == len(result["checks"])

    for check in result["checks"]:
        assert check["passed"] is True, (
            f"Quality check failed: {check['check']} - {check['details']}"
        )


def test_traffic_hourly_quality_rules():
    """Validate the traffic_hourly_v1 product against its contract."""
    parquet_path = GOLD_DIR / "traffic_hourly_v1.parquet"
    contract_path = CONTRACTS_DIR / "traffic_hourly_v1.yaml"

    result = validate_quality_rules(
        parquet_path=parquet_path,
        contract_path=contract_path,
        reference_path=REFERENCE_TRAFFIC,
    )

    assert result["product"] == "traffic_hourly_v1"
    assert_all_checks_pass(result)


def test_traffic_features_quality_rules():
    """Validate the traffic_features_v1 product against its contract."""
    parquet_path = GOLD_DIR / "traffic_features_v1.parquet"
    contract_path = CONTRACTS_DIR / "traffic_features_v1.yaml"

    result = validate_quality_rules(
        parquet_path=parquet_path,
        contract_path=contract_path,
        reference_path=REFERENCE_TRAFFIC,
    )

    assert result["product"] == "traffic_features_v1"
    assert_all_checks_pass(result)


def test_road_image_manifest_quality_rules():
    """Validate KITTI image and annotation manifest quality."""
    parquet_path = GOLD_DIR / "road_image_manifest_v1.parquet"
    contract_path = CONTRACTS_DIR / "road_image_manifest_v1.yaml"

    result = validate_quality_rules(
        parquet_path=parquet_path,
        contract_path=contract_path,
        batch_size=250,
    )

    assert result["product"] == "road_image_manifest_v1"
    assert_all_checks_pass(result)


def test_missing_parquet_file_raises_error(tmp_path):
    """A missing product file must raise FileNotFoundError."""
    missing_parquet = tmp_path / "missing.parquet"
    contract_path = CONTRACTS_DIR / "traffic_hourly_v1.yaml"

    with pytest.raises(FileNotFoundError):
        validate_quality_rules(
            parquet_path=missing_parquet,
            contract_path=contract_path,
        )


def test_missing_contract_file_raises_error(tmp_path):
    """A missing contract file must raise FileNotFoundError."""
    parquet_path = GOLD_DIR / "traffic_hourly_v1.parquet"
    missing_contract = tmp_path / "missing.yaml"

    with pytest.raises(FileNotFoundError):
        validate_quality_rules(
            parquet_path=parquet_path,
            contract_path=missing_contract,
        )


def test_invalid_batch_size_raises_error():
    """A zero batch size must be rejected."""
    with pytest.raises(ValueError):
        validate_quality_rules(
            parquet_path=GOLD_DIR / "traffic_hourly_v1.parquet",
            contract_path=CONTRACTS_DIR / "traffic_hourly_v1.yaml",
            reference_path=REFERENCE_TRAFFIC,
            batch_size=0,
        )
