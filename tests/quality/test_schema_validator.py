from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.quality.schema_validator import validate_parquet_schema


ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    "product",
    [
        "traffic_hourly_v1",
        "traffic_features_v1",
        "road_image_manifest_v1",
    ],
)
def test_existing_product_schema_matches_contract(product):
    contract = ROOT / "contracts" / f"{product}.yaml"

    with contract.open("r", encoding="utf-8-sig") as file:
        import yaml
        contract_data = yaml.safe_load(file)

    parquet = ROOT / contract_data["product"]["path"]

    result = validate_parquet_schema(parquet, contract)

    assert result["success"], result["checks"]
    assert result["failed"] == 0


def test_missing_parquet_file_raises_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="Parquet file not found"):
        validate_parquet_schema(
            tmp_path / "missing.parquet",
            ROOT / "contracts" / "road_image_manifest_v1.yaml",
        )


def test_missing_contract_raises_error(tmp_path):
    parquet = tmp_path / "sample.parquet"
    pq.write_table(
        pa.table({"image_id": ["000001"]}),
        parquet,
    )

    with pytest.raises(FileNotFoundError, match="Contract not found"):
        validate_parquet_schema(
            parquet,
            tmp_path / "missing.yaml",
        )
