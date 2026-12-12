
import pandas as pd
import pyarrow.parquet as pq
import pytest

from src.batch.clean_taxi import clean_taxi


def create_sample_taxi_data():
    """Create sample taxi records for testing."""
    return pd.DataFrame({
        "VendorID": [2, 1, 2, 1, 2, 1],
        "tpep_pickup_datetime": pd.to_datetime([
            "2024-01-01 10:00:00",
            "2024-01-01 10:10:00",
            "2024-01-01 10:20:00",
            "2024-01-01 10:30:00",
            "2024-01-01 10:40:00",
            "2024-01-01 10:50:00",
        ]),
        "tpep_dropoff_datetime": pd.to_datetime([
            "2024-01-01 10:15:00",
            "2024-01-01 10:25:00",
            "2024-01-01 10:20:00",
            "2024-01-01 23:00:00",
            "2024-01-01 10:55:00",
            "2024-01-01 11:00:00",
        ]),
        "passenger_count": [1, 0, 1, 2, None, 3],
        "trip_distance": [2.5, 0.0, 1.0, 5.0, 120.0, 3.0],
        "RatecodeID": [1, 1, 1, 1, 1, 1],
        "store_and_fwd_flag": ["N"] * 6,
        "PULocationID": [186, 140, 236, 79, 211, 148],
        "DOLocationID": [79, 236, 79, 211, 148, 113],
        "payment_type": [1, 1, 2, 1, 1, 2],
        "fare_amount": [15.0, 10.0, 5.0, 20.0, -12.0, 18.0],
        "extra": [1.0] * 6,
        "mta_tax": [0.5] * 6,
        "tip_amount": [3.0, 2.0, 0.0, 4.0, -2.0, 3.0],
        "tolls_amount": [0.0] * 6,
        "improvement_surcharge": [1.0] * 6,
        "total_amount": [20.5, 16.0, 6.5, 27.5, -13.0, 25.0],
        "congestion_surcharge": [2.5] * 6,
        "Airport_fee": [0.0] * 6,
    })


def test_clean_taxi_records(tmp_path):
    """Verify cleaning, filtering, and quality flags."""
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    create_sample_taxi_data().to_parquet(
        input_path,
        index=False,
    )

    summary = clean_taxi(input_path, output_path)

    result = pd.read_parquet(output_path)

    assert summary["input_rows"] == 6
    assert summary["output_rows"] == 4
    assert summary["nonpositive_duration_removed"] == 1
    assert summary["long_duration_removed"] == 1
    assert summary["rows_removed"] == 2
    assert output_path.exists()

    assert "trip_duration_minutes" in result.columns
    assert result["trip_duration_minutes"].gt(0).all()
    assert result["trip_duration_minutes"].le(720).all()

    # Zero and missing passenger counts become null.
    assert result["passenger_count"].isna().sum() == 2

    # Zero and extreme distances are retained and flagged.
    assert result["is_zero_distance"].sum() == 1
    assert result["is_extreme_distance"].sum() == 1

    # Negative financial values are preserved.
    negative_fare = result[result["has_negative_fare"]]
    assert len(negative_fare) == 1
    assert negative_fare.iloc[0]["fare_amount"] == -12.0
    assert negative_fare.iloc[0]["total_amount"] == -13.0
    assert negative_fare.iloc[0]["has_negative_tip"]


def test_missing_required_column_raises_error(tmp_path):
    input_path = tmp_path / "input.parquet"

    pd.DataFrame({
        "tpep_pickup_datetime": [
            "2024-01-01 10:00:00"
        ]
    }).to_parquet(input_path, index=False)

    with pytest.raises(
        ValueError,
        match="Missing required columns",
    ):
        clean_taxi(input_path, tmp_path / "output.parquet")


def test_missing_input_file_raises_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        clean_taxi(
            tmp_path / "missing.parquet",
            tmp_path / "output.parquet",
        )


def test_invalid_timestamps_are_removed(tmp_path):
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    df = create_sample_taxi_data().iloc[[0, 1]].copy()
    df.loc[df.index[0], "tpep_pickup_datetime"] = pd.NaT

    df.to_parquet(input_path, index=False)

    summary = clean_taxi(input_path, output_path)

    assert summary["invalid_timestamps_removed"] == 1
    assert summary["output_rows"] == 1


def test_invalid_negative_distance_is_removed(tmp_path):
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    df = create_sample_taxi_data().iloc[[0, 1]].copy()
    df.loc[df.index[0], "trip_distance"] = -5.0

    df.to_parquet(input_path, index=False)

    summary = clean_taxi(input_path, output_path)
    result = pd.read_parquet(output_path)

    assert summary["invalid_distance_removed"] == 1
    assert len(result) == 1
    assert (result["trip_distance"] >= 0).all()


def test_output_is_written_as_parquet(tmp_path):
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "nested" / "output.parquet"

    create_sample_taxi_data().to_parquet(
        input_path,
        index=False,
    )

    clean_taxi(input_path, output_path)

    parquet_file = pq.ParquetFile(output_path)

    assert parquet_file.metadata.num_rows == 4
