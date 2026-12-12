
import numpy as np
import pandas as pd
import pytest

from src.batch.aggregate_traffic import aggregate_traffic


def create_sample_data():
    """Create sample traffic and weather observations."""
    return pd.DataFrame({
        "date_time": [
            "2012-10-01 10:00:00",
            "2012-10-01 10:00:00",
            "2012-10-01 10:00:00",
            "2012-10-01 11:00:00",
        ],
        "traffic_volume": [100, 200, 300, 400],
        "temp": [10.0, 12.0, 14.0, 20.0],
        "rain_1h": [0.0, 2.0, 1.0, 0.0],
        "weather_main": [
            "Clear", "Clear", "Rain", "Clouds"
        ],
        "holiday": [None, None, None, "Labor Day"],
    })


def test_hourly_traffic_aggregation(tmp_path):
    """Verify traffic metrics and weather aggregation."""
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    create_sample_data().to_parquet(input_path, index=False)

    summary = aggregate_traffic(input_path, output_path)

    result = pd.read_parquet(output_path)

    assert summary["input_rows"] == 4
    assert summary["output_rows"] == 2
    assert summary["rows_aggregated"] == 2
    assert summary["output_columns"] == 10
    assert output_path.exists()

    first_hour = result.iloc[0]

    assert first_hour["total_traffic_volume"] == 600
    assert first_hour["avg_traffic_volume"] == 200
    assert first_hour["min_traffic_volume"] == 100
    assert first_hour["max_traffic_volume"] == 300
    assert first_hour["record_count"] == 3

    assert first_hour["avg_temp"] == 12.0
    assert first_hour["avg_rain_1h"] == 1.0
    assert first_hour["weather_main"] == "Clear"

    assert result.iloc[1]["total_traffic_volume"] == 400
    assert result["date_time"].is_monotonic_increasing
    assert not result["date_time"].duplicated().any()


def test_invalid_timestamp_raises_error(tmp_path):
    input_path = tmp_path / "input.parquet"

    df = create_sample_data()
    df.loc[0, "date_time"] = "invalid-date"
    df.to_parquet(input_path, index=False)

    with pytest.raises(ValueError, match="invalid timestamps"):
        aggregate_traffic(input_path, tmp_path / "output.parquet")


def test_missing_required_column_raises_error(tmp_path):
    input_path = tmp_path / "input.parquet"

    pd.DataFrame({
        "date_time": ["2012-10-01 10:00:00"]
    }).to_parquet(input_path, index=False)

    with pytest.raises(ValueError, match="Missing required columns"):
        aggregate_traffic(input_path, tmp_path / "output.parquet")


def test_empty_input_raises_error(tmp_path):
    input_path = tmp_path / "input.parquet"

    pd.DataFrame({
        "date_time": pd.Series(dtype="datetime64[ns]"),
        "traffic_volume": pd.Series(dtype="int64"),
    }).to_parquet(input_path, index=False)

    with pytest.raises(ValueError, match="Input dataset is empty"):
        aggregate_traffic(input_path, tmp_path / "output.parquet")

@pytest.mark.parametrize(
    "invalid_volume",
    [-10, 1.5, np.inf, "invalid"],
)
def test_invalid_traffic_volume_raises_error(
    tmp_path, invalid_volume
):
    input_path = tmp_path / "input.parquet"

    df = create_sample_data()
    df["traffic_volume"] = df["traffic_volume"].astype(str)
    df.loc[0, "traffic_volume"] = str(invalid_volume)

    df.to_parquet(input_path, index=False)

    with pytest.raises(ValueError):
        aggregate_traffic(input_path, tmp_path / "output.parquet")