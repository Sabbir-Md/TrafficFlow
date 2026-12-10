
import pandas as pd
import pytest

from src.batch.generate_features import generate_features


def create_input_file(path):
    df = pd.DataFrame({
        "date_time": pd.to_datetime([
            "2024-01-01 08:00:00",
            "2024-01-06 17:00:00",
            "2024-01-07 12:00:00",
        ]),
        "traffic_volume": [1500, 3500, 5500],
        "temperature_c": [10.0, 15.0, 20.0],
    })

    df.to_parquet(path, index=False)


def test_generate_features(tmp_path):
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    create_input_file(input_path)

    summary = generate_features(
        input_path,
        output_path,
    )

    result = pd.read_parquet(output_path)

    assert len(result) == 3
    assert summary["input_rows"] == 3
    assert summary["output_rows"] == 3

    assert "hour" in result.columns
    assert "day_of_week" in result.columns
    assert "is_weekend" in result.columns
    assert "is_rush_hour" in result.columns
    assert "traffic_level" in result.columns

    assert result["traffic_level"].astype(str).tolist() == [
        "low",
        "medium",
        "high",
    ]


def test_temporal_features(tmp_path):
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    create_input_file(input_path)

    generate_features(input_path, output_path)

    result = pd.read_parquet(output_path)

    assert result["hour"].tolist() == [8, 17, 12]
    assert result["day_of_week"].tolist() == [0, 5, 6]
    assert result["is_weekend"].tolist() == [
        False,
        True,
        True,
    ]
    assert result["is_rush_hour"].tolist() == [
        True,
        True,
        False,
    ]


def test_missing_required_column(tmp_path):
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    pd.DataFrame({
        "date_time": pd.to_datetime(["2024-01-01"])
    }).to_parquet(input_path, index=False)

    with pytest.raises(ValueError, match="Missing required columns"):
        generate_features(input_path, output_path)


def test_negative_traffic_volume(tmp_path):
    input_path = tmp_path / "input.parquet"
    output_path = tmp_path / "output.parquet"

    pd.DataFrame({
        "date_time": pd.to_datetime(["2024-01-01"]),
        "traffic_volume": [-100],
    }).to_parquet(input_path, index=False)

    with pytest.raises(ValueError, match="Traffic volume"):
        generate_features(input_path, output_path)
