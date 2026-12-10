
import pandas as pd
import pytest

from src.batch.join_traffic_weather import join_traffic_weather


def create_test_data(tmp_path):
    traffic = pd.DataFrame({
        "date_time": pd.to_datetime([
            "2018-01-01 10:00:00",
            "2018-01-01 10:00:00",
            "2018-01-01 11:00:00",
        ]),
        "traffic_volume": [1000, 1200, 1500],
        "temp": [20.0, 20.0, 21.0],
    })

    weather = pd.DataFrame({
        "time": pd.to_datetime([
            "2018-01-01 10:00:00",
            "2018-01-01 11:00:00",
        ]),
        "temperature_c": [15.0, 16.0],
        "relative_humidity_pct": [60, 65],
        "precipitation_mm": [0.0, 0.2],
        "rain_mm": [0.0, 0.2],
        "snowfall_cm": [0.0, 0.0],
        "cloud_cover_pct": [20, 30],
        "wind_speed_kmh": [10.0, 12.0],
        "weather_code": [1, 2],
    })

    traffic_path = tmp_path / "traffic.parquet"
    weather_path = tmp_path / "weather.parquet"
    output_path = tmp_path / "joined.parquet"

    traffic.to_parquet(traffic_path, index=False)
    weather.to_parquet(weather_path, index=False)

    return traffic_path, weather_path, output_path


def test_join_preserves_traffic_rows_and_adds_weather(tmp_path):
    traffic_path, weather_path, output_path = create_test_data(
        tmp_path
    )

    summary = join_traffic_weather(
        traffic_path,
        weather_path,
        output_path,
    )

    result = pd.read_parquet(output_path)

    assert len(result) == 3
    assert summary["output_rows"] == 3
    assert summary["matched_rows"] == 3
    assert summary["unmatched_rows"] == 0

    # Both traffic records at 10:00 must be preserved.
    assert (result["date_time"] == pd.Timestamp(
        "2018-01-01 10:00:00"
    )).sum() == 2

    assert "temperature_c" in result.columns
    assert "time" not in result.columns


def test_join_keeps_unmatched_traffic_rows(tmp_path):
    traffic_path, weather_path, output_path = create_test_data(
        tmp_path
    )

    traffic = pd.read_parquet(traffic_path)
    traffic.loc[2, "date_time"] = pd.Timestamp(
        "2018-01-01 12:00:00"
    )
    traffic.to_parquet(traffic_path, index=False)

    summary = join_traffic_weather(
        traffic_path,
        weather_path,
        output_path,
    )

    result = pd.read_parquet(output_path)

    assert len(result) == 3
    assert summary["matched_rows"] == 2
    assert summary["unmatched_rows"] == 1

    unmatched = result[
        result["date_time"] == pd.Timestamp("2018-01-01 12:00:00")
    ]

    assert len(unmatched) == 1
    assert pd.isna(unmatched.iloc[0]["temperature_c"])


def test_join_rejects_duplicate_weather_timestamps(tmp_path):
    traffic_path, weather_path, output_path = create_test_data(
        tmp_path
    )

    weather = pd.read_parquet(weather_path)
    weather = pd.concat(
        [weather, weather.iloc[[0]]],
        ignore_index=True,
    )
    weather.to_parquet(weather_path, index=False)

    with pytest.raises(ValueError, match="duplicate timestamps"):
        join_traffic_weather(
            traffic_path,
            weather_path,
            output_path,
        )
