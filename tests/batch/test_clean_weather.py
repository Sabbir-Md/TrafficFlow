
import pandas as pd
import pytest

from src.batch.clean_weather import clean_weather


HEADER = (
    "time,temperature_2m (°C),relative_humidity_2m (%),"
    "precipitation (mm),rain (mm),snowfall (cm),"
    "cloud_cover (%),wind_speed_10m (km/h),weather_code (wmo code)\n"
)


def write_weather_file(path, rows):
    content = (
        "latitude,longitude,elevation,utc_offset_seconds,"
        "timezone,timezone_abbreviation\n"
        "44.956062,-93.06976,241.0,-21600,America/Chicago,GMT-6\n"
        "\n"
        + HEADER
        + "\n".join(rows)
        + "\n"
    )
    path.write_text(content, encoding="utf-8")


def test_clean_weather_combines_and_cleans(tmp_path):
    input_dir = tmp_path / "samples"
    input_dir.mkdir()

    write_weather_file(
        input_dir / "weather_2017.csv",
        [
            "2017-01-01T00:00,-3.8,60,0,0,0,0,18.8,0",
            "2017-01-01T01:00,-3.7,63,0,0,0,12,14.9,0",
            "2017-01-01T01:00,-3.7,63,0,0,0,12,14.9,0",
            "invalid-date,-3.7,63,0,0,0,12,14.9,0",
        ],
    )

    output_path = tmp_path / "processed" / "weather.parquet"

    summary = clean_weather(input_dir, output_path)

    result = pd.read_parquet(output_path)

    assert len(result) == 2
    assert result["time"].is_monotonic_increasing
    assert result["time"].is_unique
    assert summary["duplicates_removed"] == 1
    assert summary["invalid_rows_removed"] == 1
    assert summary["output_rows"] == 2
    assert "temperature_c" in result.columns
    assert "temperature_2m (°C)" not in result.columns


def test_missing_required_column(tmp_path):
    input_dir = tmp_path / "samples"
    input_dir.mkdir()

    path = input_dir / "weather_2017.csv"

    path.write_text(
        "latitude,longitude,elevation,utc_offset_seconds,"
        "timezone,timezone_abbreviation\n"
        "44.956062,-93.06976,241,-21600,America/Chicago,GMT-6\n"
        "\n"
        "time,temperature_2m (°C)\n"
        "2017-01-01T00:00,-3.8\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="missing columns"):
        clean_weather(input_dir, tmp_path / "weather.parquet")


def test_invalid_weather_values_are_removed(tmp_path):
    input_dir = tmp_path / "samples"
    input_dir.mkdir()

    write_weather_file(
        input_dir / "weather_2017.csv",
        [
            "2017-01-01T00:00,-3.8,60,0,0,0,0,18.8,0",
            "2017-01-01T01:00,-3.7,105,0,0,0,12,14.9,0",
            "2017-01-01T02:00,-3.7,63,-1,0,0,12,14.9,0",
        ],
    )

    output_path = tmp_path / "weather.parquet"
    summary = clean_weather(input_dir, output_path)

    result = pd.read_parquet(output_path)

    assert len(result) == 1
    assert summary["invalid_rows_removed"] == 2
