
import pandas as pd

from src.batch.clean_traffic import clean_traffic


def create_sample_dataset(path):
    df = pd.DataFrame({
        "holiday": [None, None, "Columbus Day", None],
        "temp": [288.28, 289.36, 290.13, 291.14],
        "rain_1h": [0.0, 0.0, 0.0, 0.0],
        "snow_1h": [0.0, 0.0, 0.0, 0.0],
        "clouds_all": [40, 75, 90, 50],
        "weather_main": [
            "Clouds", "Clouds", "Rain", "Clear"
        ],
        "weather_description": [
            "scattered clouds",
            "broken clouds",
            "light rain",
            "clear sky",
        ],
        "date_time": [
            "2012-10-02 09:00:00",
            "2012-10-02 10:00:00",
            "2012-10-02 11:00:00",
            "invalid-date",
        ],
        "traffic_volume": [5545, 4516, 4767, 5000],
    })

    # Add an exact duplicate
    df = pd.concat(
        [df, df.iloc[[0]]],
        ignore_index=True,
    )

    df.to_csv(path, index=False)


def test_clean_traffic(tmp_path):
    input_file = tmp_path / "traffic.csv"
    output_file = tmp_path / "silver" / "traffic.parquet"

    create_sample_dataset(input_file)

    summary = clean_traffic(
        input_file,
        output_file,
    )

    result = pd.read_parquet(output_file)

    assert output_file.exists()
    assert summary["input_rows"] == 5
    assert summary["duplicates_removed"] == 1
    assert summary["invalid_rows_removed"] == 1
    assert summary["output_rows"] == 3

    assert pd.api.types.is_datetime64_any_dtype(
        result["date_time"]
    )

    assert result["holiday"].isna().sum() == 2
    assert result["traffic_volume"].min() >= 0
    assert result["clouds_all"].between(0, 100).all()


def test_missing_required_column(tmp_path):
    input_file = tmp_path / "invalid.csv"
    output_file = tmp_path / "output.parquet"

    pd.DataFrame({
        "temp": [288.0],
    }).to_csv(input_file, index=False)

    try:
        clean_traffic(input_file, output_file)
        assert False, "Expected ValueError"
    except ValueError as error:
        assert "Missing required columns" in str(error)
