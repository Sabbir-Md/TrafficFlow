
from pathlib import Path

import pandas as pd


TRAFFIC_REQUIRED_COLUMNS = {
    "date_time",
    "traffic_volume",
}

WEATHER_REQUIRED_COLUMNS = {
    "time",
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "rain_mm",
    "snowfall_cm",
    "cloud_cover_pct",
    "wind_speed_kmh",
    "weather_code",
}


def join_traffic_weather(
    traffic_path: Path = Path(
        "data/processed/silver/traffic_cleaned.parquet"
    ),
    weather_path: Path = Path(
        "data/processed/silver/weather_cleaned.parquet"
    ),
    output_path: Path = Path(
        "data/processed/silver/traffic_weather_joined.parquet"
    ),
) -> dict:
    """Join cleaned traffic observations with hourly weather data."""

    traffic = pd.read_parquet(traffic_path)
    weather = pd.read_parquet(weather_path)

    # Validate required columns.
    missing_traffic = TRAFFIC_REQUIRED_COLUMNS - set(traffic.columns)
    missing_weather = WEATHER_REQUIRED_COLUMNS - set(weather.columns)

    if missing_traffic:
        raise ValueError(
            f"Traffic data is missing columns: {sorted(missing_traffic)}"
        )

    if missing_weather:
        raise ValueError(
            f"Weather data is missing columns: {sorted(missing_weather)}"
        )

    # Weather must contain no more than one record per timestamp.
    if weather["time"].duplicated().any():
        raise ValueError(
            "Weather data contains duplicate timestamps."
        )

    # Preserve all traffic observations, including repeated timestamps.
    result = traffic.merge(
        weather,
        how="left",
        left_on="date_time",
        right_on="time",
        validate="many_to_one",
        indicator=True,
    )

    matched_rows = int((result["_merge"] == "both").sum())
    unmatched_rows = int((result["_merge"] == "left_only").sum())

    # Remove the redundant weather timestamp and merge indicator.
    result = result.drop(columns=["time", "_merge"])

    # Confirm that no traffic observations were lost or multiplied.
    if len(result) != len(traffic):
        raise RuntimeError(
            "Join changed the number of traffic observations."
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(output_path, index=False)

    summary = {
        "traffic_input_rows": len(traffic),
        "weather_input_rows": len(weather),
        "matched_rows": matched_rows,
        "unmatched_rows": unmatched_rows,
        "output_rows": len(result),
        "match_percentage": round(
            matched_rows / len(traffic) * 100, 2
        ) if len(traffic) else 0.0,
        "output_path": str(output_path),
    }

    return summary


if __name__ == "__main__":
    summary = join_traffic_weather()

    print("\nTraffic-Weather Join Summary")
    print("=" * 40)

    for key, value in summary.items():
        print(f"{key}: {value}")
