
"""Aggregate joined traffic and weather observations into hourly metrics."""

from pathlib import Path

import numpy as np
import pandas as pd


INPUT_PATH = Path(
    "data/processed/silver/traffic_weather_joined.parquet"
)

OUTPUT_PATH = Path(
    "data/processed/gold/traffic_hourly_v1.parquet"
)

TRAFFIC_COLUMNS = ["date_time", "traffic_volume"]

WEATHER_NUMERIC_COLUMNS = [
    "temp",
    "rain_1h",
    "snow_1h",
    "clouds_all",
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "rain_mm",
    "snowfall_cm",
    "cloud_cover_pct",
    "wind_speed_kmh",
]

WEATHER_CATEGORICAL_COLUMNS = [
    "holiday",
    "weather_main",
    "weather_description",
    "weather_code",
]


def most_frequent_value(series: pd.Series):
    """Return the most frequent non-null value."""
    modes = series.dropna().mode()

    if modes.empty:
        return None

    return modes.iloc[0]


def aggregate_traffic(
    input_path: Path = INPUT_PATH,
    output_path: Path = OUTPUT_PATH,
) -> dict:
    """Create hourly traffic and weather aggregation."""

    # Read the joined Silver-layer dataset.
    df = pd.read_parquet(input_path)

    # Validate required columns.
    missing_columns = [
        column for column in TRAFFIC_COLUMNS
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    if df.empty:
        raise ValueError("Input dataset is empty.")

       # Validate timestamps.
    df["date_time"] = pd.to_datetime(
        df["date_time"],
        format="%Y-%m-%d %H:%M:%S",
        errors="coerce",
    )

    if df["date_time"].isna().any():
        raise ValueError("Input contains invalid timestamps.")

    # Validate traffic volume.
    df["traffic_volume"] = pd.to_numeric(
        df["traffic_volume"], errors="coerce"
    )

    traffic_values = df["traffic_volume"].to_numpy(
        dtype=float
    )

    if not np.isfinite(traffic_values).all():
        raise ValueError(
            "Traffic volume contains invalid or non-finite values."
        )

    if (traffic_values < 0).any():
        raise ValueError(
            "Traffic volume cannot contain negative values."
        )

    if not np.equal(
        traffic_values, np.floor(traffic_values)
    ).all():
        raise ValueError(
            "Traffic volume must contain whole numbers."
        )

    # Group observations by hourly timestamp.
    df["hour"] = df["date_time"].dt.floor("h")

    grouped = df.groupby("hour", as_index=False).agg(
        total_traffic_volume=("traffic_volume", "sum"),
        avg_traffic_volume=("traffic_volume", "mean"),
        min_traffic_volume=("traffic_volume", "min"),
        max_traffic_volume=("traffic_volume", "max"),
        record_count=("traffic_volume", "count"),
    )

    # Aggregate available numeric weather measurements.
    for column in WEATHER_NUMERIC_COLUMNS:
        if column in df.columns:
            df[column] = pd.to_numeric(
                df[column], errors="coerce"
            )

            weather_avg = (
                df.groupby("hour")[column]
                .mean()
                .rename(f"avg_{column}")
            )

            grouped = grouped.merge(
                weather_avg,
                left_on="hour",
                right_index=True,
                how="left",
                validate="one_to_one",
            )

    # Preserve the most frequent categorical values.
    for column in WEATHER_CATEGORICAL_COLUMNS:
        if column in df.columns:
            weather_mode = (
                df.groupby("hour")[column]
                .agg(most_frequent_value)
                .rename(column)
            )

            grouped = grouped.merge(
                weather_mode,
                left_on="hour",
                right_index=True,
                how="left",
                validate="one_to_one",
            )

    # Rename the grouping column and sort chronologically.
    grouped = grouped.rename(columns={"hour": "date_time"})
    grouped = grouped.sort_values("date_time").reset_index(
        drop=True
    )

    # Create the output directory and save Parquet.
    output_path.parent.mkdir(
        parents=True, exist_ok=True
    )

    grouped.to_parquet(
        output_path,
        index=False,
        engine="pyarrow",
    )

    return {
        "input_rows": len(df),
        "output_rows": len(grouped),
        "rows_aggregated": len(df) - len(grouped),
        "output_columns": len(grouped.columns),
        "output_path": str(output_path),
    }


if __name__ == "__main__":
    summary = aggregate_traffic()

    print("\nHourly Traffic Aggregation Summary")
    print("=" * 40)

    for key, value in summary.items():
        print(f"{key}: {value}")
