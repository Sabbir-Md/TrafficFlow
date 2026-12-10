
"""Generate analytical features from integrated traffic and weather data."""

from pathlib import Path

import pandas as pd


INPUT_PATH = Path(
    "data/processed/silver/traffic_weather_joined.parquet"
)

OUTPUT_PATH = Path(
    "data/processed/gold/traffic_features_v1.parquet"
)

REQUIRED_COLUMNS = [
    "date_time",
    "traffic_volume",
]


def generate_features(
    input_path: Path = INPUT_PATH,
    output_path: Path = OUTPUT_PATH,
) -> dict:
    """Generate temporal and traffic-level features."""

    df = pd.read_parquet(input_path)

    # Validate required columns.
    missing_columns = [
        column
        for column in REQUIRED_COLUMNS
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    if df.empty:
        raise ValueError("Input dataset is empty.")

    # Validate and normalize timestamps.
    df["date_time"] = pd.to_datetime(
        df["date_time"],
        errors="coerce",
    )

    if df["date_time"].isna().any():
        raise ValueError(
            "Invalid or missing timestamps found."
        )

    # Validate traffic volume.
    df["traffic_volume"] = pd.to_numeric(
        df["traffic_volume"],
        errors="coerce",
    )

    if (
        df["traffic_volume"].isna().any()
        or not df["traffic_volume"].map(
            lambda value: pd.notna(value)
            and abs(value) != float("inf")
        ).all()
        or (df["traffic_volume"] < 0).any()
    ):
        raise ValueError(
            "Traffic volume must contain finite, "
            "non-negative values."
        )

    if (df["traffic_volume"] % 1 != 0).any():
        raise ValueError(
            "Traffic volume must contain whole numbers."
        )

    df["traffic_volume"] = df["traffic_volume"].astype(
        "int64"
    )

    # Generate temporal features.
    df["hour"] = df["date_time"].dt.hour
    df["day_of_week"] = df["date_time"].dt.day_of_week
    df["day_name"] = df["date_time"].dt.day_name()
    df["month"] = df["date_time"].dt.month
    df["year"] = df["date_time"].dt.year

    df["is_weekend"] = (
        df["day_of_week"] >= 5
    )

    # Define rush hours: 07:00–09:00 and 16:00–19:00.
    df["is_rush_hour"] = (
        df["hour"].between(7, 9)
        | df["hour"].between(16, 19)
    )

    # Categorize traffic volume.
    df["traffic_level"] = pd.cut(
        df["traffic_volume"],
        bins=[-1, 1999, 4000, float("inf")],
        labels=["low", "medium", "high"],
    )

    # Sort chronologically.
    df = df.sort_values(
        "date_time"
    ).reset_index(drop=True)

    # Save the analytical data product.
    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    df.to_parquet(
        output_path,
        index=False,
    )

    summary = {
        "input_rows": len(df),
        "output_rows": len(df),
        "output_columns": len(df.columns),
        "low_traffic_rows": int(
            (df["traffic_level"] == "low").sum()
        ),
        "medium_traffic_rows": int(
            (df["traffic_level"] == "medium").sum()
        ),
        "high_traffic_rows": int(
            (df["traffic_level"] == "high").sum()
        ),
        "output_path": str(output_path),
    }

    return summary


if __name__ == "__main__":
    summary = generate_features()

    print("\nTraffic Feature Engineering Summary")
    print("=" * 45)

    for key, value in summary.items():
        print(f"{key}: {value}")
