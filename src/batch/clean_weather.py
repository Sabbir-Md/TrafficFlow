
from pathlib import Path

import pandas as pd


REQUIRED_COLUMNS = [
    "time",
    "temperature_2m (°C)",
    "relative_humidity_2m (%)",
    "precipitation (mm)",
    "rain (mm)",
    "snowfall (cm)",
    "cloud_cover (%)",
    "wind_speed_10m (km/h)",
    "weather_code (wmo code)",
]

COLUMN_RENAME = {
    "time": "time",
    "temperature_2m (°C)": "temperature_c",
    "relative_humidity_2m (%)": "relative_humidity_pct",
    "precipitation (mm)": "precipitation_mm",
    "rain (mm)": "rain_mm",
    "snowfall (cm)": "snowfall_cm",
    "cloud_cover (%)": "cloud_cover_pct",
    "wind_speed_10m (km/h)": "wind_speed_kmh",
    "weather_code (wmo code)": "weather_code",
}

NUMERIC_COLUMNS = [
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "rain_mm",
    "snowfall_cm",
    "cloud_cover_pct",
    "wind_speed_kmh",
    "weather_code",
]


def clean_weather(
    input_dir: Path = Path("data/samples"),
    output_path: Path = Path(
        "data/processed/silver/weather_cleaned.parquet"
    ),
) -> dict:
    """Clean and combine yearly Open-Meteo weather CSV files."""

    input_files = sorted(input_dir.glob("weather_*.csv"))

    if not input_files:
        raise FileNotFoundError(
            f"No weather CSV files found in {input_dir}"
        )

    cleaned_frames = []
    total_input_rows = 0
    total_duplicates_removed = 0
    total_invalid_rows_removed = 0

    for path in input_files:
        # Skip location metadata and blank line.
        df = pd.read_csv(path, skiprows=3)

        missing_columns = set(REQUIRED_COLUMNS) - set(df.columns)
        if missing_columns:
            raise ValueError(
                f"{path.name} is missing columns: "
                f"{sorted(missing_columns)}"
            )

        df = df[REQUIRED_COLUMNS].copy()
        total_input_rows += len(df)

        # Standardize column names.
        df = df.rename(columns=COLUMN_RENAME)

        # Convert timestamps and numeric fields.
        df["time"] = pd.to_datetime(df["time"], errors="coerce")

        for column in NUMERIC_COLUMNS:
            df[column] = pd.to_numeric(
                df[column], errors="coerce"
            )

        # Remove exact duplicate records.
        before = len(df)
        df = df.drop_duplicates()
        total_duplicates_removed += before - len(df)

        # Remove records with invalid or missing required values.
        valid = df["time"].notna()

        for column in NUMERIC_COLUMNS:
            valid &= df[column].notna()
            valid &= df[column].map(
                lambda value: pd.notna(value)
                and abs(value) != float("inf")
            )

        # Validate physical/data-domain ranges.
        valid &= df["relative_humidity_pct"].between(0, 100)
        valid &= df["cloud_cover_pct"].between(0, 100)

        for column in [
            "precipitation_mm",
            "rain_mm",
            "snowfall_cm",
            "wind_speed_kmh",
        ]:
            valid &= df[column] >= 0

        valid &= df["weather_code"].between(0, 99)
        valid &= df["weather_code"] % 1 == 0

        before = len(df)
        df = df.loc[valid].copy()
        total_invalid_rows_removed += before - len(df)

        # Use integer types for percentage and weather-code fields.
        for column in [
            "relative_humidity_pct",
            "cloud_cover_pct",
            "weather_code",
        ]:
            df[column] = df[column].astype("int64")

        cleaned_frames.append(df)

    # Combine all yearly files.
    result = pd.concat(cleaned_frames, ignore_index=True)
    result = result.sort_values("time").reset_index(drop=True)

    # Conflicting records at the same timestamp require investigation.
    if result["time"].duplicated().any():
        raise ValueError(
            "Duplicate timestamps found across weather files. "
            "Investigate conflicting records before continuing."
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(output_path, index=False)

    summary = {
        "input_files": len(input_files),
        "input_rows": total_input_rows,
        "duplicates_removed": total_duplicates_removed,
        "invalid_rows_removed": total_invalid_rows_removed,
        "output_rows": len(result),
        "output_path": str(output_path),
        "date_start": str(result["time"].min()),
        "date_end": str(result["time"].max()),
    }

    return summary


if __name__ == "__main__":
    summary = clean_weather()

    print("\nWeather Cleaning Summary")
    print("=" * 40)

    for key, value in summary.items():
        print(f"{key}: {value}")
