
from pathlib import Path

import pandas as pd


REQUIRED_COLUMNS = [
    "holiday",
    "temp",
    "rain_1h",
    "snow_1h",
    "clouds_all",
    "weather_main",
    "weather_description",
    "date_time",
    "traffic_volume",
]

NUMERIC_COLUMNS = [
    "temp",
    "rain_1h",
    "snow_1h",
    "clouds_all",
    "traffic_volume",
]


def clean_traffic(
    input_path: str | Path,
    output_path: str | Path,
) -> dict:
    """
    Clean Metro Interstate Traffic Volume data
    and save the result as a Parquet file.
    """

    input_path = Path(input_path)
    output_path = Path(output_path)

    if not input_path.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    # 1. Read source data
    df = pd.read_csv(input_path)
    input_rows = len(df)

    # 2. Validate the dataset schema
    missing_columns = [
        column
        for column in REQUIRED_COLUMNS
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    df = df[REQUIRED_COLUMNS].copy()

    # 3. Normalize text columns
    text_columns = [
        "holiday",
        "weather_main",
        "weather_description",
    ]

    for column in text_columns:
        df[column] = df[column].astype("string").str.strip()
        df[column] = df[column].replace("", pd.NA)

    # 4. Convert numeric columns
    for column in NUMERIC_COLUMNS:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce",
        )

    # 5. Convert date_time to datetime
    df["date_time"] = pd.to_datetime(
        df["date_time"],
        errors="coerce",
    )

    # 6. Remove exact duplicate records
    before_duplicates = len(df)
    df = df.drop_duplicates().copy()
    duplicates_removed = before_duplicates - len(df)

    # 7. Validate essential fields
    valid_rows = df["date_time"].notna()

    for column in NUMERIC_COLUMNS:
        valid_rows &= df[column].notna()
        valid_rows &= df[column].map(
            lambda value: pd.notna(value)
            and abs(value) != float("inf")
        )

    # Traffic volume cannot be negative
    valid_rows &= df["traffic_volume"] >= 0

    # Weather measurements must not be negative
    valid_rows &= df["rain_1h"] >= 0
    valid_rows &= df["snow_1h"] >= 0

    # Cloud coverage must be between 0 and 100
    valid_rows &= df["clouds_all"].between(0, 100)

    invalid_rows_removed = int((~valid_rows).sum())
    cleaned_df = df.loc[valid_rows].copy()

    # 8. Save cleaned data as Parquet
    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    cleaned_df.to_parquet(
        output_path,
        index=False,
        engine="pyarrow",
    )

    # 9. Return processing summary
    summary = {
        "input_rows": input_rows,
        "duplicates_removed": duplicates_removed,
        "invalid_rows_removed": invalid_rows_removed,
        "output_rows": len(cleaned_df),
        "output_path": str(output_path),
    }

    return summary


if __name__ == "__main__":
    summary = clean_traffic(
        input_path="data/samples/Metro_Interstate_Traffic_Volume.csv",
        output_path="data/processed/silver/traffic_cleaned.parquet",
    )

    print("\nTraffic Cleaning Summary")
    print("-" * 35)

    for key, value in summary.items():
        print(f"{key}: {value}")
