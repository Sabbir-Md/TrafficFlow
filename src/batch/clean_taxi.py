
"""Clean NYC Yellow Taxi trip records into the Silver layer."""

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


INPUT_PATH = Path(
    "data/samples/yellow_tripdata_2024-01.parquet"
)

OUTPUT_PATH = Path(
    "data/processed/silver/taxi_cleaned.parquet"
)

REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "PULocationID",
    "DOLocationID",
]

BATCH_SIZE = 250_000
MAX_TRIP_DURATION_MINUTES = 720
EXTREME_DISTANCE_MILES = 100


def clean_taxi(
    input_path: str | Path = INPUT_PATH,
    output_path: str | Path = OUTPUT_PATH,
) -> dict:
    """Clean taxi records in batches and save a Silver Parquet dataset."""

    input_path = Path(input_path)
    output_path = Path(output_path)

    if not input_path.exists():
        raise FileNotFoundError(
            f"Input file not found: {input_path}"
        )

    parquet_file = pq.ParquetFile(input_path)

    missing_columns = [
        column
        for column in REQUIRED_COLUMNS
        if column not in parquet_file.schema_arrow.names
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    summary = {
        "input_rows": 0,
        "invalid_timestamps_removed": 0,
        "nonpositive_duration_removed": 0,
        "long_duration_removed": 0,
        "invalid_distance_removed": 0,
        "output_rows": 0,
        "zero_distance_flagged": 0,
        "extreme_distance_flagged": 0,
        "passenger_count_normalized": 0,
        "negative_fare_flagged": 0,
        "negative_tip_flagged": 0,
        "negative_total_flagged": 0,
        "output_path": str(output_path),
    }

    writer = None

    try:
        for batch in parquet_file.iter_batches(
            batch_size=BATCH_SIZE
        ):
            df = batch.to_pandas()
            summary["input_rows"] += len(df)

            # Convert timestamps.
            df["tpep_pickup_datetime"] = pd.to_datetime(
                df["tpep_pickup_datetime"],
                errors="coerce",
            )

            df["tpep_dropoff_datetime"] = pd.to_datetime(
                df["tpep_dropoff_datetime"],
                errors="coerce",
            )

            # Convert numeric fields.
            numeric_columns = [
                "passenger_count",
                "trip_distance",
                "fare_amount",
                "tip_amount",
                "total_amount",
            ]

            for column in numeric_columns:
                df[column] = pd.to_numeric(
                    df[column],
                    errors="coerce",
                )
            # Keep numeric column types consistent across batches.
                df["passenger_count"] = df["passenger_count"].astype("float64")
                df["RatecodeID"] = pd.to_numeric(
                df["RatecodeID"],
                     errors="coerce",
                ).astype("float64")


            # Remove records with invalid timestamps.
            valid_timestamps = (
                df["tpep_pickup_datetime"].notna()
                & df["tpep_dropoff_datetime"].notna()
            )

            summary["invalid_timestamps_removed"] += int(
                (~valid_timestamps).sum()
            )

            df = df.loc[valid_timestamps].copy()

            if df.empty:
                continue

            # Calculate trip duration.
            duration = (
                df["tpep_dropoff_datetime"]
                - df["tpep_pickup_datetime"]
            ).dt.total_seconds() / 60

            # Remove zero or negative durations.
            valid_duration = duration > 0

            summary["nonpositive_duration_removed"] += int(
                (~valid_duration).sum()
            )

            df = df.loc[valid_duration].copy()
            duration = duration.loc[valid_duration]

            if df.empty:
                continue

            # Remove trips longer than 12 hours.
            reasonable_duration = (
                duration <= MAX_TRIP_DURATION_MINUTES
            )

            summary["long_duration_removed"] += int(
                (~reasonable_duration).sum()
            )

            df = df.loc[reasonable_duration].copy()
            duration = duration.loc[reasonable_duration]

            if df.empty:
                continue

            df["trip_duration_minutes"] = (
                duration.to_numpy()
            )

            # Validate trip distance.
            distance = df["trip_distance"].to_numpy(
                dtype=float
            )

            valid_distance = (
                np.isfinite(distance)
                & (distance >= 0)
            )

            summary["invalid_distance_removed"] += int(
                (~valid_distance).sum()
            )

            df = df.loc[valid_distance].copy()

            if df.empty:
                continue

            # Flag unusual but retained distances.
            df["is_zero_distance"] = (
                df["trip_distance"] == 0
            )

            df["is_extreme_distance"] = (
                df["trip_distance"] > EXTREME_DISTANCE_MILES
            )

            # Normalize missing or zero passenger counts.
            passenger_unavailable = (
                df["passenger_count"].isna()
                | (df["passenger_count"] <= 0)
            )

            df["passenger_count_unavailable"] = (
                passenger_unavailable
            )

            summary["passenger_count_normalized"] += int(
                passenger_unavailable.sum()
            )

            df.loc[
                passenger_unavailable,
                "passenger_count",
            ] = np.nan

            # Preserve negative financial values and flag them.
            df["has_negative_fare"] = (
                df["fare_amount"] < 0
            )

            df["has_negative_tip"] = (
                df["tip_amount"] < 0
            )

            df["has_negative_total"] = (
                df["total_amount"] < 0
            )

            # Update quality-flag counts.
            summary["zero_distance_flagged"] += int(
                df["is_zero_distance"].sum()
            )

            summary["extreme_distance_flagged"] += int(
                df["is_extreme_distance"].sum()
            )

            summary["negative_fare_flagged"] += int(
                df["has_negative_fare"].sum()
            )

            summary["negative_tip_flagged"] += int(
                df["has_negative_tip"].sum()
            )

            summary["negative_total_flagged"] += int(
                df["has_negative_total"].sum()
            )

            # Write each cleaned batch to the same Parquet file.
            table = pa.Table.from_pandas(
                df,
                preserve_index=False,
            )

            if writer is None:
                writer = pq.ParquetWriter(
                    output_path,
                    table.schema,
                    compression="snappy",
                )

            writer.write_table(table)

            summary["output_rows"] += len(df)

    finally:
        if writer is not None:
            writer.close()

    if summary["output_rows"] == 0:
        raise ValueError(
            "No valid taxi records remain after cleaning."
        )

    summary["rows_removed"] = (
        summary["input_rows"] - summary["output_rows"]
    )

    return summary


if __name__ == "__main__":
    result = clean_taxi()

    print("\nTaxi Cleaning Summary")
    print("=" * 45)

    for key, value in result.items():
        print(f"{key}: {value:,}" if isinstance(value, int) else f"{key}: {value}")
