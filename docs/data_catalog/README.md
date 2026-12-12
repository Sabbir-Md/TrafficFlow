
# TrafficFlow Data Catalog

## 1. Overview

This catalog describes the datasets used and produced by the TrafficFlow data-processing pipeline.

The project processes traffic-volume, historical weather, and NYC Yellow Taxi trip data to create cleaned, integrated, aggregated, and feature-enriched datasets for downstream analytics.

The pipeline follows a Medallion Architecture with Bronze, Silver, and Gold data layers.

## 2. Data Sources

| Dataset | Source | Description |
|---|---|---|
| Metro Interstate Traffic Volume | UCI Machine Learning Repository | Historical hourly traffic-volume observations |
| Historical Weather | Open-Meteo | Historical weather measurements from 2012–2018 |
| NYC Yellow Taxi Trips | NYC Taxi and Limousine Commission (TLC) | January 2024 yellow taxi trip records |

## 3. Processed Datasets

| Dataset | Layer | Format | Location | Description |
|---|---|---|---|---|
| traffic_cleaned | Silver | Parquet | data/processed/silver/traffic_cleaned.parquet | Cleaned traffic records |
| weather_cleaned | Silver | Parquet | data/processed/silver/weather_cleaned.parquet | Combined and cleaned yearly weather records |
| traffic_weather_joined | Silver | Parquet | data/processed/silver/traffic_weather_joined.parquet | Traffic records enriched with matching weather measurements |
| taxi_cleaned | Silver | Parquet | data/processed/silver/taxi_cleaned.parquet | Cleaned NYC Yellow Taxi trip records with duration and data-quality flags |
| traffic_features_v1 | Gold | Parquet | data/processed/gold/traffic_features_v1.parquet | Feature-enriched traffic and weather dataset |
| traffic_hourly_v1 | Gold | Parquet | data/processed/gold/traffic_hourly_v1.parquet | Hourly aggregated traffic-volume dataset |

## 4. Dataset Details

### 4.1 traffic_cleaned

- Input: Metro Interstate Traffic Volume CSV.
- Processing: Column normalization, numeric conversion, timestamp parsing, duplicate removal, and data validation.
- Output: 48,187 rows.
- Layer: Silver.
- Format: Parquet.
- Missing holiday values are retained.

### 4.2 weather_cleaned

- Input: Annual Open-Meteo weather CSV files (2012–2018).
- Processing: Metadata/header handling, column standardization, numeric conversion, timestamp validation, and duplicate checking.
- Output: 52,608 rows.
- Layer: Silver.
- Format: Parquet.

### 4.3 traffic_weather_joined

- Inputs: traffic_cleaned and weather_cleaned.
- Join: Left join using traffic `date_time` and weather `time`.
- Join relationship: Many-to-one.
- Output: 48,187 rows.
- Timestamp match rate: 100%.
- Layer: Silver.
- Format: Parquet.

### 4.4 traffic_features_v1

- Input: traffic_weather_joined.
- Processing: Temporal feature extraction, weekend and rush-hour indicators, and traffic-level classification.
- Output: 48,187 rows and 25 columns.
- Layer: Gold.
- Format: Parquet.

### 4.5 traffic_hourly_v1

- Input: traffic_weather_joined.
- Processing: Traffic records are grouped by hourly timestamps and aggregated.
- Output: 40,575 rows and 21 columns.
- Input records: 48,187.
- Consolidated records: 7,612.
- Traffic volume preservation: The total traffic volume remains 157,071,219 before and after aggregation.
- Duplicate hourly timestamps: None.
- Layer: Gold.
- Format: Parquet.

### 4.6 taxi_cleaned

- Input: NYC Yellow Taxi January 2024 Parquet dataset.
- Source records: 2,964,624.
- Processing: Batch-based Parquet processing, timestamp validation, trip-duration validation, distance validation, passenger-count normalization, and financial anomaly flagging.
- Output: 2,962,151 rows and 26 columns.
- Records removed: 2,473.
- Retention rate: Approximately 99.92%.
- Layer: Silver.
- Format: Parquet.

**Taxi data-quality results:**

| Quality Check | Result |
|---|---:|
| Invalid timestamps removed | 0 |
| Nonpositive trip durations removed | 870 |
| Trips longer than 12 hours removed | 1,603 |
| Invalid negative distances removed | 0 |
| Zero-distance trips flagged | 59,594 |
| Extreme distances (over 100 miles) flagged | 59 |
| Missing or nonpositive passenger counts normalized | 171,445 |
| Negative fares flagged | 37,440 |
| Negative tips flagged | 102 |
| Negative total amounts flagged | 35,496 |

**Taxi cleaning policies:**

- Records with missing or invalid pickup/drop-off timestamps are removed.
- Records with zero or negative trip durations are removed.
- Trips longer than 12 hours are excluded according to the project's cleaning threshold.
- Negative trip distances are removed.
- Zero-distance trips are retained and flagged.
- Trips exceeding 100 miles are retained and flagged.
- Missing or nonpositive passenger counts are normalized to null.
- Negative fare, tip, and total amounts are retained and flagged because they may represent adjustments or reversals.
- The original source dataset is preserved.
- Batch processing is used to reduce memory consumption.

## 5. Data Quality Notes

- Exact duplicate traffic records are removed during traffic cleaning.
- Multiple traffic observations at the same timestamp are preserved.
- Weather timestamps must be unique for the many-to-one join.
- The traffic dataset's original `temp` field and Open-Meteo's `temperature_c` field represent different source measurements and are retained separately.
- Missing holiday values in the traffic dataset are expected and are not treated as invalid records.
- Taxi records with nonpositive trip durations and trips exceeding 12 hours are removed.
- Missing or nonpositive taxi passenger counts are normalized to null and retained.
- Zero-distance and extreme-distance taxi trips are retained with quality flags.
- Negative taxi financial amounts are retained with quality flags rather than automatically removed.
- Taxi Parquet processing uses batches to limit memory consumption.

## 6. Storage and Reproducibility

- Raw sample datasets are stored under `data/samples/`.
- Cleaned datasets are stored in the Silver layer under `data/processed/silver/`.
- Aggregated and feature-enriched datasets are stored in the Gold layer under `data/processed/gold/`.
- Processed Parquet files are generated locally and are not committed to Git.
- Processing scripts are maintained under `src/batch/`.
- Automated batch-processing tests are maintained under `tests/batch/`.
