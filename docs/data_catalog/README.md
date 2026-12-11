
# TrafficFlow Data Catalog

## 1. Overview

This catalog describes the datasets used and produced by the TrafficFlow batch-processing pipeline.

The project integrates traffic-volume and weather data to create cleaned, combined, and feature-enriched datasets for downstream analytics.

## 2. Data Sources

| Dataset | Source | Description |
|---|---|---|
| Metro Interstate Traffic Volume | UCI Machine Learning Repository | Historical hourly traffic-volume observations |
| Historical Weather | Open-Meteo | Historical weather measurements from 2012–2018 |

## 3. Processed Datasets

| Dataset | Layer | Format | Location | Description |
|---|---|---|---|---|
| traffic_cleaned | Silver | Parquet | data/processed/silver/traffic_cleaned.parquet | Cleaned traffic records |
| weather_cleaned | Silver | Parquet | data/processed/silver/weather_cleaned.parquet | Combined and cleaned yearly weather records |
| traffic_weather_joined | Silver | Parquet | data/processed/silver/traffic_weather_joined.parquet | Traffic records enriched with matching weather measurements |
| traffic_features_v1 | Gold | Parquet | data/processed/gold/traffic_features_v1.parquet | Feature-enriched traffic and weather dataset |

## 4. Dataset Details

### traffic_cleaned

- Input: Metro Interstate Traffic Volume CSV.
- Processing: Column normalization, numeric conversion, timestamp parsing, duplicate removal, and validation.
- Output: 48,187 rows.
- Missing holiday values are retained.

### weather_cleaned

- Input: Annual Open-Meteo weather CSV files (2012–2018).
- Processing: Metadata/header handling, column standardization, numeric conversion, timestamp validation, and duplicate checking.
- Output: 52,608 rows.

### traffic_weather_joined

- Inputs: traffic_cleaned and weather_cleaned.
- Join: Left join using traffic `date_time` and weather `time`.
- Join relationship: Many-to-one.
- Output: 48,187 rows.
- Timestamp match rate: 100%.

### traffic_features_v1

- Input: traffic_weather_joined.
- Processing: Temporal feature extraction, weekend and rush-hour indicators, and traffic-level classification.
- Output: 48,187 rows and 25 columns.
- Layer: Gold.

## 5. Data Quality Notes

- Exact duplicate traffic records are removed during traffic cleaning.
- Multiple traffic observations at the same timestamp are preserved.
- Weather timestamps must be unique for the many-to-one join.
- The traffic dataset's original `temp` field and Open-Meteo's `temperature_c` field represent different source measurements and are retained separately.
- Missing holiday values are expected and are not treated as invalid records.
- Processed Parquet files are generated locally and are not committed to Git.
