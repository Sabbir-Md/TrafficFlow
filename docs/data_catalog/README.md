# TrafficFlow Data Catalog

## 1. Overview

This catalog describes the source datasets, processed datasets, and analytical data products used and produced by the TrafficFlow platform.

TrafficFlow processes historical traffic, weather, NYC Yellow Taxi, and KITTI road-image data. It also demonstrates real-time traffic event processing using Apache Kafka and Apache Flink.

The platform transforms source data into cleaned, integrated, aggregated, and feature-enriched datasets for downstream analytics and visualisation.

The data architecture follows four logical layers:

- **Raw layer:** Ingested source data.
- **Silver layer:** Cleaned, validated, and integrated datasets.
- **Gold layer:** Curated analytical data products.
- **Staging layer:** User-uploaded datasets awaiting further use.

## 2. Data Sources

| Dataset | Source | Description |
|---|---|---|
| Metro Interstate Traffic Volume | UCI Machine Learning Repository | Historical hourly traffic-volume observations |
| Historical Weather | Open-Meteo | Historical weather measurements from 2012–2018 |
| NYC Yellow Taxi Trips | NYC Taxi and Limousine Commission (TLC) | January 2024 Yellow Taxi trip records |
| KITTI Road Dataset | KITTI Vision Benchmark Suite | Road-scene images and associated annotations |
| Traffic Events | TrafficFlow Kafka producer | Event messages used to demonstrate real-time stream processing |

## 3. Processed Datasets

### 3.1 Silver datasets

| Dataset | Format | Local development location | Description |
|---|---|---|---|
| `traffic_cleaned` | Parquet | `data/processed/silver/traffic_cleaned.parquet` | Cleaned traffic records |
| `weather_cleaned` | Parquet | `data/processed/silver/weather_cleaned.parquet` | Combined and cleaned yearly weather records |
| `traffic_weather_joined` | Parquet | `data/processed/silver/traffic_weather_joined.parquet` | Traffic records enriched with matching weather measurements |
| `taxi_cleaned` | Parquet | `data/processed/silver/taxi_cleaned.parquet` | Cleaned NYC Yellow Taxi records with duration and data-quality flags |

### 3.2 Gold data products

| Data product | Format | Description |
|---|---|---|
| `traffic_features_v1` | Parquet | Feature-enriched traffic and weather dataset |
| `traffic_hourly_v1` | Parquet | Hourly aggregated traffic-volume dataset |
| `road_image_manifest_v1` | Parquet | KITTI road-image metadata and annotation manifest |
| `taxi_by_pickup_hour_v1` | Parquet | Taxi trip aggregation by pickup hour |
| `taxi_by_payment_type_v1` | Parquet | Taxi trip aggregation by payment type |
| `taxi_by_pickup_location_v1` | Parquet | Taxi trip aggregation by pickup location |
| `taxi_by_distance_band_v1` | Parquet | Taxi trip aggregation by distance band |
| `traffic_window_metrics_v1` | Parquet | Five-minute streaming traffic window metrics |

The Gold products are reusable outputs for the application's analytical and visualisation workflows.

## 4. Dataset Details

### 4.1 traffic_cleaned

- **Input:** Metro Interstate Traffic Volume CSV.
- **Processing:** Column normalisation, numeric conversion, timestamp parsing, duplicate removal, and data validation.
- **Output:** 48,187 rows.
- **Layer:** Silver.
- **Format:** Parquet.

Missing holiday values are retained because they are valid missing observations in the source dataset.

### 4.2 weather_cleaned

- **Input:** Annual Open-Meteo weather CSV files (2012–2018).
- **Processing:** Metadata and header handling, column standardisation, numeric conversion, timestamp validation, and duplicate checking.
- **Output:** 52,608 rows.
- **Layer:** Silver.
- **Format:** Parquet.

### 4.3 traffic_weather_joined

- **Inputs:** `traffic_cleaned` and `weather_cleaned`.
- **Join:** Left join using traffic `date_time` and weather `time`.
- **Join relationship:** Many-to-one.
- **Output:** 48,187 rows.
- **Timestamp match rate:** 100%.
- **Layer:** Silver.
- **Format:** Parquet.

This dataset combines traffic observations with their matching weather measurements.

### 4.4 traffic_features_v1

- **Input:** `traffic_weather_joined`.
- **Processing:** Temporal feature extraction, weekend and rush-hour indicators, and traffic-level classification.
- **Output:** 48,187 rows and 25 columns.
- **Layer:** Gold.
- **Format:** Parquet.

**Main engineered features:**

| Feature | Description |
|---|---|
| `hour` | Hour extracted from the timestamp |
| `day_of_week` | Numeric day of the week |
| `day_name` | Day name |
| `month` | Month extracted from the timestamp |
| `year` | Year extracted from the timestamp |
| `is_weekend` | Indicates weekend observations |
| `is_rush_hour` | Indicates defined rush-hour periods |
| `traffic_level` | Traffic-volume category |

Rush-hour periods are defined as 07:00–09:00 and 16:00–19:00. Traffic levels are classified as:

- Low: 0–1,999.
- Medium: 2,000–4,000.
- High: Greater than 4,000.

### 4.5 traffic_hourly_v1

- **Input:** `traffic_weather_joined`.
- **Processing:** Traffic records are grouped by hourly timestamps and aggregated.
- **Output:** 40,575 rows and 21 columns.
- **Input records:** 48,187.
- **Consolidated records:** 7,612.
- **Total traffic volume:** 157,071,219 before and after aggregation.
- **Duplicate hourly timestamps:** None.
- **Layer:** Gold.
- **Format:** Parquet.

The aggregation consolidates records while preserving the total traffic volume.

### 4.6 taxi_cleaned

- **Input:** NYC Yellow Taxi January 2024 Parquet dataset.
- **Source records:** 2,964,624.
- **Processing:** Batch-based Parquet processing, timestamp validation, trip-duration validation, distance validation, passenger-count normalisation, and financial anomaly flagging.
- **Output:** 2,962,151 rows and 26 columns.
- **Records removed:** 2,473.
- **Retention rate:** Approximately 99.92%.
- **Layer:** Silver.
- **Format:** Parquet.

**Taxi data-quality results:**

| Quality Check | Result |
|---|---:|
| Invalid timestamps removed | 0 |
| Nonpositive trip durations removed | 870 |
| Trips longer than 12 hours removed | 1,603 |
| Invalid negative distances removed | 0 |
| Zero-distance trips flagged | 59,594 |
| Extreme distances (over 100 miles) flagged | 59 |
| Missing or nonpositive passenger counts normalised | 171,445 |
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
- Missing or nonpositive passenger counts are normalised to null.
- Negative fare, tip, and total amounts are retained and flagged because they may represent adjustments or reversals.
- The original source dataset is preserved.
- Batch processing is used to reduce memory consumption.

Flagged-record counts describe data-quality conditions, not additional records removed. A record may also satisfy more than one quality condition.

### 4.7 Taxi analytical data products

Four analytical products are generated from the cleaned taxi dataset.

| Data product | Output rows | Analytical purpose |
|---|---:|---|
| `taxi_by_pickup_hour_v1` | 24 | Examines taxi activity across pickup hours |
| `taxi_by_payment_type_v1` | 5 | Compares trips by payment type |
| `taxi_by_pickup_location_v1` | 20 | Summarises taxi activity by pickup location |
| `taxi_by_distance_band_v1` | 5 | Analyses trips across distance categories |

These products provide smaller, reusable datasets for taxi analytics and dashboard visualisation.

### 4.8 road_image_manifest_v1

- **Input:** KITTI road-scene dataset.
- **Processing:** Image metadata and annotation manifest generation.
- **Output:** 7,481 manifest rows.
- **Annotations:** 51,865.
- **Layer:** Gold.
- **Format:** Parquet.

The manifest provides structured metadata about road-scene images and their associated annotations. It allows the image dataset to be represented and managed through a tabular data product.

### 4.9 traffic_window_metrics_v1

- **Input:** Traffic event messages from the Kafka `traffic-events` topic.
- **Processing:** Apache Flink event-time processing with five-minute tumbling windows and a 30-second watermark delay.
- **Output columns:** `window_start`, `window_end`, `source`, `event_count`, `avg_traffic_volume`, `min_traffic_volume`, `max_traffic_volume`, and `total_traffic_volume`.
- **Layer:** Gold.
- **Format:** Parquet.
- **HDFS output base:** `hdfs://namenode:9000/trafficflow/products/gold/traffic_window_metrics_v1`.

The product contains aggregated traffic metrics for each time window and source.

The basic Kafka-to-Flink-to-HDFS processing path was demonstrated through the Phase 6 streaming smoke test. Advanced late-event routing, sustained streaming, and failure-recovery validation remain deferred.

## 5. Data Quality Notes

- Exact duplicate traffic records are removed during traffic cleaning.
- Multiple traffic observations at the same timestamp are preserved.
- Weather timestamps must be unique for the many-to-one join.
- The traffic dataset's original `temp` field and Open-Meteo's `temperature_c` field represent different source measurements and are retained separately.
- Missing holiday values in the traffic dataset are expected and are not treated as invalid records.
- Taxi records with nonpositive trip durations and trips exceeding 12 hours are removed.
- Missing or nonpositive taxi passenger counts are normalised to null and retained.
- Zero-distance and extreme-distance taxi trips are retained with quality flags.
- Negative taxi financial amounts are retained with quality flags rather than automatically removed.
- Taxi Parquet processing uses batches to limit memory consumption.
- The streaming product uses event-time windows and watermark handling.

## 6. Storage and Reproducibility

TrafficFlow uses local development storage and HDFS for distributed storage and publication.

### 6.1 Local development storage

- Raw sample datasets are stored under `data/samples/`.
- Cleaned datasets are stored in `data/processed/silver/`.
- Batch-generated analytical datasets are stored in `data/processed/gold/`.
- Processed Parquet files are generated locally and are not committed to Git.

These paths describe the local development environment. They should not be interpreted as HDFS locations.

### 6.2 HDFS storage

The HDFS data platform organises data into Raw, Silver, Gold, and Staging areas.

- Published Gold products are stored under `/trafficflow/products/gold/`.
- User-uploaded CSV and Parquet files are stored separately under `/trafficflow/staging/uploads/`.
- Streaming output is published under `/trafficflow/products/gold/traffic_window_metrics_v1`.
- Flink checkpoint data is stored separately under `/trafficflow/flink/checkpoints`.

The staging area is intended for uploaded datasets and is separate from the curated Gold products. Uploading a dataset does not automatically publish it as a Gold data product.

### 6.3 Reproducibility

- Batch processing scripts are maintained under `src/batch/`.
- Streaming processing code is maintained under `src/streaming/`.
- Automated batch-processing tests are maintained under `tests/batch/`.
- Streaming tests are maintained under `tests/streaming/`.
- Data product definitions and quality configurations are maintained in the project's configuration and contract files.

The local development paths and HDFS publication locations serve different purposes. Actual product paths should be verified against the corresponding project configuration and HDFS directory structure.

## 7. Summary

The TrafficFlow data catalog covers five source-data categories and the processed datasets and analytical products generated from them.

The platform demonstrates batch data processing, data cleaning and integration, analytical aggregation, image metadata management, and a basic real-time streaming workflow. The resulting Gold products support the Streamlit and Plotly application, while the HDFS staging area provides a separate location for user-uploaded datasets.