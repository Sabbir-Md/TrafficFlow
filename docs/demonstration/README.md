# TrafficFlow Demonstration Guide

## 1. Purpose

This document provides instructions for running and demonstrating TrafficFlow.

TrafficFlow is a smart-city traffic data platform that demonstrates data ingestion, distributed storage, batch processing, stream processing, data quality management, analytical data products and interactive visualisation.

The demonstration focuses on the main application features and the results produced by the platform.

## 2. System Requirements

The development environment used for TrafficFlow includes:

| Component | Version |
|---|---|
| Operating system | Windows |
| Python | 3.12 |
| Java | 17 |
| Apache Spark | 3.5.10 |
| Apache Hadoop | 3.5.0 |
| Apache Kafka | 4.4.0 |
| Apache Flink | 2.3.1 |
| Streamlit | Project dependency |
| Docker Desktop | Required |

Docker Compose is used to manage the distributed services.

## 3. Starting the Platform

Run the following commands from the TrafficFlow project directory.

### 3.1 Activate the Python Environment

```powershell
cd "D:\Big Data\TrafficFlow"
.\.venv\Scripts\Activate.ps1
```

### 3.2 Start the Distributed Services

```powershell
docker compose up -d
```

Check the service status:

```powershell
docker compose ps
```

Wait until the required services are ready before proceeding.

### 3.3 Start the Streamlit Application

```powershell
streamlit run src/visualisation/app.py
```

Open the local URL displayed by Streamlit, normally:

`http://localhost:8501`

## 4. Application Demonstration

TrafficFlow provides five main application pages.

### 4.1 Dashboard

The Dashboard provides an overview of published analytical data, including traffic statistics, KPIs, trends and streaming data freshness.

**Screenshot:** `../screenshots/dashboard/01-dashboard-overview.png`

![TrafficFlow Dashboard](../screenshots/dashboard/01-dashboard-overview.png)

### 4.2 Analytics

The Analytics page provides interactive analysis using published data products and uploaded datasets.

Available analytical sections include Traffic, Weather, Taxi and Uploaded Dataset.

#### Traffic Analytics

**Screenshot:** `../screenshots/dashboard/02-traffic-analytics.png`

![Traffic Analytics](../screenshots/dashboard/02-traffic-analytics.png)

#### Weather Analytics

**Screenshot:** `../screenshots/dashboard/03-weather-analytics.png`

![Weather Analytics](../screenshots/dashboard/03-weather-analytics.png)

#### Taxi Analytics

**Screenshot:** `../screenshots/dashboard/04-taxi-analytics.png`

![Taxi Analytics](../screenshots/dashboard/04-taxi-analytics.png)

#### Uploaded Dataset Analytics

**Screenshot:** `../screenshots/dashboard/05-uploaded-dataset-analytics.png`

![Uploaded Dataset Analytics](../screenshots/dashboard/05-uploaded-dataset-analytics.png)

### 4.3 Datasets

The Datasets page allows users to browse published data products and inspect their descriptions, schemas and metadata.

**Screenshot:** `../screenshots/workflows/01-datasets-catalogue.png`

![Datasets Catalogue](../screenshots/workflows/01-datasets-catalogue.png)

### 4.4 Upload

The Upload page supports CSV and Parquet files. Users can preview files, review validation information and confirm uploads to the HDFS staging area.

Upload location:

`/trafficflow/staging/uploads/`

Uploaded files are not automatically published to the Gold layer.

**Screenshot:** `../screenshots/workflows/02-upload-workflow.png`

![Upload Workflow](../screenshots/workflows/02-upload-workflow.png)

### 4.5 Download

The Download page allows users to select published data products and export them as CSV files. The application applies a maximum export limit of 100,000 rows.

**Screenshot:** `../screenshots/workflows/03-download-workflow.png`

![Download Workflow](../screenshots/workflows/03-download-workflow.png)
## 5. Data Processing Demonstration


TrafficFlow also demonstrates the underlying distributed data-processing architecture.

### 5.1 Batch Processing

The batch-processing workflow uses Apache Spark to transform source datasets and generate reusable analytical data products.

The main stages are:

1. Source dataset ingestion.
2. Data cleaning and validation.
3. Silver-layer processing.
4. Data integration and feature engineering.
5. Gold-layer data product generation.
6. Publication to HDFS.

### 5.2 Stream Processing

The streaming workflow uses Apache Kafka and Apache Flink.

The demonstrated processing path is:

1. Traffic events are published to the Kafka topic `traffic-events`.
2. Flink consumes the incoming events.
3. Events are processed using five-minute event-time windows.
4. Window metrics are generated.
5. Results are written as Parquet data to HDFS.

The streaming output is published under:

`/trafficflow/products/gold/traffic_window_metrics_v1`

The streaming job uses five-minute tumbling windows and a 30-second watermark delay.

The basic Kafka-to-Flink-to-HDFS processing path was demonstrated using a smoke test. Advanced late-event routing, sustained streaming and failure-recovery validation remain deferred.

Further technical details are available in [`../streaming/README.md`](../streaming/README.md).

## 6. Demonstrated Data Products

The project includes several reusable analytical products.

| Data product | Description |
|---|---|
| `traffic_features_v1` | Engineered traffic features |
| `traffic_hourly_v1` | Hourly traffic aggregates |
| `road_image_manifest_v1` | KITTI road-image annotation manifest |
| `taxi_by_pickup_hour_v1` | Taxi trips grouped by pickup hour |
| `taxi_by_payment_type_v1` | Taxi trips grouped by payment type |
| `taxi_by_pickup_location_v1` | Taxi trips grouped by pickup location |
| `taxi_by_distance_band_v1` | Taxi trips grouped by distance band |
| `traffic_window_metrics_v1` | Five-minute streaming traffic metrics |

These products demonstrate the platform's ability to publish reusable results from different data-processing workflows.

## 7. Supporting Evidence

Supporting evidence for the project is organized under the `docs/` directory.

### 7.1 Dashboard Screenshots

The actual Streamlit application screenshots are stored separately:

`docs/screenshots/`

The screenshots illustrate the Dashboard, Analytics, Datasets, Upload and Download features.

### 7.2 Phase 6 Streaming Evidence

The Kafka and Flink technical evidence is stored under:

`docs/acceptance/phase-6/evidence/`

It includes:

- Flink job submission output.
- Running job information.
- Operator metrics.
- Sink metrics.
- HDFS Parquet validation.
- Flink dashboard screenshots.

The corresponding smoke-test report is available at:

[`../acceptance/phase-6/streaming-smoke-test-2026-12-15.md`](../acceptance/phase-6/streaming-smoke-test-2026-12-15.md).

### 7.3 Automated Testing

The latest recorded full project test run completed with:

- **194 tests passed**
- **0 tests failed**
- **0 tests skipped**

This is the recorded result of the completed test run, not a claim that tests are rerun during every demonstration.

## 8. Stopping the Platform

After completing the demonstration, stop the Docker Compose services:

```powershell
docker compose down
```

This stops and removes the Compose containers and network while retaining named volumes unless they are explicitly removed.

## 9. Demonstration Scope and Limitations

The demonstration represents the completed academic project implementation.

The following distinctions should be maintained:

- Batch-processing products and dashboard workflows have been implemented and tested.
- The basic Kafka-to-Flink-to-HDFS processing path has been demonstrated.
- Advanced streaming validation remains deferred.
- The upload workflow stores files in HDFS staging; it does not automatically trigger the complete batch-processing pipeline.
- The platform uses a single NameNode and DataNode configuration and does not demonstrate high availability.

## 10. Conclusion

TrafficFlow demonstrates an integrated big data platform combining distributed storage, batch processing, streaming analytics, reusable data products and an interactive web application.

This guide provides a practical sequence for starting the platform and demonstrating its main capabilities. The accompanying screenshots and technical evidence provide visual and operational support for the project evaluation.