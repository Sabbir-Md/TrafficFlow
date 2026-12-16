# TrafficFlow

## Smart City Traffic Data Platform

Final Project - Big Data Technologies and Applications

## Project Overview

TrafficFlow is a distributed traffic data engineering platform
designed for multi-source data ingestion, distributed storage,
batch processing, real-time stream processing, data quality
management, analytics and reusable data product publication.

The platform includes a web application for uploading datasets,
downloading published data products, viewing dataset details
and visualising processing results.

## Team Members

| Member | Role |
|--------|------|
| Sabbir | Team Leader, System Architect and Web Developer |
| Shaon | Batch Processing Engineer |
| Sahed | Streaming and Data Product Engineer |
| Foysal | Data Infrastructure Engineer |

## Technology Stack

- Python
- Apache Hadoop HDFS
- Apache Spark and PySpark
- Apache Kafka
- Apache Flink and PyFlink
- Streamlit
- Plotly
- Docker and Docker Compose
- Git and GitHub
- Pytest

## Data Sources

- UCI Metro Interstate Traffic Volume
- Open-Meteo Historical Weather API
- NYC TLC Trip Records
- KITTI Object Detection Dataset

## Required Data Products

1. traffic_hourly_v1
2. traffic_features_v1
3. road_image_manifest_v1
4. traffic_window_metrics_v1

## Development Branches

- main: Stable project releases
- develop: Integrated development
- feature/web-integration: Sabbir
- feature/batch-processing: Shaon
- feature/streaming-products: Sahed
- feature/data-infrastructure: Foysal

## Collaboration Rules

- Do not push directly to main.
- Develop features in dedicated feature branches.
- Create pull requests targeting develop.
- Test all changes before requesting a review.
- Document module configurations and execution instructions.
- Do not commit credentials or large datasets.
- Save evidence for completed acceptance criteria.

## Project Status

Phase 01 - Project Initialization

## Documentation

See the docs directory for architecture, data catalogue,
performance reports and demonstration instructions.

- [Benchmarking Report](docs/benchmarking.md) — Storage-format and partitioning performance evaluation using Apache Spark and HDFS.

## Python Environment Setup

### Prerequisites

- Python 3.12
- pip
- Git

### Create a Virtual Environment

```powershell
python -m venv .venv
```

Activate the environment on Windows:

```powershell
.venv\Scripts\Activate.ps1
```

### Install Dependencies

Install all required Python packages:

```powershell
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### Verify Installation

Check installed dependencies:

```powershell
python -m pip check
```

Run batch-processing tests:

```powershell
python -m pytest tests/batch -v
```

### Dependency Management

All required Python dependencies and their pinned versions are maintained in `requirements.txt`.

When adding a new Python dependency, update `requirements.txt` and document its purpose.

### Phase 6 — Streaming Processing

- [x] Kafka-to-Flink remote job submission
- [x] Five-minute event-time window aggregation smoke test
- [x] HDFS Parquet output generation and validation
- [x] Metrics sink commit verification
- [ ] Late-event routing validation
- [ ] Sustained streaming and failure-recovery testing

**Acceptance evidence:**
[Phase 6 Streaming Smoke Test Report](docs/acceptance/phase-6/streaming-smoke-test-2026-12-15.md)

**Supporting evidence:**
- Screenshots: `docs/acceptance/phase-6/evidence/screenshots/`
- Command outputs: `docs/acceptance/phase-6/evidence/logs/`
