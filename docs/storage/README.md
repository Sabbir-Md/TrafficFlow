# TrafficFlow Storage Architecture

## 1. Overview

TrafficFlow uses the Hadoop Distributed File System (HDFS) as its distributed storage layer.

HDFS provides persistent storage for source datasets, intermediate processing outputs, published analytical data products and user-uploaded files.

The storage architecture is integrated with Apache Spark for batch processing and Apache Flink for streaming analytics.

The project uses Hadoop 3.5.0 and Docker Compose to run its distributed storage services.

## 2. Storage Architecture

The HDFS deployment consists of:

| Component | Responsibility |
|---|---|
| NameNode | Manages filesystem metadata and namespace information |
| DataNode | Stores the actual data blocks |
| HDFS Client | Provides application-level access to HDFS |
| Storage Manager | Supports storage operations |
| Metadata Manager | Maintains data-product metadata |

The deployment uses one NameNode and one DataNode.

This configuration demonstrates distributed storage integration but does not provide high availability.

## 3. HDFS Directory Structure

TrafficFlow organizes its data using separate directories for processing layers and operational purposes.

The main HDFS structure is:

```text
/trafficflow/
├── raw/
├── silver/
├── products/
│   └── gold/
├── staging/
│   └── uploads/
├── streaming/
│   └── late_traffic_events/
├── flink/
│   └── checkpoints/
├── benchmarks/
├── analytics/
│   └── spark/
└── test/
```

### 3.1 Raw Layer

The Raw layer stores ingested source data before transformation.

It preserves the original input datasets used by the processing workflows.

### 3.2 Silver Layer

The Silver layer stores cleaned and transformed datasets.

It contains data prepared for integration, feature engineering and analytical processing.

### 3.3 Gold Layer

The Gold layer stores curated and reusable analytical data products.

Examples include:

- `traffic_features_v1`
- `traffic_hourly_v1`
- `road_image_manifest_v1`
- `traffic_window_metrics_v1`
- Taxi analytical products.

### 3.4 Staging Layer

The staging area stores files uploaded through the Streamlit application.

Upload paths follow this structure:

```text
/trafficflow/staging/uploads/<uuid>/<filename>
```

Uploaded files remain separate from published Gold data products. Uploading a file does not automatically overwrite or publish an existing analytical product.

### 3.5 Streaming and Checkpoint Directories

The streaming directory is reserved for late-event output.

The Flink checkpoint directory stores streaming job checkpoint data:

```text
/trafficflow/flink/checkpoints
```

The late-event routing path is configured, but successful late-event routing has not yet been demonstrated.

## 4. Data-Product Metadata

TrafficFlow includes a Metadata Manager to maintain information about published data products.

The metadata catalogue records information such as:

- Product name and version.
- Storage layer.
- File format.
- Storage paths.
- File size and row count.
- Column information.
- SHA-256 checksum.
- Parquet schema.
- Publication timestamp.
- Product status.

This metadata helps users and application components discover and understand available analytical products.

## 5. Storage Formats

TrafficFlow uses different storage formats according to the purpose of the data.

| Format | Purpose |
|---|---|
| CSV | Source datasets, input and exported data |
| JSON | Structured data exchange and benchmark comparison |
| Parquet | Curated analytical data products |

Parquet is the preferred format for analytical products because it provides columnar storage and efficient analytical reads.

The storage-format and partitioning experiments are documented in [`../benchmarking.md`](../benchmarking.md).

## 6. Integration with Processing Engines

### 6.1 Apache Spark

Apache Spark integrates with HDFS to read source datasets, perform distributed transformations and publish analytical data products.

The batch-processing workflow uses the Raw, Silver and Gold storage layers.

### 6.2 Apache Flink

Apache Flink processes traffic events received from Kafka.

The five-minute window aggregation produces streaming metrics and writes Parquet output to:

```text
hdfs://namenode:9000/trafficflow/products/gold/traffic_window_metrics_v1
```

Flink checkpoint data is stored under:

```text
hdfs://namenode:9000/trafficflow/flink/checkpoints
```

Further information is available in [`../streaming/README.md`](../streaming/README.md).

### 6.3 Streamlit Application

The Streamlit application accesses published data products for dashboard visualisation and analytical queries.

It also supports CSV and Parquet uploads to the HDFS staging directory and CSV exports of available published products.

## 7. HDFS Access and Verification

The HDFS filesystem is accessed using the configured NameNode endpoint:

```text
hdfs://namenode:9000
```

The following commands can be used to inspect the filesystem from the NameNode container.

### List the TrafficFlow Directory

```powershell
docker exec trafficflow-namenode hdfs dfs -ls /trafficflow
```

### Inspect Gold Products

```powershell
docker exec trafficflow-namenode hdfs dfs -ls /trafficflow/products/gold
```

### Inspect Staging Uploads

```powershell
docker exec trafficflow-namenode hdfs dfs -ls -R /trafficflow/staging/uploads
```

### Check HDFS Capacity

```powershell
docker exec trafficflow-namenode hdfs dfs -df -h /
```

These commands provide basic filesystem inspection and verification.

## 8. Storage and Data Integrity

TrafficFlow uses several mechanisms to support data integrity:

- HDFS filesystem operations for distributed storage.
- Structured data products with defined schemas.
- Metadata records for published products.
- SHA-256 checksums in the metadata catalogue.
- Parquet schema and output validation.
- Separate staging paths for user uploads.
- HDFS output validation for the demonstrated Flink streaming result.

The HDFS deployment uses replication factor 1 in the current single-DataNode configuration. It is therefore not fault-tolerant against DataNode loss.

## 9. Testing and Validation

Storage functionality is covered by the project's automated tests and integration checks.

The latest recorded full project test run completed with:

| Result | Count |
|---|---:|
| Passed | 194 |
| Failed | 0 |
| Skipped | 0 |

Additional storage validation includes:

- HDFS directory and permission inspection.
- Published data-product verification.
- Parquet output validation.
- Uploaded-file staging verification.
- Metadata and schema checks.

The test result above refers to the completed recorded test run.

## 10. Limitations

The current storage implementation has the following limitations:

- The HDFS deployment uses a single NameNode and DataNode.
- Replication factor 1 does not provide redundant data copies.
- High availability and automatic failover are not configured.
- Uploaded datasets remain in staging and require separate processing before becoming published analytical products.
- Advanced streaming late-event routing has not yet been validated.

These limitations are acceptable within the scope of the academic project.

## 11. Conclusion

The HDFS storage architecture provides the foundation for TrafficFlow's batch-processing, streaming and analytical workflows.

By organizing datasets into Raw, Silver, Gold and Staging areas, the platform separates source data, processed data, reusable analytical products and user uploads.

Integration with Spark, Flink and Streamlit demonstrates how distributed storage supports the complete TrafficFlow data-processing and analytics workflow.
