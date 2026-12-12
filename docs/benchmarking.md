# TrafficFlow Benchmarking Report

## 1. Overview

This document records the storage-format and partitioning benchmarks conducted for the TrafficFlow Big Data platform.

The experiments use a 10% sample of the cleaned NYC Yellow Taxi dataset to evaluate:

1. Storage efficiency and read/write performance across CSV, JSON, and Parquet.
2. The impact of partitioning Parquet data by `pickup_hour` on write performance, full scans, and filtered queries.

The purpose is to support evidence-based storage and processing decisions for the platform.

## 2. Benchmark Environment and Dataset

| Property | Value |
|---|---|
| Source dataset | Cleaned NYC Yellow Taxi data |
| Source rows | 2,962,151 |
| Sample percentage | 10% |
| Sample rows | 295,903 |
| Random seed | 42 |
| Partition column | `pickup_hour` |
| Storage format | Parquet with Snappy compression |
| Processing framework | Apache Spark (PySpark) |
| Storage target | HDFS |

The same sampled dataset was used for the relevant comparisons to maintain consistency.

## 3. Storage Format Benchmark

### 3.1 Results

The following results compare CSV, JSON, and Parquet using the same 295,903-row sample.

| Metric | CSV | JSON | Parquet |
|---|---:|---:|---:|
| Output size (bytes) | 48,448,775 | 187,486,622 | 7,494,771 |
| Output size (MB) | 46.204 | 178.801 | 7.148 |
| Write time (seconds) | 2.293 | 1.990 | 4.923 |
| Read time (seconds) | 4.494 | 2.839 | 0.815 |

### 3.2 Analysis

**Storage efficiency**

Parquet produced the smallest output:

- Approximately 84.5% smaller than CSV.
- Approximately 96.0% smaller than JSON.

This demonstrates the storage-efficiency advantage of compressed, columnar storage for this dataset.

**Write performance**

Parquet had a longer write time in this experiment:

- CSV: 2.293 seconds.
- JSON: 1.990 seconds.
- Parquet: 4.923 seconds.

This indicates that Parquet's storage benefits came with additional write overhead in this particular test.

**Read performance**

Parquet provided the fastest read performance:

- CSV: 4.494 seconds.
- JSON: 2.839 seconds.
- Parquet: 0.815 seconds.

Parquet was approximately 5.5 times faster to read than CSV and 3.5 times faster than JSON in this test.

### 3.3 Conclusion

Parquet is the preferred storage format for TrafficFlow's analytical datasets because of its substantially smaller storage footprint and faster read performance.

CSV and JSON remain useful for interoperability, data exchange, and inspection, but Parquet is better suited to repeated analytical processing.

## 4. Partitioning Benchmark

### 4.1 Objective

This experiment evaluates whether partitioning the taxi dataset by `pickup_hour` improves query performance.

Two Parquet layouts were compared:

- **Unpartitioned:** All records stored without a partition column directory structure.
- **Partitioned:** Records stored in separate HDFS directories based on `pickup_hour`.

The benchmark used the same 295,903-row sample for both layouts.

### 4.2 Results

| Metric | Unpartitioned Parquet | Partitioned by `pickup_hour` |
|---|---:|---:|
| Rows | 295,903 | 295,903 |
| Output size (MB) | 7.167 | 10.939 |
| Write time (seconds) | 1.393 | 8.230 |
| Full scan time (seconds) | 0.430 | 1.985 |
| Filtered rows (`pickup_hour = 17`) | 20,612 | 20,612 |
| Filtered query time (seconds) | 0.726 | 0.216 |
| Partition pruning | No | Yes |

### 4.3 Analysis

**Write performance**

Partitioning increased write time from 1.393 seconds to 8.230 seconds.

The partitioned write took approximately 5.9 times longer. This overhead is associated with creating and writing multiple partition directories and files.

**Storage overhead**

The partitioned dataset occupied 10.939 MB compared with 7.167 MB for the unpartitioned dataset.

This represents approximately 52.6% additional storage in this experiment.

**Full scan performance**

The unpartitioned dataset completed a full scan in 0.430 seconds, while the partitioned dataset took 1.985 seconds.

For this workload, partitioning did not improve full-scan performance.

**Filtered query performance**

The filtered query selected records where `pickup_hour = 17`.

Both layouts returned exactly 20,612 rows.

- Unpartitioned query: 0.726 seconds.
- Partitioned query: 0.216 seconds.

The partitioned layout completed this filtered query approximately 3.4 times faster.

The benchmark also reported partition pruning as enabled for the partitioned layout and disabled for the unpartitioned layout.

### 4.4 Conclusion

Partitioning by `pickup_hour` improved the performance of the tested hour-specific query, but introduced additional write time and storage overhead.

Therefore, partitioning is beneficial when workloads frequently filter by the partition column. It is not automatically advantageous for full-table scans or workloads with few selective queries.

## 5. Overall Findings

The experiments demonstrate that storage and partitioning decisions should reflect the expected workload.

| Decision | Finding |
|---|---|
| Preferred analytical storage format | Parquet |
| Best storage efficiency | Parquet |
| Fastest read performance among tested formats | Parquet |
| Fastest write performance among tested formats | JSON in this experiment |
| Best layout for the tested full scan | Unpartitioned Parquet |
| Best layout for the tested `pickup_hour = 17` query | Partitioned Parquet |

For TrafficFlow, Parquet is recommended as the primary analytical storage format. Partitioning should be applied selectively when query patterns justify its additional write and storage costs.

## 6. Benchmark Output Locations

### Local benchmark reports

- `reports/benchmarks/storage_format_benchmark.json`
- `reports/benchmarks/partition_benchmark.json`

### HDFS storage-format outputs

- `/trafficflow/benchmarks/storage_formats/taxi_sample_10pct/csv`
- `/trafficflow/benchmarks/storage_formats/taxi_sample_10pct/json`
- `/trafficflow/benchmarks/storage_formats/taxi_sample_10pct/parquet`

### HDFS partitioning outputs

- `/trafficflow/benchmarks/partitioning/taxi_sample_10pct/sample_source`
- `/trafficflow/benchmarks/partitioning/taxi_sample_10pct/unpartitioned`
- `/trafficflow/benchmarks/partitioning/taxi_sample_10pct/partitioned_by_pickup_hour`

The HDFS benchmark outputs were verified using a recursive directory listing. The storage-format and unpartitioned outputs included HDFS `_SUCCESS` markers, and partitioned output directories were present.

## 7. Limitations

These measurements represent one experimental run using a 10% sample of the cleaned taxi dataset in the current development environment.

Results may vary with:

- Dataset size and data distribution.
- Number of partitions and files.
- Spark configuration and available resources.
- HDFS and container performance.
- Query selectivity and workload characteristics.

The results should therefore be interpreted as measurements of this particular setup, rather than universal performance guarantees.

## 8. Final Conclusion

The benchmarking stage provides practical evidence for two important TrafficFlow design decisions:

1. Use Parquet for analytical storage because it offers substantially better storage efficiency and read performance in the tested workload.
2. Use partitioning selectively, particularly for workloads that frequently filter on `pickup_hour`.

Both benchmark reports and their corresponding HDFS outputs are retained as reproducible project evidence.