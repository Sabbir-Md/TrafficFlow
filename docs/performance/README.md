# TrafficFlow Performance Evaluation

## 1. Overview

This document summarizes the performance experiments conducted during the development of TrafficFlow.

The evaluation focuses on two areas:

1. Storage-format comparison: CSV, JSON and Parquet.
2. Partitioning comparison: partitioned versus unpartitioned Parquet.

The experiments use a sample of the cleaned NYC Yellow Taxi dataset to compare storage size, write performance, read performance and filtered-query performance.

The detailed benchmark results are recorded in [`docs/benchmarking.md`](../benchmarking.md).

## 2. Experimental Dataset

The storage-format and partitioning experiments used the following dataset:

| Property | Value |
|---|---:|
| Dataset | NYC Yellow Taxi |
| Sample size | 10% |
| Number of rows | 295,903 |
| Random seed | 42 |
| Partition column | `pickup_hour` |

Using the same dataset for each experiment provides a consistent basis for comparing the measured results.

## 3. Storage Format Comparison

Three storage formats were evaluated:

- CSV
- JSON
- Parquet

### 3.1 Benchmark Results

| Metric | CSV | JSON | Parquet |
|---|---:|---:|---:|
| File size (MB) | 46.204 | 178.801 | 7.148 |
| Write time (s) | 2.293 | 1.990 | 4.923 |
| Read time (s) | 4.494 | 2.839 | 0.815 |

### 3.2 Storage Efficiency

Parquet produced the smallest output:

- Approximately 84.5% smaller than CSV.
- Approximately 96% smaller than JSON.

This demonstrates the storage-efficiency advantage of columnar storage for the tested dataset.

### 3.3 Read and Write Performance

Parquet achieved the fastest read time at 0.815 seconds.

However, its write time was 4.923 seconds, making it the slowest format to write in this experiment.

JSON was faster to write than both CSV and Parquet in this particular run, while CSV had the slowest read time.

The results demonstrate that storage-format selection involves a trade-off between write performance, read performance and storage requirements.

### 3.4 Evaluation

Parquet is the preferred format for TrafficFlow's analytical data products because of its smaller storage footprint and faster read performance in this experiment.

These characteristics are useful for Spark-based analytical workloads, where data is frequently read for transformations, aggregation and reporting.

## 4. Partitioning Performance

A second experiment compared partitioned and unpartitioned Parquet storage.

The dataset contained 295,903 rows and used `pickup_hour` as the partition column.

### 4.1 Benchmark Results

| Metric | Partitioned Parquet | Unpartitioned Parquet |
|---|---:|---:|
| Storage size (MB) | 10.939 | 7.167 |
| Write time (s) | 8.230 | 1.393 |
| Full-scan time (s) | 1.985 | 0.430 |
| Filtered-query time (s) | 0.216 | 0.726 |

The filtered query selected records where:

`pickup_hour = 17`

It returned 20,612 rows.

### 4.2 Observations

**Storage size**

Partitioned Parquet required more storage because the output was distributed across partition directories and associated files.

**Write performance**

Partitioned Parquet took longer to write than unpartitioned Parquet in this experiment.

**Full-scan performance**

Unpartitioned Parquet performed better for the full-dataset scan.

**Filtered-query performance**

Partitioned Parquet performed better for the selected-hour query. Partition pruning allowed the query to avoid scanning unrelated partitions.

### 4.3 Evaluation

Partitioning can improve query performance when workloads frequently filter on the partition column.

However, partitioning also introduces additional write and storage overhead.

For TrafficFlow, partitioning should therefore be applied selectively, based on expected query patterns and dataset size, rather than automatically to every data product.

## 5. Performance Considerations in TrafficFlow

The project uses several design choices to support analytical performance.

### 5.1 Columnar Storage

Parquet is used for analytical data products because it provides:

- Efficient storage through columnar representation and compression.
- Faster reads in the measured experiment.
- Compatibility with Apache Spark and PyArrow.
- Support for analytical queries that access selected columns.

### 5.2 Distributed Processing

Apache Spark performs distributed data processing and aggregation.

This allows TrafficFlow to process larger datasets using a distributed execution engine instead of relying exclusively on local in-memory processing.

### 5.3 Data Product Reuse

TrafficFlow publishes reusable Gold-layer data products, including traffic features, hourly traffic aggregates, taxi analytical outputs and streaming window metrics.

The dashboard consumes these published products instead of independently rebuilding the underlying data-processing pipelines for each visualization.

### 5.4 Dashboard Optimizations

The Streamlit application includes several practical optimizations:

- Analytics loads the selected analytical section rather than loading every section at once.
- Uploaded dataset analysis uses bounded samples.
- Dashboard aggregation combines compatible grouping operations.
- Hourly chart data is cached and display points are reduced when necessary.
- Dataset schema information is cached per product.

These optimizations reduce unnecessary data loading and repeated computation during dashboard interaction.

## 6. Limitations

The benchmark results should be interpreted in the context of the experiment.

- The experiments used a 10% sample of the cleaned NYC Yellow Taxi dataset.
- Each result represents an experimental run, not a universal performance guarantee.
- Performance can vary with hardware, storage configuration, data distribution and system load.
- Partitioning benefits depend on query patterns and partition-column selection.
- The experiments do not establish performance at every possible production-scale dataset size.
- Dashboard optimizations have been implemented, but a separate controlled cold-cache versus warm-cache timing study has not been completed.

The results are therefore useful for guiding design decisions within this academic project, but should not be treated as a comprehensive performance evaluation of all workloads.

## 7. Conclusion

The experiments show that Parquet provides the best overall storage choice among the three tested formats for TrafficFlow's analytical workloads. It produced the smallest files and fastest read performance, although its write performance was slower in the measured run.

The partitioning experiment showed that partitioning can improve selective queries when filters match the partition column. However, it also increases storage and write overhead and may reduce full-scan performance.

TrafficFlow therefore uses Parquet for analytical data products and applies performance optimizations according to the expected workload.

Overall, the experiments provide practical evidence for the project's storage-format and query-design decisions.v