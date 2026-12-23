# TrafficFlow Streaming Documentation

## 1. Overview

TrafficFlow implements a real-time streaming pipeline using Apache Kafka and Apache Flink.

The streaming pipeline demonstrates how traffic event messages can be ingested, processed using event-time window aggregation, and published as reusable analytical data products in Hadoop Distributed File System (HDFS).

The implementation forms part of Phase 6 of the TrafficFlow project.

## 2. Streaming Architecture

The streaming pipeline consists of the following components:

| Component | Responsibility |
|---|---|
| Traffic event producer | Generates and publishes traffic event messages |
| Apache Kafka | Receives and stores incoming event messages |
| `traffic-events` topic | Provides the input stream for Flink |
| Apache Flink JobManager | Coordinates the streaming job |
| Apache Flink TaskManager | Executes streaming operations |
| HDFS | Stores the generated Parquet output |

### Streaming workflow

```mermaid
flowchart TD
    A["Traffic Event Producer"] --> B["Apache Kafka"]
    B --> C["traffic-events Topic"]
    C --> D["Apache Flink"]
    D --> E["Event-Time Processing"]
    E --> F["Watermark: 30 Seconds"]
    F --> G["Five-Minute Tumbling Windows"]
    G --> H["Traffic Aggregation"]
    H --> I["Parquet Output"]
    I --> J[("HDFS Gold Layer")]
```

## 3. Kafka Configuration

Apache Kafka is used as the event ingestion and messaging layer.

The project uses Kafka in KRaft mode.

| Configuration | Value |
|---|---|
| Kafka version | 4.4.0 |
| Topic | `traffic-events` |
| Partitions | 1 |
| Replication factor | 1 |
| Internal broker address | `kafka:19092` |
| Host producer address | `localhost:9092` |

The producer publishes traffic event messages to the configured topic. Flink consumes these messages for downstream processing.

## 4. Flink Configuration

Apache Flink performs the real-time processing operations.

| Configuration | Value |
|---|---|
| Flink version | 2.3.1 |
| PyFlink version | 2.3.1 |
| Java version | Java 17 |
| Processing model | Event-time processing |
| Window type | Tumbling window |
| Window duration | 5 minutes |
| Watermark delay | 30 seconds |
| Checkpoint interval | 60 seconds |

The streaming job is named:

`TrafficFlow Five-Minute Window Aggregation`

The implementation uses a Kafka source and an HDFS-compatible output sink.

## 5. Window Aggregation

TrafficFlow groups incoming traffic events into five-minute event-time windows.

For each window and source, the pipeline calculates:

| Metric | Description |
|---|---|
| `window_start` | Beginning of the aggregation window |
| `window_end` | End of the aggregation window |
| `source` | Event source identifier |
| `event_count` | Number of events in the window |
| `avg_traffic_volume` | Average traffic volume |
| `min_traffic_volume` | Minimum traffic volume |
| `max_traffic_volume` | Maximum traffic volume |
| `total_traffic_volume` | Sum of traffic volume |

The watermark delay allows the event-time pipeline to account for events that arrive behind their event timestamps within the configured lateness boundary.

## 6. Streaming Data Product

The resulting analytical output is published as:

`traffic_window_metrics_v1`

**Storage format:** Parquet

**HDFS output base:**

```text
hdfs://namenode:9000/trafficflow/products/gold/traffic_window_metrics_v1
```

The product follows the project's data product approach and provides structured streaming metrics for downstream analytics.

The product's logical primary key is:

```text
(window_start, source)
```

## 7. Checkpointing

Flink checkpointing is configured with a 60-second interval.

The checkpoint storage location is:

```text
hdfs://namenode:9000/trafficflow/flink/checkpoints
```

Checkpointing provides a mechanism for capturing job state. However, the project's recorded smoke-test evidence does not demonstrate a complete failure-and-restore cycle.

Therefore, checkpoint configuration should not be interpreted as proof that failure recovery has been fully validated.

## 8. Streaming Smoke Test

A basic streaming smoke test was conducted on 15 December 2026.

The test demonstrated the principal Kafka-to-Flink-to-HDFS processing path.

| Validation item | Recorded result |
|---|---|
| Flink job submission | Successful |
| Job execution | Running at recorded inspection |
| Kafka input | Two messages available in the test |
| Window operator input | 2 records |
| Window operator output | 1 record |
| Timer fired | 1 |
| Sink writer records | 1 |
| Sink commit | 1 successful |
| Parquet output | Generated and validated |
| Validated output rows | 1 |

The validated Parquet output contained a five-minute window with the following recorded values:

| Field | Value |
|---|---|
| Source | `trafficflow-smoke-test` |
| Event count | 1 |
| Average traffic volume | 3,250 |
| Minimum traffic volume | 3,250 |
| Maximum traffic volume | 3,250 |
| Total traffic volume | 3,250 |

The generated Parquet file was checked for valid file structure and successfully read during validation.

## 9. Deferred Validation

The project prioritised demonstrating the basic streaming pipeline before proceeding to the dashboard and final documentation.

The following advanced validation activities were deferred:

- **Late-event routing:** Deliberately generating late events and verifying their routing to the separate late-event output.
- **Sustained streaming:** Running a longer continuous stream and evaluating its behaviour over time.
- **Failure recovery:** Simulating a job failure and validating restoration from checkpoint or savepoint state.

These activities are not reported as completed or passed.

## 10. Evidence and References

The streaming acceptance evidence is maintained under:

```text
docs/acceptance/phase-6/
```

Main smoke-test report:

```text
docs/acceptance/phase-6/streaming-smoke-test-2026-12-15.md
```

Supporting evidence:

```text
docs/acceptance/phase-6/evidence/
├── logs/
│   ├── 01-flink-job-submission.txt
│   ├── 02-flink-job-running.txt
│   ├── 03-flink-operator-metrics.txt
│   ├── 04-flink-sink-metrics.txt
│   └── 05-hdfs-parquet-validation.txt
└── screenshots/
```

The logs and screenshots provide the recorded evidence for job submission, execution, operator metrics, sink metrics, and Parquet output validation.

## 11. Conclusion

The TrafficFlow streaming implementation demonstrates the integration of Kafka, Flink, and HDFS in a real-time data processing workflow.

The pipeline consumes traffic events, performs five-minute event-time window aggregation, and publishes the resulting metrics as a Parquet data product.

The basic streaming path was successfully demonstrated through the recorded smoke test. Advanced streaming validation remains documented as deferred work.