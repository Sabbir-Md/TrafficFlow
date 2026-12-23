# TrafficFlow — Flink Streaming Smoke Test Report

## 1. Test Information

| Field | Details |
|---|---|
| Project | TrafficFlow — Smart City Traffic Data Platform |
| Test | Phase 6 — Flink Streaming Smoke Test |
| Date | 15 December 2026 |
| Flink job | TrafficFlow Five-Minute Window Aggregation |
| Job ID | `68f0152fb10027846ce29e492964c412` |
| Execution mode | Remote submission to standalone Flink cluster |
| Result | **PASSED — Core processing path verified** |

## 2. Test Objective

Verify that traffic events published to Kafka can be consumed by the Flink streaming application, processed through five-minute event-time window aggregation, and successfully written as a Parquet product to HDFS.

## 3. Test Environment

- Flink / PyFlink: 2.3.1
- Kafka topic: `traffic-events`
- Kafka bootstrap server inside Docker: `kafka:19092`
- HDFS NameNode: `namenode:9000`
- Flink REST API: `http://localhost:8081`
- Job parallelism: 1
- TaskManager slots: 1

## 4. Test Results

| Verification | Observed result | Status |
|---|---|---|
| Remote Flink submission | Job accepted with Job ID recorded above | PASS |
| Flink job state | RUNNING at the recorded inspection on 15 December 2026; historical observation only | OBSERVED |
| Kafka input | 2 messages available | PASS |
| Window operator input | 2 records | PASS |
| Window operator output | 1 record | PASS |
| Event-time timer | 1 fired | PASS |
| Metrics sink writer | 1 record received | PASS |
| Metrics sink commit | 1 successful committable | PASS |
| Late-event sink writer | 0 records during this smoke run; no deliberate late event was tested | NOT TESTED |
| Late-event sink commits | 0 successful committables because no late-event output was tested | NOT TESTED |
| HDFS Parquet output | Valid Parquet file, 1 row | PASS |
| Job exception history | No recorded exceptions | PASS |

## 5. HDFS Output

Product:

`traffic_window_metrics_v1`

Output directory:

`/trafficflow/products/gold/traffic_window_metrics_v1/cli_run_20261215/`

Verified Parquet file:

`2026-12-15--13/traffic-window-metrics-ece8e3cc-bd3d-4f19-afd4-3338a6e72495-0.parquet`

File size: 2,058 bytes.

The file was read directly from HDFS using Python, PyArrow, and a binary-safe Docker subprocess capture.

### Verified output record

| Column | Value |
|---|---|
| window_start | 2026-12-13 07:00:00 |
| window_end | 2026-12-13 07:05:00 |
| source | trafficflow-smoke-test |
| event_count | 1 |
| avg_traffic_volume | 3250.0 |
| min_traffic_volume | 3250 |
| max_traffic_volume | 3250 |
| total_traffic_volume | 3250 |

Total output rows: **1**

The Parquet file was successfully parsed by PyArrow, confirming that the output is readable and structurally valid.

## 6. Checkpoint Evidence

The Flink checkpoint endpoint reported five checkpoints at the recorded inspection:

- Completed: 4
- Failed: 1
- In progress: 0

Checkpoint IDs 4 and 5 were individually inspected and reported COMPLETED. The failed checkpoint ID was not identified. This demonstrates that successful checkpoints were created during the smoke run; it does not demonstrate checkpoint restoration or recovery after a TaskManager or JobManager failure. Failure-recovery testing is deferred.

## 7. Scope and Limitations

The following capabilities were verified in the core smoke test:

- Kafka event availability and Flink ingestion.
- Five-minute event-time window processing.
- Watermark progression to the window operator.
- Metrics Parquet sink writing and successful commit.
- Valid HDFS Parquet output.

The following advanced validations are intentionally deferred and were not part of this core smoke-test result:

- Deliberate late-event routing and late-event output.
- Sustained streaming under continuous input.
- Recovery after a TaskManager or JobManager failure, including checkpoint restoration.

The second input event remained in a window that had not closed at the time of inspection. This is not evidence of a processing failure.

## 8. Final Assessment

**Result: PASSED — Core Flink streaming smoke test.**

The dated evidence demonstrates Kafka event availability and Flink ingestion, five-minute event-time window aggregation, a successful metrics-sink commit, and a readable Parquet output record in HDFS.

This assessment applies to the core Kafka → Flink → HDFS smoke-test path only. Late-event routing, sustained streaming, and failure recovery/checkpoint restoration are intentionally deferred and are not claimed as passed.

---

**Evidence location:** `docs/acceptance/phase-6/evidence/`

**Report prepared:** 15 December 2026
