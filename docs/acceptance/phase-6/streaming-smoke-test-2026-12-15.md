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
| Flink job state | RUNNING at last inspection | PASS |
| Kafka input | 2 messages available | PASS |
| Window operator input | 2 records | PASS |
| Window operator output | 1 record | PASS |
| Event-time timer | 1 fired | PASS |
| Metrics sink writer | 1 record received | PASS |
| Metrics sink commit | 1 successful committable | PASS |
| Late-event sink writer | 0 records | PASS |
| Late-event sink commits | 0 successful committables | PASS |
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

## 6. Checkpoint Verification

The Flink checkpoint endpoint reported five checkpoints in total at the observed inspection:

- Completed: 4
- Failed: 1
- In progress: 0

Checkpoint IDs 4 and 5 were individually inspected and both reported COMPLETED.

The failed checkpoint ID was not identified during this test, so checkpointing should be described as operational with successful checkpoints observed, rather than claiming every checkpoint succeeded.

## 7. Scope and Limitations

The following capabilities were verified:

- Kafka event availability and Flink ingestion.
- Five-minute event-time window processing.
- Watermark progression to the window operator.
- Metrics Parquet sink writing and successful commit.
- Valid HDFS Parquet output.

The following capabilities were not fully tested:

- Sustained streaming under continuous input.
- Deliberate late-event routing and late-event output.
- Recovery after a TaskManager or JobManager failure.
- Processing of multiple completed windows.

The second input event remained in a window that had not closed at the time of inspection. This is not evidence of a processing failure.

## 8. Final Assessment

**Result: PASSED — Core Flink streaming smoke test.**

The test demonstrated that traffic events could reach the Flink application, be processed by the five-minute event-time window operator, and produce a valid Parquet metrics record committed to HDFS.

This result provides acceptance evidence for the core Kafka → Flink → HDFS streaming integration. It does not constitute full production-readiness or resilience testing.

---

**Evidence location:** `docs/evidence/phase-6-flink-smoke-test/`

**Report prepared:** 15 December 2026