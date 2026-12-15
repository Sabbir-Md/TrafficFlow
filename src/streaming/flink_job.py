
import json
import logging
import os
from datetime import datetime, timezone
from typing import Iterable

from pyflink.common import Configuration, Duration, Row, Time, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import (
    TimestampAssigner,
    WatermarkStrategy,
)
from pyflink.datastream import OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors.file_system import (
    FileSink,
    OutputFileConfig,
    RollingPolicy,
)
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.formats.parquet import ParquetBulkWriters
from pyflink.datastream.functions import MapFunction, ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.table import DataTypes


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "traffic-events")
KAFKA_GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID", "trafficflow-flink-window-metrics"
)

HDFS_OUTPUT_PATH = os.getenv(
    "HDFS_OUTPUT_PATH",
    "hdfs://namenode:9000/trafficflow/products/gold/"
    "traffic_window_metrics_v1",
)

HDFS_LATE_EVENTS_PATH = os.getenv(
    "HDFS_LATE_EVENTS_PATH",
    "hdfs://namenode:9000/trafficflow/streaming/late_traffic_events",
)

WATERMARK_DELAY_SECONDS = 30
WINDOW_SIZE_MINUTES = 5
CHECKPOINT_INTERVAL_MS = 60_000

JOBMANAGER_HOST = os.getenv(
    "JOBMANAGER_HOST", "flink-jobmanager"
)
JOBMANAGER_RPC_PORT = int(
    os.getenv("JOBMANAGER_RPC_PORT", "6123")
)
JOBMANAGER_REST_PORT = int(
    os.getenv("JOBMANAGER_REST_PORT", "8081")
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("trafficflow.flink")


# ---------------------------------------------------------------------
# DataStream type information
# ---------------------------------------------------------------------

EVENT_FIELD_NAMES = [
    "event_id",
    "event_time",
    "traffic_volume",
    "source",
]

EVENT_TYPE_INFO = Types.ROW_NAMED(
    EVENT_FIELD_NAMES,
    [
        Types.STRING(),
        Types.SQL_TIMESTAMP(),
        Types.LONG(),
        Types.STRING(),
    ],
)

METRIC_FIELD_NAMES = [
    "window_start",
    "window_end",
    "source",
    "event_count",
    "avg_traffic_volume",
    "min_traffic_volume",
    "max_traffic_volume",
    "total_traffic_volume",
]

METRIC_TYPE_INFO = Types.ROW_NAMED(
    METRIC_FIELD_NAMES,
    [
        Types.SQL_TIMESTAMP(),
        Types.SQL_TIMESTAMP(),
        Types.STRING(),
        Types.LONG(),
        Types.DOUBLE(),
        Types.LONG(),
        Types.LONG(),
        Types.LONG(),
    ],
)


# ---------------------------------------------------------------------
# Parquet schemas
# ---------------------------------------------------------------------

EVENT_PARQUET_SCHEMA = DataTypes.ROW(
    [
        DataTypes.FIELD("event_id", DataTypes.STRING()),
        DataTypes.FIELD(
            "event_time",
            DataTypes.TIMESTAMP(3).bridged_to("java.sql.Timestamp"),
        ),
        DataTypes.FIELD("traffic_volume", DataTypes.BIGINT()),
        DataTypes.FIELD("source", DataTypes.STRING()),
    ]
)

METRIC_PARQUET_SCHEMA = DataTypes.ROW(
    [
        DataTypes.FIELD(
            "window_start",
            DataTypes.TIMESTAMP(3).bridged_to("java.sql.Timestamp"),
        ),
        DataTypes.FIELD(
            "window_end",
            DataTypes.TIMESTAMP(3).bridged_to("java.sql.Timestamp"),
        ),
        DataTypes.FIELD("source", DataTypes.STRING()),
        DataTypes.FIELD("event_count", DataTypes.BIGINT()),
        DataTypes.FIELD("avg_traffic_volume", DataTypes.DOUBLE()),
        DataTypes.FIELD("min_traffic_volume", DataTypes.BIGINT()),
        DataTypes.FIELD("max_traffic_volume", DataTypes.BIGINT()),
        DataTypes.FIELD("total_traffic_volume", DataTypes.BIGINT()),
    ]
)


# ---------------------------------------------------------------------
# Event parsing and validation
# ---------------------------------------------------------------------

class ParseTrafficEvent(MapFunction):
    """Parse and validate one Kafka JSON message."""

    def map(self, payload: str) -> Row:
        try:
            data = json.loads(payload)

            if not isinstance(data, dict):
                raise ValueError("Event JSON must contain an object")

            event_id = data.get("event_id")
            event_time = data.get("event_time")
            traffic_volume = data.get("traffic_volume")
            source = data.get("source", "trafficflow")

            if not isinstance(event_id, str) or not event_id.strip():
                raise ValueError("event_id must be a non-empty string")

            if not isinstance(event_time, str) or not event_time.strip():
                raise ValueError(
                    "event_time must be a non-empty ISO-8601 string"
                )

            if (
                isinstance(traffic_volume, bool)
                or not isinstance(traffic_volume, int)
                or traffic_volume < 0
            ):
                raise ValueError(
                    "traffic_volume must be a non-negative integer"
                )

            if not isinstance(source, str) or not source.strip():
                raise ValueError("source must be a non-empty string")

            parsed_time = datetime.fromisoformat(
                event_time.replace("Z", "+00:00")
            )

            if (
                parsed_time.tzinfo is None
                or parsed_time.utcoffset() is None
            ):
                raise ValueError("event_time must include a timezone")

            utc_time = (
                parsed_time.astimezone(timezone.utc)
                .replace(tzinfo=None)
            )

            return Row(
                event_id.strip(),
                utc_time,
                traffic_volume,
                source.strip(),
            )

        except Exception as exc:
            raise ValueError(
                f"Invalid traffic event: {exc}. Payload: {payload!r}"
            ) from exc


# ---------------------------------------------------------------------
# Event-time timestamp assignment
# ---------------------------------------------------------------------

class TrafficEventTimestampAssigner(TimestampAssigner):
    """Extract the UTC event timestamp in epoch milliseconds."""

    def extract_timestamp(self, event: Row, record_timestamp: int) -> int:
        event_time = event[1]

        return int(
            event_time.replace(tzinfo=timezone.utc).timestamp() * 1000
        )


# ---------------------------------------------------------------------
# Five-minute event-time window aggregation
# ---------------------------------------------------------------------

class TrafficWindowAggregator(ProcessWindowFunction):
    """Produce one aggregate row per window and source."""

    def process(
        self,
        key: str,
        context,
        elements: Iterable[Row],
    ):
        event_count = 0
        total_traffic = 0
        min_traffic = None
        max_traffic = None

        for event in elements:
            traffic_volume = event[2]

            event_count += 1
            total_traffic += traffic_volume

            if min_traffic is None or traffic_volume < min_traffic:
                min_traffic = traffic_volume

            if max_traffic is None or traffic_volume > max_traffic:
                max_traffic = traffic_volume

        if event_count == 0:
            return

        window = context.window()

        window_start = datetime.fromtimestamp(
            window.start / 1000,
            tz=timezone.utc,
        ).replace(tzinfo=None)

        window_end = datetime.fromtimestamp(
            window.end / 1000,
            tz=timezone.utc,
        ).replace(tzinfo=None)

        average_traffic = total_traffic / event_count

        yield Row(
            window_start,
            window_end,
            key,
            event_count,
            float(average_traffic),
            min_traffic,
            max_traffic,
            total_traffic,
        )


# ---------------------------------------------------------------------
# FileSink builders
# ---------------------------------------------------------------------

def build_parquet_sink(
    output_path: str,
    parquet_schema,
    prefix: str,
):
    """Create a checkpoint-aware Parquet FileSink."""

    writer_factory = ParquetBulkWriters.for_row_type(
        parquet_schema,
        utc_timestamp=True,
    )

    output_file_config = (
        OutputFileConfig.builder()
        .with_part_prefix(prefix)
        .with_part_suffix(".parquet")
        .build()
    )

    return (
        FileSink.for_bulk_format(output_path, writer_factory)
        .with_output_file_config(output_file_config)
        .with_rolling_policy(
            RollingPolicy.on_checkpoint_rolling_policy()
        )
        .build()
    )


# ---------------------------------------------------------------------
# Main Flink job
# ---------------------------------------------------------------------

def main():
    # Explicitly configure the remote Flink execution target.
    flink_config = Configuration()
    flink_config.set_string("execution.target", "remote")
    flink_config.set_string(
        "jobmanager.rpc.address", JOBMANAGER_HOST
    )
    flink_config.set_integer(
        "jobmanager.rpc.port", JOBMANAGER_RPC_PORT
    )
    flink_config.set_string(
        "rest.address", JOBMANAGER_HOST
    )
    flink_config.set_integer(
        "rest.port", JOBMANAGER_REST_PORT
    )

    env = StreamExecutionEnvironment.get_execution_environment(
        flink_config
    )
    env.set_parallelism(1)

    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)

    logger.info("Starting TrafficFlow Flink job")
    logger.info("Execution target: remote")
    logger.info("JobManager: %s:%s", JOBMANAGER_HOST, JOBMANAGER_RPC_PORT)
    logger.info("Kafka broker: %s", KAFKA_BOOTSTRAP_SERVERS)
    logger.info("Kafka topic: %s", KAFKA_TOPIC)
    logger.info("Metrics output: %s", HDFS_OUTPUT_PATH)
    logger.info("Late-event output: %s", HDFS_LATE_EVENTS_PATH)

    # Kafka source.
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_events = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "traffic-kafka-source",
    )

    # Parse and validate JSON messages.
    parsed_events = raw_events.map(
        ParseTrafficEvent(),
        output_type=EVENT_TYPE_INFO,
    )

    # Assign event timestamps and watermarks.
    watermark_strategy = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(
            Duration.of_seconds(WATERMARK_DELAY_SECONDS)
        )
        .with_timestamp_assigner(
            TrafficEventTimestampAssigner()
        )
    )

    timestamped_events = parsed_events.assign_timestamps_and_watermarks(
        watermark_strategy
    )

    # Route late events to a separate side output.
    late_events_tag = OutputTag(
        "late-traffic-events",
        Types.ROW_NAMED(
            ["event_id", "event_time", "traffic_volume", "source"],
            [
                Types.STRING(),
                Types.SQL_TIMESTAMP(),
                Types.LONG(),
                Types.STRING(),
            ],
        ),
    )

    windowed_events = (
        timestamped_events
        .key_by(lambda event: event[3], key_type=Types.STRING())
        .window(
            TumblingEventTimeWindows.of(
                Time.minutes(WINDOW_SIZE_MINUTES)
            )
        )
        .allowed_lateness(0)
        .side_output_late_data(late_events_tag)
    )

    # Aggregate completed event-time windows.
    aggregated_metrics = windowed_events.process(
        TrafficWindowAggregator(),
        output_type=METRIC_TYPE_INFO,
    )

    # Metrics Parquet sink.
    metrics_sink = build_parquet_sink(
        HDFS_OUTPUT_PATH,
        METRIC_PARQUET_SCHEMA,
        "traffic-window-metrics",
    )

    aggregated_metrics.sink_to(metrics_sink).name(
        "traffic-window-metrics-parquet-sink"
    )

    # Late-events Parquet sink.
    late_events = aggregated_metrics.get_side_output(
        late_events_tag
    )

    late_events_sink = build_parquet_sink(
        HDFS_LATE_EVENTS_PATH,
        EVENT_PARQUET_SCHEMA,
        "late-traffic-events",
    )

    late_events.sink_to(late_events_sink).name(
        "late-traffic-events-parquet-sink"
    )

    logger.info("Submitting TrafficFlow Flink job")

    env.execute("TrafficFlow Five-Minute Window Aggregation")


if __name__ == "__main__":
    main()
