from datetime import datetime, timezone
import importlib
from unittest.mock import MagicMock

import pandas as pd
import pytest
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.visualisation import uploaded_data


@pytest.fixture
def analytics_module():
    return importlib.import_module("src.visualisation.pages.analytics")


STAGING = "/trafficflow/staging/uploads"


def test_discovers_csv_and_parquet_metadata_without_reading_contents():
    client = MagicMock()
    client.exists.return_value = True
    client.list_directory.side_effect = [
        [
            {"pathSuffix": "9239d4a530874fa38dea0098524272fb", "type": "DIRECTORY"},
            {"pathSuffix": "not-an-upload-id", "type": "DIRECTORY"},
            {"pathSuffix": "root.csv", "type": "FILE"},
        ],
        [
            {
                "pathSuffix": "traffic.csv",
                "type": "FILE",
                "modificationTime": 1797661135086,
            },
            {
                "pathSuffix": "parts.parquet",
                "type": "FILE",
                "modificationTime": 1797661136000,
            },
            {"pathSuffix": "notes.txt", "type": "FILE"},
            {"pathSuffix": "nested", "type": "DIRECTORY"},
        ],
    ]

    result = uploaded_data.discover_uploaded_files(client)

    assert result == [
        {
            "filename": "parts.parquet",
            "format": "parquet",
            "hdfs_path": f"{STAGING}/9239d4a530874fa38dea0098524272fb/parts.parquet",
            "modification_time": "2026-12-19T06:18:56+00:00",
        },
        {
            "filename": "traffic.csv",
            "format": "csv",
            "hdfs_path": f"{STAGING}/9239d4a530874fa38dea0098524272fb/traffic.csv",
            "modification_time": "2026-12-19T06:18:55+00:00",
        },
    ]
    assert client.list_directory.call_args_list[0].args == (STAGING,)
    assert client.list_directory.call_args_list[1].args == (
        f"{STAGING}/9239d4a530874fa38dea0098524272fb",
    )
    client.close.assert_not_called()


def test_missing_staging_directory_returns_empty_and_closes_owned_client(monkeypatch):
    client = MagicMock()
    client.exists.return_value = False
    client_factory = MagicMock(return_value=client)
    monkeypatch.setattr(uploaded_data, "HDFSClient", client_factory)

    assert uploaded_data.discover_uploaded_files() == []

    client.list_directory.assert_not_called()
    client.close.assert_called_once()


def test_empty_upload_directory_returns_empty():
    client = MagicMock()
    client.exists.return_value = True
    client.list_directory.return_value = []

    assert uploaded_data.discover_uploaded_files(client) == []

    client.list_directory.assert_called_once_with(STAGING)
    client.close.assert_not_called()


def test_filters_invalid_ids_nested_directories_and_extensions():
    client = MagicMock()
    client.exists.return_value = True
    client.list_directory.side_effect = [
        [
            {"pathSuffix": "c" * 32, "type": "DIRECTORY"},
            {"pathSuffix": "a" * 31, "type": "DIRECTORY"},
            {"pathSuffix": "b" * 32, "type": "FILE"},
        ],
        [
            {"pathSuffix": "uppercase.CSV", "type": "FILE"},
            {"pathSuffix": "uppercase.PARQUET", "type": "FILE"},
            {"pathSuffix": "unsupported.json", "type": "FILE"},
            {"pathSuffix": "folder.csv", "type": "DIRECTORY"},
        ],
    ]

    result = uploaded_data.discover_uploaded_files(client)

    assert [(item["filename"], item["format"]) for item in result] == [
        ("uppercase.CSV", "csv"),
        ("uppercase.PARQUET", "parquet"),
    ]
    assert len(client.list_directory.call_args_list) == 2


def test_client_error_is_wrapped_and_owned_client_is_closed(monkeypatch):
    client = MagicMock()
    client.exists.side_effect = OSError("namenode unavailable")
    monkeypatch.setattr(uploaded_data, "HDFSClient", lambda **_kwargs: client)

    with pytest.raises(uploaded_data.UploadedDataDiscoveryError, match="namenode unavailable"):
        uploaded_data.discover_uploaded_files()

    client.close.assert_called_once()


def test_list_error_is_wrapped_and_owned_client_is_closed(monkeypatch):
    client = MagicMock()
    client.exists.return_value = True
    client.list_directory.side_effect = OSError("access denied")
    monkeypatch.setattr(uploaded_data, "HDFSClient", lambda **_kwargs: client)

    with pytest.raises(uploaded_data.UploadedDataDiscoveryError, match="access denied"):
        uploaded_data.discover_uploaded_files()

    client.close.assert_called_once()


def test_invalid_modification_time_is_reported():
    with pytest.raises(uploaded_data.UploadedDataDiscoveryError, match="modification time"):
        uploaded_data._modification_time("not-a-time")


def test_modification_time_missing_value_is_none():
    assert uploaded_data._modification_time(None) is None


def _eligible_file(file_format="csv", path=None):
    extension = "csv" if file_format == "csv" else "parquet"
    return {
        "filename": f"sample.{extension}",
        "format": file_format,
        "hdfs_path": path or f"{STAGING}/{'a' * 32}/sample.{extension}",
        "modification_time": "2026-12-19T06:18:55+00:00",
    }


def _inspection_spark(schema, sample):
    frame = MagicMock()
    frame.columns = [field.name for field in schema.fields]
    frame.schema = schema
    frame.limit.return_value = frame
    frame.count.return_value = len(sample)
    frame.collect.return_value = [
        MagicMock(**{"asDict.return_value": row})
        for row in sample.to_dict(orient="records")
    ]

    spark = MagicMock()
    spark.read.option.return_value = spark.read
    spark.read.csv.return_value = frame
    spark.read.parquet.return_value = frame
    return spark, frame


def test_reads_csv_with_header_and_schema_inference(monkeypatch):
    schema = StructType([
        StructField("event_time", TimestampType()),
        StructField("traffic_volume", DoubleType()),
    ])
    sample = pd.DataFrame(
        {
            "event_time": pd.to_datetime(["2026-12-19 14:00", "2026-12-19 14:05"]),
            "traffic_volume": [1250.0, 1800.0],
        }
    )
    spark, _ = _inspection_spark(schema, sample)
    uploaded = _eligible_file("csv")
    discoveries = []
    monkeypatch.setattr(
        uploaded_data,
        "discover_uploaded_files",
        lambda: discoveries.append(True) or [uploaded],
    )

    result = uploaded_data.inspect_uploaded_file(
        spark, uploaded, discovered_files=[uploaded]
    )

    assert discoveries == []
    assert result["format"] == "csv"
    assert result["sample_based"] is True
    assert result["sample_rows"] == 2
    assert result["sample"].equals(sample)
    assert result["preview"].equals(sample)
    assert list(result["sample"].columns) == ["event_time", "traffic_volume"]
    assert result["statistics"]
    assert [call.args for call in spark.read.option.call_args_list] == [
        ("header", "true"),
        ("inferSchema", "true"),
    ]
    spark.read.csv.assert_called_once_with(uploaded["hdfs_path"])


def test_reads_parquet_natively_and_limits_sample(monkeypatch):
    schema = StructType([StructField("value", IntegerType())])
    sample = pd.DataFrame({"value": range(10_000)})
    spark, frame = _inspection_spark(schema, sample)
    uploaded = _eligible_file("parquet")
    monkeypatch.setattr(uploaded_data, "discover_uploaded_files", lambda: [uploaded])

    result = uploaded_data.inspect_uploaded_file(spark, uploaded)

    spark.read.parquet.assert_called_once_with(uploaded["hdfs_path"])
    assert result["sample_rows"] == 10_000
    assert len(result["preview"]) == 100
    assert result["sample_limit"] == 10_000
    assert result["preview_limit"] == 100
    frame.limit.assert_called_once_with(10_000)
    assert frame.collect.call_count == 1
    assert len(frame.collect.return_value) <= 10_000
    assert "sample" in result["statistics_scope"].lower()


def test_classifies_numeric_categorical_date_and_timestamp_columns():
    schema = StructType([
        StructField("amount", DoubleType()),
        StructField("label", StringType()),
        StructField("active", BooleanType()),
        StructField("day", DateType()),
        StructField("event_time", TimestampType()),
    ])

    assert uploaded_data.classify_columns(schema) == [
        {"name": "amount", "type": "double", "category": "numeric"},
        {"name": "label", "type": "string", "category": "categorical"},
        {"name": "active", "type": "boolean", "category": "categorical"},
        {"name": "day", "type": "date", "category": "date"},
        {
            "name": "event_time",
            "type": "timestamp",
            "category": "timestamp",
        },
    ]


def test_calculates_sample_based_numeric_categorical_and_time_statistics(monkeypatch):
    schema = StructType([
        StructField("count", IntegerType()),
        StructField("kind", StringType()),
        StructField("day", DateType()),
        StructField("at", TimestampType()),
    ])
    sample = pd.DataFrame(
        {
            "count": [1, 3, None],
            "kind": ["bus", "bus", "bike"],
            "day": pd.to_datetime(["2026-12-01", "2026-12-02", None]),
            "at": pd.to_datetime(
                ["2026-12-01T10:00:00", "2026-12-02T11:00:00", None]
            ),
        }
    )
    spark, _ = _inspection_spark(schema, sample)
    uploaded = _eligible_file("parquet")
    monkeypatch.setattr(uploaded_data, "discover_uploaded_files", lambda: [uploaded])

    result = uploaded_data.inspect_uploaded_file(spark, uploaded)
    statistics = {item["column"]: item for item in result["statistics"]}

    assert statistics["count"]["sample_mean"] == 2
    assert statistics["count"]["sample_min"] == 1
    assert statistics["count"]["sample_max"] == 3
    assert statistics["count"]["sample_null_count"] == 1
    assert statistics["kind"]["sample_distinct_count"] == 2
    assert statistics["kind"]["sample_top_values"][0] == {
        "value": "bus",
        "count": 2,
    }
    assert statistics["day"]["sample_min"].startswith("2026-12-01")
    assert statistics["at"]["sample_max"].startswith("2026-12-02")
    assert result["sample_based"] is True


def test_rejects_unsupported_spark_column_types(monkeypatch):
    schema = StructType([StructField("nested", ArrayType(StringType()))])
    spark, frame = _inspection_spark(schema, pd.DataFrame({"nested": [["x"]]}))
    uploaded = _eligible_file("parquet")
    monkeypatch.setattr(uploaded_data, "discover_uploaded_files", lambda: [uploaded])

    with pytest.raises(uploaded_data.UploadedDataReadError, match="no supported"):
        uploaded_data.inspect_uploaded_file(spark, uploaded)

    frame.collect.assert_not_called()


def test_empty_dataset_is_reported_without_a_separate_count_action(monkeypatch):
    schema = StructType([StructField("value", IntegerType())])
    spark, frame = _inspection_spark(schema, pd.DataFrame())
    frame.collect.return_value = []
    uploaded = _eligible_file()
    monkeypatch.setattr(uploaded_data, "discover_uploaded_files", lambda: [uploaded])

    with pytest.raises(uploaded_data.UploadedDataReadError, match="contains no rows"):
        uploaded_data.inspect_uploaded_file(spark, uploaded)

    frame.count.assert_not_called()
    frame.limit.assert_called_once_with(uploaded_data.DEFAULT_SAMPLE_ROWS)
    frame.collect.assert_called_once()


def test_spark_read_errors_are_reported(monkeypatch):
    spark = MagicMock()
    spark.read.option.return_value = spark.read
    spark.read.csv.side_effect = OSError("malformed CSV")
    uploaded = _eligible_file("csv")
    monkeypatch.setattr(uploaded_data, "discover_uploaded_files", lambda: [uploaded])

    with pytest.raises(uploaded_data.UploadedDataReadError, match="malformed CSV"):
        uploaded_data.inspect_uploaded_file(spark, uploaded)


def test_non_discovered_gold_path_is_rejected_before_spark_read(monkeypatch):
    spark = MagicMock()
    uploaded = _eligible_file(
        "parquet",
        "hdfs://namenode:9000/trafficflow/products/gold/traffic_features_v1.parquet",
    )
    monkeypatch.setattr(uploaded_data, "discover_uploaded_files", lambda: [])

    with pytest.raises(uploaded_data.UploadedDataReadError, match="not a currently discovered"):
        uploaded_data.inspect_uploaded_file(spark, uploaded)

    spark.read.parquet.assert_not_called()
    spark.read.csv.assert_not_called()


def test_rejects_sample_limits_above_configured_bounds(monkeypatch):
    uploaded = _eligible_file()
    monkeypatch.setattr(uploaded_data, "discover_uploaded_files", lambda: [uploaded])

    with pytest.raises(ValueError, match="preview_limit"):
        uploaded_data.inspect_uploaded_file(
            MagicMock(), uploaded, preview_limit=101
        )
    with pytest.raises(ValueError, match="sample_limit"):
        uploaded_data.inspect_uploaded_file(
            MagicMock(), uploaded, sample_limit=10_001
        )


@pytest.mark.parametrize(
    "section",
    ["Traffic patterns", "Weather impact", "Taxi analytics", "Uploaded Dataset"],
)
def test_analytics_loads_only_the_selected_section(analytics_module, monkeypatch, section):
    monkeypatch.setattr(analytics_module.st, "radio", lambda *_args, **_kwargs: section)
    traffic_loader = MagicMock(return_value={})
    hourly_loader = MagicMock(return_value=[])
    taxi_renderer = MagicMock()
    uploaded_renderer = MagicMock()
    monkeypatch.setattr(analytics_module, "_traffic_results", traffic_loader)
    monkeypatch.setattr(analytics_module, "_hourly_traffic_trend", hourly_loader)
    monkeypatch.setattr(analytics_module, "_taxi_results", MagicMock(return_value={}))
    monkeypatch.setattr(analytics_module, "_render_taxi_tab", taxi_renderer)
    monkeypatch.setattr(analytics_module, "_render_uploaded_tab", uploaded_renderer)
    monkeypatch.setattr(analytics_module, "_render_traffic_tab", MagicMock())
    monkeypatch.setattr(analytics_module, "_render_weather_tab", MagicMock())

    analytics_module.render(MagicMock())

    assert traffic_loader.called is (section in {"Traffic patterns", "Weather impact"})
    assert hourly_loader.called is (section == "Traffic patterns")
    assert taxi_renderer.called is (section == "Taxi analytics")
    assert uploaded_renderer.called is (section == "Uploaded Dataset")


def test_uploaded_tab_shows_empty_staging_message(analytics_module, monkeypatch):
    monkeypatch.setattr(analytics_module.data_access_uploaded, "discover_uploaded_files", lambda: [])
    info = MagicMock()
    selectbox = MagicMock()
    monkeypatch.setattr(analytics_module.st, "info", info)
    monkeypatch.setattr(analytics_module.st, "selectbox", selectbox)

    analytics_module._render_uploaded_tab(MagicMock())

    assert "No CSV or Parquet uploads" in info.call_args.args[0]
    selectbox.assert_not_called()


def test_uploaded_tab_selects_file_and_displays_inspection(analytics_module, monkeypatch):
    uploaded = _eligible_file("csv")
    inspected = {
        "filename": uploaded["filename"],
        "format": "csv",
        "hdfs_path": uploaded["hdfs_path"],
        "modification_time": uploaded["modification_time"],
        "columns": [{"name": "count", "type": "int", "category": "numeric"}],
        "preview": pd.DataFrame({"count": [1]}),
        "sample": pd.DataFrame({"count": [1, 2]}),
        "sample_rows": 2,
        "sample_limit": 10_000,
        "statistics_scope": "Statistics are based on the 2-row sample.",
        "statistics": [{
            "column": "count",
            "category": "numeric",
            "sample_mean": 1.5,
            "sample_null_count": 0,
        }],
    }
    monkeypatch.setattr(analytics_module.data_access_uploaded, "discover_uploaded_files", lambda: [uploaded])
    cache_args = []
    monkeypatch.setattr(
        analytics_module,
        "_cached_uploaded_inspection",
        lambda *args: cache_args.append(args) or inspected,
    )
    selectbox = MagicMock(side_effect=lambda _label, options, **_kwargs: options[0])
    plotly_chart = MagicMock()
    monkeypatch.setattr(analytics_module.st, "selectbox", selectbox)
    monkeypatch.setattr(analytics_module.st, "columns", lambda _count: tuple(MagicMock() for _ in range(_count)))
    monkeypatch.setattr(analytics_module.st, "plotly_chart", plotly_chart)
    chart = {"data": [], "layout": {}}
    monkeypatch.setattr(analytics_module, "_automatic_uploaded_charts", lambda *_args: [("demo", chart)])
    monkeypatch.setattr(analytics_module, "_uploaded_chart_options", lambda *_args: {})
    monkeypatch.setattr(analytics_module.st, "expander", lambda *args, **kwargs: MagicMock(__enter__=lambda self: self, __exit__=lambda *args: None))

    analytics_module._render_uploaded_tab(MagicMock())

    assert cache_args[0][-1] == [uploaded]
    plotly_chart.assert_called_once()
    assert plotly_chart.call_args.args[0] == chart
    assert plotly_chart.call_args.kwargs["config"]["displayModeBar"] is True


def test_chart_options_follow_numeric_and_categorical_types(analytics_module):
    columns = [
        {"name": "amount", "category": "numeric"},
        {"name": "weight", "category": "numeric"},
        {"name": "kind", "category": "categorical"},
        {"name": "event_time", "category": "timestamp"},
    ]

    sample = pd.DataFrame(
        {"amount": [1, 2], "weight": [2, 3], "kind": ["a", "b"],
         "event_time": pd.to_datetime(["2026-01-01", "2026-01-02"])}
    )
    assert analytics_module._uploaded_chart_options(columns, sample) == {
        "Numeric histogram": ["amount", "weight"],
        "Numeric box plot": ["amount", "weight"],
        "Numeric scatter plot": ["amount", "weight"],
        "Correlation heatmap": ["amount", "weight"],
        "Categorical frequency": ["kind"],
        "Pie / donut": ["kind"],
        "Numeric by category": ["amount", "weight"],
        "Time series": ["event_time"],
    }


def test_chart_builder_handles_numeric_and_categorical_chart_types(analytics_module, monkeypatch):
    sample = pd.DataFrame(
        {"amount": [1, 3, 5], "weight": [2, 4, 6], "kind": ["a", "a", "b"]}
    )
    columns = [
        {"name": "amount", "category": "numeric"},
        {"name": "weight", "category": "numeric"},
        {"name": "kind", "category": "categorical"},
    ]
    monkeypatch.setattr(analytics_module, "_style_chart", lambda figure: figure)
    histogram = {"kind": "histogram"}
    box = {"kind": "box"}
    scatter = {"kind": "scatter"}
    bar = {"kind": "bar"}
    pie = {"kind": "pie"}
    line = {"kind": "line"}
    heatmap = {"kind": "heatmap"}
    histogram_factory = MagicMock(return_value=histogram)
    box_factory = MagicMock(return_value=box)
    scatter_factory = MagicMock(return_value=scatter)
    bar_factory = MagicMock(return_value=bar)
    pie_factory = MagicMock(return_value=pie)
    line_factory = MagicMock(return_value=line)
    image_factory = MagicMock(return_value=heatmap)
    monkeypatch.setattr(analytics_module.px, "histogram", histogram_factory, raising=False)
    monkeypatch.setattr(analytics_module.px, "box", box_factory, raising=False)
    monkeypatch.setattr(analytics_module.px, "scatter", scatter_factory, raising=False)
    monkeypatch.setattr(analytics_module.px, "bar", bar_factory, raising=False)
    monkeypatch.setattr(analytics_module.px, "pie", pie_factory, raising=False)
    monkeypatch.setattr(analytics_module.px, "line", line_factory, raising=False)
    monkeypatch.setattr(analytics_module.px, "imshow", image_factory, raising=False)

    assert analytics_module._build_uploaded_chart(sample, columns, "Numeric histogram", "amount") is histogram
    assert analytics_module._build_uploaded_chart(sample, columns, "Numeric box plot", "amount") is box
    assert analytics_module._build_uploaded_chart(sample, columns, "Numeric scatter plot", "amount", "weight") is scatter
    assert analytics_module._build_uploaded_chart(sample, columns, "Categorical frequency", "kind") is bar
    assert analytics_module._build_uploaded_chart(sample, columns, "Pie / donut", "kind") is pie
    assert analytics_module._build_uploaded_chart(
        sample, columns, "Numeric by category", "amount", group="kind", aggregation="sum"
    ) is bar
    time_sample = sample.assign(event_time=pd.to_datetime(["2026-01-01", "2026-01-02", "2026-01-03"]))
    time_columns = columns + [{"name": "event_time", "category": "timestamp"}]
    assert analytics_module._build_uploaded_chart(
        time_sample, time_columns, "Time series", "event_time", "amount"
    ) is line
    assert analytics_module._build_uploaded_chart(
        sample, columns, "Correlation heatmap", "amount"
    ) is heatmap

def test_automatic_gallery_generates_multiple_charts_and_limits_gallery(analytics_module, monkeypatch):
    sample = pd.DataFrame(
        {
            "amount": [1, 2, 3, 4],
            "weight": [4, 3, 2, 1],
            "kind": ["a", "a", "b", "b"],
            "event_time": pd.to_datetime(["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]),
        }
    )
    columns = [
        {"name": "amount", "category": "numeric"},
        {"name": "weight", "category": "numeric"},
        {"name": "kind", "category": "categorical"},
        {"name": "event_time", "category": "timestamp"},
    ]
    monkeypatch.setattr(analytics_module, "_build_uploaded_chart", lambda *_args, **_kwargs: {"data": []})

    charts = analytics_module._automatic_uploaded_charts(sample, columns, max_charts=24)
    titles = [title for title, _figure in charts]

    assert len(charts) > 2
    assert len(charts) <= 24
    assert any("Distribution" in title for title in titles)
    assert any("Frequency" in title for title in titles)
    assert any(" by kind" in title for title in titles)
    assert any(" vs " in title for title in titles)
    assert any(" over event_time" in title for title in titles)
    assert any("correlation" in title.lower() for title in titles)


def test_gallery_and_chart_options_handle_small_or_sparse_samples(analytics_module, monkeypatch):
    sample = pd.DataFrame({"amount": [1], "kind": [None]})
    columns = [
        {"name": "amount", "category": "numeric"},
        {"name": "kind", "category": "categorical"},
        {"name": "blob", "category": "unsupported"},
    ]
    assert analytics_module._automatic_uploaded_charts(sample, columns) == []
    options = analytics_module._uploaded_chart_options(columns, sample)
    assert "Numeric histogram" in options
    assert "Pie / donut" not in options


def test_group_aggregation_rejects_invalid_method(analytics_module):
    sample = pd.DataFrame({"amount": [1, 2, 3], "kind": ["a", "b", "a"]})
    columns = [
        {"name": "amount", "category": "numeric"},
        {"name": "kind", "category": "categorical"},
    ]
    with pytest.raises(ValueError, match="Aggregation"):
        analytics_module._build_uploaded_chart(
            sample, columns, "Numeric by category", "amount",
            group="kind", aggregation="median",
        )


def test_chart_builder_rejects_unsuitable_column_combinations(analytics_module):
    with pytest.raises(ValueError, match="two numeric"):
        analytics_module._build_uploaded_chart(
            pd.DataFrame({"label": ["x"], "value": [1]}),
            [
                {"name": "label", "category": "categorical"},
                {"name": "value", "category": "numeric"},
            ],
            "Numeric comparison",
            "value",
            "label",
        )


def test_uploaded_tab_surfaces_read_error(analytics_module, monkeypatch):
    uploaded = _eligible_file("parquet")
    monkeypatch.setattr(analytics_module.data_access_uploaded, "discover_uploaded_files", lambda: [uploaded])
    monkeypatch.setattr(analytics_module.st, "selectbox", lambda _label, options, **_kwargs: options[0])
    monkeypatch.setattr(
        analytics_module.data_access_uploaded,
        "inspect_uploaded_file",
        MagicMock(side_effect=uploaded_data.UploadedDataReadError("bad parquet")),
    )
    warning = MagicMock()
    monkeypatch.setattr(analytics_module.st, "warning", warning)

    analytics_module._render_uploaded_tab(MagicMock())

    assert "bad parquet" in warning.call_args.args[0]
