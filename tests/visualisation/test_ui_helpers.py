from datetime import date, datetime
import importlib
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest


def _load_ui_modules(monkeypatch):
    streamlit = ModuleType("streamlit")
    streamlit.cache_data = lambda **kwargs: lambda function: function
    streamlit.cache_resource = lambda **kwargs: lambda function: function
    streamlit.__getattr__ = lambda _name: MagicMock()
    plotly = ModuleType("plotly")
    plotly_express = ModuleType("plotly.express")
    plotly_graph_objects = ModuleType("plotly.graph_objects")
    plotly_graph_objects.Figure = MagicMock()
    for name in ("bar", "line", "scatter"):
        setattr(plotly_express, name, MagicMock())
    plotly.express = plotly_express
    plotly.graph_objects = plotly_graph_objects
    monkeypatch.setitem(sys.modules, "streamlit", streamlit)
    monkeypatch.setitem(sys.modules, "plotly", plotly)
    monkeypatch.setitem(sys.modules, "plotly.express", plotly_express)
    monkeypatch.setitem(sys.modules, "plotly.graph_objects", plotly_graph_objects)
    dashboard = importlib.import_module("src.visualisation.pages.dashboard")
    analytics = importlib.import_module("src.visualisation.pages.analytics")
    datasets = importlib.import_module("src.visualisation.pages.datasets")
    download = importlib.import_module("src.visualisation.pages.download")
    return dashboard, analytics, datasets, download


def test_date_filter_is_inclusive_and_rejects_reversed_bounds(monkeypatch):
    dashboard, *_ = _load_ui_modules(monkeypatch)
    from pyspark.sql import functions as F

    class TestExpression:
        def __ge__(self, _other):
            return self

        def __le__(self, _other):
            return self

        def __and__(self, _other):
            return self

    expression = TestExpression()
    monkeypatch.setattr(F, "to_date", MagicMock(return_value=expression))
    monkeypatch.setattr(F, "lit", MagicMock(return_value=expression))
    frame = MagicMock()
    frame.filter.return_value = frame
    start = date(2026, 1, 2)
    end = date(2026, 1, 4)

    assert dashboard.filter_date_range(frame, start, end) is frame
    frame.filter.assert_called_once()
    with pytest.raises(ValueError, match="on or before"):
        dashboard.filter_date_range(frame, end, start)


def test_hourly_kpis_and_peak_hour(monkeypatch):
    dashboard, *_ = _load_ui_modules(monkeypatch)
    rows = [
        {"date_time": datetime(2026, 1, 1, 8), "record_count": 2,
         "total_traffic_volume": 100, "avg_traffic_volume": 50},
        {"date_time": datetime(2026, 1, 2, 8), "record_count": 1,
         "total_traffic_volume": 90, "avg_traffic_volume": 90},
        {"date_time": datetime(2026, 1, 1, 17), "record_count": 3,
         "total_traffic_volume": 180, "avg_traffic_volume": 60},
    ]

    result = dashboard.summarize_hourly_rows(rows)

    assert result == {
        "observations": 6,
        "average_traffic": pytest.approx(370 / 6),
        "total_traffic": 370,
        "peak_hour": 8,
    }
    assert dashboard.summarize_hourly_rows([])["average_traffic"] is None


def test_hourly_traffic_chart_sorts_timestamps_and_uses_download_config(monkeypatch):
    _, analytics, *_ = _load_ui_modules(monkeypatch)
    figure = MagicMock()
    line = MagicMock(return_value=figure)
    monkeypatch.setattr(analytics.px, "line", line)
    monkeypatch.setattr(analytics, "_style_chart", lambda chart: chart)
    rows = [
        {"date_time": "2026-01-02 01:00:00", "total_traffic_volume": 20},
        {"date_time": "2026-01-01 01:00:00", "total_traffic_volume": 10},
    ]

    result = analytics._hourly_traffic_chart(rows)

    assert result is figure
    frame = line.call_args.args[0]
    assert frame["date_time"].is_monotonic_increasing
    assert list(frame["total_traffic_volume"]) == [10, 20]
    assert line.call_args.kwargs["x"] == "date_time"
    assert line.call_args.kwargs["y"] == "total_traffic_volume"
    assert line.call_args.kwargs["title"] == "Hourly traffic volume over time"
    assert line.call_args.kwargs["labels"] == {
        "date_time": "Hour",
        "total_traffic_volume": "Total traffic volume (vehicles)",
    }

def test_hourly_chart_downsampling_preserves_endpoints_and_bounds(monkeypatch):
    _, analytics, *_ = _load_ui_modules(monkeypatch)
    frame = pd.DataFrame(
        {
            "date_time": pd.date_range("2026-01-01", periods=10_000, freq="h"),
            "total_traffic_volume": range(10_000),
        }
    )

    reduced = analytics._downsample_hourly_chart_frame(frame, max_points=1_000)

    assert len(reduced) <= 1_000
    assert reduced.iloc[0]["date_time"] == frame.iloc[0]["date_time"]
    assert reduced.iloc[-1]["date_time"] == frame.iloc[-1]["date_time"]
    assert reduced["date_time"].is_monotonic_increasing
    assert len(frame) == 10_000


def test_hourly_chart_keeps_full_values_under_display_threshold(monkeypatch):
    _, analytics, *_ = _load_ui_modules(monkeypatch)
    figure = MagicMock()
    line = MagicMock(return_value=figure)
    monkeypatch.setattr(analytics.px, "line", line)
    monkeypatch.setattr(analytics, "_style_chart", lambda chart: chart)
    rows = [
        {"date_time": f"2026-01-01 {hour:02}:00:00", "total_traffic_volume": hour}
        for hour in range(10)
    ]

    analytics._hourly_traffic_chart(rows)

    assert len(line.call_args.args[0]) == len(rows)


def test_category_filter_and_chart_ready_helper(monkeypatch):
    _, analytics, *_ = _load_ui_modules(monkeypatch)
    rows = [
        {"weather_main": "Rain", "average_traffic": 10},
        {"weather_main": "Clouds", "average_traffic": 20},
    ]
    assert analytics.filter_rows(rows, "weather_main", {"Rain"}) == [rows[0]]
    assert analytics.filter_rows(rows, "weather_main", set()) == []
    assert analytics.chart_frame([], "x", "y", "empty") is None


def test_catalogue_uses_correct_taxi_product_names(monkeypatch):
    _, _, datasets, _ = _load_ui_modules(monkeypatch)
    names = [row["Product"] for row in datasets.product_display_rows(datasets.PRODUCTS)]

    assert "taxi_by_pickup_hour_v1" in names
    assert "taxi_by_pickup_location_v1" in names
    assert "taxi_pickup_hour_v1" not in names
    assert all("HDFS location" in row for row in datasets.product_display_rows(datasets.PRODUCTS))


def test_schema_loader_reads_only_selected_product_and_caches_by_path(monkeypatch):
    _, _, datasets, _ = _load_ui_modules(monkeypatch)
    spark = MagicMock()
    spark.read.parquet.return_value.schema.fields = [
        SimpleNamespace(name="traffic_volume", dataType=SimpleNamespace(simpleString=lambda: "bigint"), nullable=False),
    ]

    result = datasets._schema_for_product(
        spark, "traffic_features_v1", datasets.PRODUCTS[0]["path"]
    )

    assert result == [
        {"name": "traffic_volume", "type": "bigint", "nullable": "False"}
    ]
    spark.read.parquet.assert_called_once_with(datasets.PRODUCTS[0]["path"])


def test_schema_loader_returns_product_specific_error(monkeypatch):
    _, _, datasets, _ = _load_ui_modules(monkeypatch)
    spark = MagicMock()
    spark.read.parquet.side_effect = OSError("HDFS unavailable")

    result = datasets._schema_for_product(
        spark, "traffic_hourly_v1", datasets.PRODUCTS[1]["path"]
    )

    assert result == [{"error": "HDFS unavailable"}]
    spark.read.parquet.assert_called_once_with(datasets.PRODUCTS[1]["path"])


def test_dataset_page_does_not_read_schemas_before_product_selection(monkeypatch):
    _, _, datasets, _ = _load_ui_modules(monkeypatch)
    monkeypatch.setattr(datasets, "_render_product_summary", MagicMock())
    monkeypatch.setattr(datasets.st, "text_input", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(datasets.st, "selectbox", lambda _label, options, **_kwargs: options[0])
    schema_loader = MagicMock(return_value=[{"name": "x", "type": "int", "nullable": "False"}])
    monkeypatch.setattr(datasets, "_schema_for_product", schema_loader)
    monkeypatch.setattr(datasets.st, "dataframe", MagicMock())
    monkeypatch.setattr(datasets.st, "columns", lambda _count: [MagicMock(), MagicMock(), MagicMock(), MagicMock()])
    for col in datasets.st.columns(4):
        col.__enter__ = MagicMock(return_value=col)
        col.__exit__ = MagicMock(return_value=False)
    spark = MagicMock()

    datasets.render(spark)

    schema_loader.assert_called_once_with(
        spark, datasets.PRODUCTS[0]["name"], datasets.PRODUCTS[0]["path"]
    )


def test_download_labels_names_and_streaming_path(monkeypatch):
    _, _, _, download = _load_ui_modules(monkeypatch)
    assert "Streaming window metrics" in download.DOWNLOADS
    assert download.DOWNLOADS["Taxi Pickup Hour"][0] == "taxi_by_pickup_hour_v1"


def test_download_enforces_row_limit(monkeypatch):
    _, _, _, download = _load_ui_modules(monkeypatch)
    frame = MagicMock()
    frame.limit.return_value.collect.return_value = [
        SimpleNamespace(asDict=lambda recursive=True: {"x": 1}),
        SimpleNamespace(asDict=lambda recursive=True: {"x": 2}),
    ]

    with pytest.raises(ValueError, match="1-row limit"):
        download._to_csv_bytes(frame, max_rows=1)
    frame.limit.assert_called_once_with(2)


def test_navigation_metadata_preserves_unique_paths_and_default(monkeypatch):
    streamlit = ModuleType("streamlit")
    streamlit.cache_resource = lambda **kwargs: lambda function: function
    streamlit.set_page_config = MagicMock()
    streamlit.markdown = MagicMock()
    streamlit.sidebar = SimpleNamespace(markdown=MagicMock())
    page_calls = []
    streamlit.Page = lambda page, **kwargs: page_calls.append((page, kwargs)) or kwargs
    navigation = MagicMock()
    streamlit.navigation = MagicMock(return_value=navigation)
    monkeypatch.setitem(sys.modules, "streamlit", streamlit)

    data_access = ModuleType("src.visualisation.data_access")
    data_access.create_spark_session = MagicMock()
    monkeypatch.setitem(sys.modules, "src.visualisation.data_access", data_access)
    for name in ("analytics", "dashboard", "datasets", "download", "upload"):
        page_module = ModuleType(f"src.visualisation.pages.{name}")
        page_module.render = MagicMock()
        monkeypatch.setitem(sys.modules, f"src.visualisation.pages.{name}", page_module)
    pages_module = ModuleType("src.visualisation.pages")
    for name in ("analytics", "dashboard", "datasets", "download", "upload"):
        setattr(pages_module, name, sys.modules[f"src.visualisation.pages.{name}"])
    monkeypatch.setitem(sys.modules, "src.visualisation.pages", pages_module)

    app = importlib.import_module("src.visualisation.app")

    assert [kwargs["url_path"] for _, kwargs in page_calls] == [
        "", "analytics", "datasets", "download", "upload"
    ]
    assert page_calls[0][1]["default"] is True
    assert page_calls[0][1]["title"] == "Dashboard"
    assert navigation.run.called
    assert callable(app.get_spark_session)
