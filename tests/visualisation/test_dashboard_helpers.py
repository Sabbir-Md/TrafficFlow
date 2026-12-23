from datetime import datetime, timezone
import importlib
import sys
from types import ModuleType
from unittest.mock import MagicMock

import pytest


def _load_page_helpers(monkeypatch):
    streamlit = ModuleType("streamlit")
    streamlit.cache_data = lambda **kwargs: lambda function: function
    streamlit.cache_resource = lambda **kwargs: lambda function: function
    streamlit.__getattr__ = lambda _name: MagicMock()

    plotly = ModuleType("plotly")
    plotly_express = ModuleType("plotly.express")
    plotly_graph_objects = ModuleType("plotly.graph_objects")
    plotly_graph_objects.Figure = MagicMock()
    plotly_express.line = MagicMock()
    plotly_express.bar = MagicMock()
    plotly.express = plotly_express
    plotly.graph_objects = plotly_graph_objects

    monkeypatch.setitem(sys.modules, "streamlit", streamlit)
    monkeypatch.setitem(sys.modules, "plotly", plotly)
    monkeypatch.setitem(sys.modules, "plotly.express", plotly_express)
    monkeypatch.setitem(sys.modules, "plotly.graph_objects", plotly_graph_objects)
    dashboard = importlib.import_module(
        "src.visualisation.pages.dashboard"
    )
    download = importlib.import_module(
        "src.visualisation.pages.download"
    )
    return dashboard, download


def test_format_timestamp_formats_utc_value(monkeypatch):
    dashboard, _ = _load_page_helpers(monkeypatch)
    value = datetime(2026, 12, 17, 12, 30, tzinfo=timezone.utc)

    assert dashboard._format_timestamp(value) == "2026-12-17 12:30 UTC"


def test_format_timestamp_handles_missing_value(monkeypatch):
    dashboard, _ = _load_page_helpers(monkeypatch)

    assert dashboard._format_timestamp(None) == "Unavailable"


def test_grouped_hourly_rows_preserve_dashboard_kpis_and_series(monkeypatch):
    dashboard, _ = _load_page_helpers(monkeypatch)
    grouped = [
        {"month": datetime(2026, 1, 1), "hour": 8, "total_traffic": 100, "observations": 2},
        {"month": datetime(2026, 1, 1), "hour": 17, "total_traffic": 180, "observations": 3},
        {"month": datetime(2026, 2, 1), "hour": 8, "total_traffic": 90, "observations": 1},
    ]

    result = dashboard.summarize_hourly_grouped_rows(grouped)

    assert result["kpis"] == {
        "observations": 6,
        "average_traffic": pytest.approx(370 / 6),
        "total_traffic": 370,
        "peak_hour": 8,
    }
    assert result["monthly"] == [
        {
            "month": datetime(2026, 1, 1),
            "total_traffic": 280,
            "observations": 5,
            "average_traffic": 56,
        },
        {
            "month": datetime(2026, 2, 1),
            "total_traffic": 90,
            "observations": 1,
            "average_traffic": 90,
        },
    ]
    assert [row["hour"] for row in result["hours"]] == [8, 17]
    assert result["hours"][0]["average_traffic"] == pytest.approx(190 / 3)


def test_grouped_hourly_rows_empty_matches_empty_kpis(monkeypatch):
    dashboard, _ = _load_page_helpers(monkeypatch)

    result = dashboard.summarize_hourly_grouped_rows([])

    assert result == {
        "kpis": dashboard.summarize_hourly_rows([]),
        "monthly": [],
        "hours": [],
    }


def test_csv_export_collects_bounded_rows(monkeypatch):
    _, download = _load_page_helpers(monkeypatch)
    frame = MagicMock()
    frame.limit.return_value.collect.return_value = [
        MagicMock(**{"asDict.return_value": {"name": "one", "count": 2}}),
        MagicMock(**{"asDict.return_value": {"name": "two", "count": 3}}),
    ]

    result = download._to_csv_bytes(frame, max_rows=2)

    assert result.decode("utf-8").splitlines() == [
        "name,count",
        "one,2",
        "two,3",
    ]
    frame.limit.assert_called_once_with(3)


def test_csv_export_rejects_more_than_row_limit(monkeypatch):
    _, download = _load_page_helpers(monkeypatch)
    frame = MagicMock()
    frame.limit.return_value.collect.return_value = [
        MagicMock(), MagicMock(), MagicMock()
    ]

    with pytest.raises(ValueError, match="Export exceeds"):
        download._to_csv_bytes(frame, max_rows=2)

    frame.limit.assert_called_once_with(3)
