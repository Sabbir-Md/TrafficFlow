"""Interactive historical traffic overview and streaming status."""

from datetime import date, datetime, timedelta
from typing import Any

import plotly.express as px
import streamlit as st
from pyspark.sql import functions as F

from src.visualisation import data_access


CHART_CONFIG = {
    "displayModeBar": True,
    "displaylogo": False,
    "responsive": True,
    "scrollZoom": True,
    "toImageButtonOptions": {
        "format": "png",
        "filename": "trafficflow_chart",
        "scale": 2,
    },
}
CHART_FONT = "Inter, ui-sans-serif, system-ui, sans-serif"


def _style_chart(fig, *, title_size=16):
    """Apply consistent styling to dashboard Plotly figures."""
    fig.update_layout(
        template="plotly_white",
        font={"family": CHART_FONT, "color": "#52647a", "size": 12},
        title={"font": {"size": title_size, "color": "#172b4d"}},
        margin={"l": 14, "r": 14, "t": 55, "b": 14},
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        hoverlabel={
            "bgcolor": "#172b4d",
            "font": {"color": "#ffffff", "family": CHART_FONT},
        },
    )
    fig.update_xaxes(
        showgrid=False,
        linecolor="#e6edf5",
        tickfont={"color": "#64748b"},
    )
    fig.update_yaxes(
        gridcolor="#edf1f6",
        zeroline=False,
        tickfont={"color": "#64748b"},
    )
    return fig


@st.cache_data(ttl=300, show_spinner="Loading traffic date range...")
def _date_bounds(_spark) -> tuple[date, date] | None:
    hourly = data_access.load_traffic_hourly(_spark)
    bounds = hourly.agg(
        F.min(F.to_date("date_time")).alias("min_date"),
        F.max(F.to_date("date_time")).alias("max_date"),
    ).first()
    if not bounds or bounds["min_date"] is None or bounds["max_date"] is None:
        return None
    return bounds["min_date"], bounds["max_date"]


def filter_date_range(frame, start: date, end: date):
    """Filter a Spark DataFrame inclusively by its date_time column."""
    if start > end:
        raise ValueError("Start date must be on or before the end date.")
    return frame.filter(
        (F.to_date("date_time") >= F.lit(start.isoformat()))
        & (F.to_date("date_time") <= F.lit(end.isoformat()))
    )


def summarize_hourly_rows(rows: list[dict]) -> dict:
    """Calculate display KPIs from date-filtered hourly aggregate rows."""
    if not rows:
        return {
            "observations": 0,
            "average_traffic": None,
            "total_traffic": 0,
            "peak_hour": None,
        }

    observations = sum(int(row.get("record_count") or 0) for row in rows)
    total = sum(int(row.get("total_traffic_volume") or 0) for row in rows)

    by_hour: dict[int, list[tuple[float, int]]] = {}
    for row in rows:
        timestamp = row.get("date_time")
        hour = timestamp.hour if hasattr(timestamp, "hour") else int(row["hour"])
        count = int(row.get("record_count") or 1)
        average = float(row.get("avg_traffic_volume") or 0)
        by_hour.setdefault(hour, []).append((average, count))

    peak_hour = (
        max(
            by_hour,
            key=lambda hour: sum(avg * count for avg, count in by_hour[hour])
            / sum(count for _, count in by_hour[hour]),
        )
        if by_hour
        else None
    )

    return {
        "observations": observations,
        "average_traffic": total / observations if observations else None,
        "total_traffic": total,
        "peak_hour": peak_hour,
    }


def summarize_hourly_grouped_rows(rows: list[dict]) -> dict:
    """Derive dashboard monthly/hourly series and KPIs from combined groups."""
    monthly_totals: dict[Any, dict[str, int]] = {}
    hourly_totals: dict[int, dict[str, int]] = {}

    for row in rows:
        month = row["month"]
        hour = int(row["hour"])
        total_traffic = int(row.get("total_traffic") or 0)
        observations = int(row.get("observations") or 0)

        monthly = monthly_totals.setdefault(
            month, {"total_traffic": 0, "observations": 0}
        )
        monthly["total_traffic"] += total_traffic
        monthly["observations"] += observations

        hourly = hourly_totals.setdefault(
            hour, {"total_traffic": 0, "observations": 0}
        )
        hourly["total_traffic"] += total_traffic
        hourly["observations"] += observations

    monthly_rows = [
        {
            "month": month,
            "total_traffic": values["total_traffic"],
            "observations": values["observations"],
            "average_traffic": (
                values["total_traffic"] / values["observations"]
                if values["observations"]
                else None
            ),
        }
        for month, values in sorted(monthly_totals.items())
    ]
    hourly_rows = [
        {
            "hour": hour,
            "total_traffic": values["total_traffic"],
            "observations": values["observations"],
            "average_traffic": (
                values["total_traffic"] / values["observations"]
                if values["observations"]
                else None
            ),
            "total_traffic_volume": values["total_traffic"],
            "record_count": values["observations"],
            "avg_traffic_volume": (
                values["total_traffic"] / values["observations"]
                if values["observations"]
                else None
            ),
        }
        for hour, values in sorted(hourly_totals.items())
    ]

    return {
        "kpis": summarize_hourly_rows(hourly_rows),
        "monthly": monthly_rows,
        "hours": hourly_rows,
    }


@st.cache_data(ttl=300, show_spinner="Aggregating selected traffic dates...")
def _traffic_view_rows(_spark, start_iso: str, end_iso: str) -> dict:
    hourly = filter_date_range(
        data_access.load_traffic_hourly(_spark),
        date.fromisoformat(start_iso),
        date.fromisoformat(end_iso),
    )

    # One grouped Spark action replaces a full hourly collect plus separate
    # monthly and hour-of-day aggregation actions.
    grouped_rows = [
        row.asDict(recursive=True)
        for row in (
            hourly.groupBy(
                F.date_trunc("month", "date_time").alias("month"),
                F.hour("date_time").alias("hour"),
            )
            .agg(
                F.sum("total_traffic_volume").alias("total_traffic"),
                F.sum("record_count").alias("observations"),
            )
            .orderBy("month", "hour")
            .collect()
        )
    ]

    if not grouped_rows:
        return {
            "kpis": summarize_hourly_rows([]),
            "monthly": [],
            "hours": [],
            "levels": [],
        }

    hourly_summary = summarize_hourly_grouped_rows(grouped_rows)
    monthly = hourly_summary["monthly"]
    by_hour = hourly_summary["hours"]

    levels_df = data_access.load_traffic_features(_spark)
    levels_df = levels_df.filter(
        (F.to_date("date_time") >= F.lit(start_iso))
        & (F.to_date("date_time") <= F.lit(end_iso))
    )

    levels = [
        row.asDict(recursive=True)
        for row in (
            levels_df.groupBy("traffic_level")
            .count()
            .orderBy("traffic_level")
            .collect()
        )
    ]

    return {
        "kpis": hourly_summary["kpis"],
        "monthly": monthly,
        "hours": by_hour,
        "levels": levels,
    }


@st.cache_data(ttl=60, show_spinner="Checking streaming freshness...")
def _streaming_status(_spark) -> dict:
    return data_access.get_streaming_status(_spark)


@st.cache_data(ttl=60, show_spinner="Loading recent streaming windows...")
def _recent_stream_rows(_spark, source: str) -> list[dict]:
    metrics = data_access.load_streaming_metrics(_spark)
    recent = metrics.filter(
        F.col("window_end") >= F.current_timestamp() - F.expr("INTERVAL 24 HOURS")
    )
    if source != "All sources":
        recent = recent.filter(F.col("source") == source)

    return [
        row.asDict(recursive=True)
        for row in recent.orderBy(F.desc("window_end")).limit(500).collect()
    ]


def _format_timestamp(value) -> str:
    if value is None:
        return "Unavailable"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M UTC")
    return str(value)


def _format_age(age_seconds) -> str:
    """Format streaming freshness as a compact human-readable duration."""
    if age_seconds is None:
        return "N/A"
    seconds = max(0, int(age_seconds))
    if seconds < 3600:
        return f"{max(1, round(seconds / 60))} min"
    if seconds < 86400:
        return f"{seconds / 3600:.1f} hr"
    return f"{seconds / 86400:.1f} days"


def _make_date_picker(bounds: tuple[date, date]) -> tuple[date, date]:
    minimum, maximum = bounds
    default_start = max(minimum, maximum - timedelta(days=30))

    picked = st.date_input(
        "Historical date range",
        value=(default_start, maximum),
        min_value=minimum,
        max_value=maximum,
        key="dashboard-date-range",
    )

    if isinstance(picked, tuple) and len(picked) == 2:
        return picked
    return picked, picked


def _render_historical_charts(view: dict) -> None:
    """Render the historical trend and supporting traffic charts."""
    import pandas as pd

    if view["monthly"]:
        monthly = pd.DataFrame(view["monthly"])
        monthly["month"] = pd.to_datetime(monthly["month"])

        trend = px.area(
            monthly,
            x="month",
            y="total_traffic",
            markers=True,
            labels={
                "month": "Month",
                "total_traffic": "Total vehicles",
            },
            hover_data={
                "observations": True,
                "average_traffic": ":,.1f",
            },
            color_discrete_sequence=["#2563eb"],
        )
        trend.update_traces(
            line={"width": 3},
            fillcolor="rgba(37, 99, 235, 0.10)",
            marker={"size": 7, "color": "#0d9488"},
        )
        trend.update_layout(
            title="Traffic volume over time",
            hovermode="x unified",
        )
        _style_chart(trend)

        with st.container(border=True):
            st.plotly_chart(
                trend,
                use_container_width=True,
                config=CHART_CONFIG,
            )
    else:
        st.info("No monthly traffic trend is available for this date range.")

    chart_left, chart_right = st.columns(2, gap="large")

    with chart_left:
        st.markdown("#### Daily traffic profile")
        st.caption("Average vehicles recorded by hour of day.")

        if view["hours"]:
            hours = pd.DataFrame(view["hours"])

            profile = px.bar(
                hours,
                x="hour",
                y="average_traffic",
                labels={
                    "hour": "Hour of day",
                    "average_traffic": "Average vehicles",
                },
                hover_data={
                    "observations": True,
                    "total_traffic": ":,",
                    "average_traffic": ":,.1f",
                },
                color_discrete_sequence=["#2563eb"],
            )
            profile.update_traces(
                marker_line_width=0,
                marker_cornerradius=5,
            )
            profile.update_layout(
                title="Average traffic by hour",
                xaxis={"dtick": 1},
            )
            _style_chart(profile)

            with st.container(border=True):
                st.plotly_chart(
                    profile,
                    use_container_width=True,
                    config=CHART_CONFIG,
                )
        else:
            st.info("No hourly profile is available for this date range.")

    with chart_right:
        st.markdown("#### Traffic composition")
        st.caption("Distribution of observations across traffic levels.")

        if view["levels"]:
            levels = pd.DataFrame(view["levels"])

            distribution = px.bar(
                levels,
                x="traffic_level",
                y="count",
                color="traffic_level",
                labels={
                    "traffic_level": "Traffic level",
                    "count": "Observations",
                },
                color_discrete_map={
                    "low": "#0d9488",
                    "medium": "#e5a12b",
                    "high": "#e05a47",
                },
            )
            distribution.update_traces(
                marker_line_width=0,
                marker_cornerradius=5,
            )
            distribution.update_layout(
                title="Observations by traffic level",
                showlegend=False,
            )
            _style_chart(distribution)

            with st.container(border=True):
                st.plotly_chart(
                    distribution,
                    use_container_width=True,
                    config=CHART_CONFIG,
                )
        else:
            st.info("No traffic-level records are available for this date range.")


def _render_streaming(spark) -> None:
    """Render streaming freshness and recent window activity."""
    st.markdown('<div class="tf-eyebrow">Streaming telemetry</div>', unsafe_allow_html=True)
    st.subheader("Streaming operations")
    st.caption(
        "Recent five-minute window metrics are shown separately from historical traffic products."
    )

    try:
        status = _streaming_status(spark)

        status_col, latest_col, age_col = st.columns(
            [1, 1.5, 1],
            gap="medium",
        )

        if status["status"] == "missing":
            status_col.info("Metrics unavailable")
        elif status["status"] == "stale":
            status_col.warning("Metrics are stale")
        else:
            status_col.success("Metrics are recent")

        latest = status.get("latest_window_end")
        latest_col.metric(
            "Latest completed window",
            _format_timestamp(latest),
            help="Timestamp of the latest completed five-minute streaming window.",
        )

        age = status.get("age_seconds")
        age_col.metric(
            "Window age",
            _format_age(age),
            help="Elapsed time since the latest completed streaming window.",
        )

        if status["status"] == "missing":
            st.info(
                "No streaming rows are available. Historical figures are not substituted."
            )
            return

        rows = _recent_stream_rows(spark, "All sources")

        if not rows:
            st.info("No recent streaming windows are available.")
            return

        import pandas as pd

        stream_frame = pd.DataFrame(rows)
        sources = [
            "All sources",
            *sorted(stream_frame["source"].dropna().unique()),
        ]

        source_col, info_col = st.columns([1, 2])
        with source_col:
            source = st.selectbox(
                "Filter by streaming source",
                sources,
                key="stream-source",
            )
        with info_col:
            st.caption("Showing available windows from the last 24 hours.")

        if source != "All sources":
            stream_frame = stream_frame[
                stream_frame["source"] == source
            ]

        stream_frame = stream_frame.sort_values("window_end")

        if stream_frame.empty:
            st.info("No recent windows match this source.")
            return

        stream_fig = px.line(
            stream_frame,
            x="window_end",
            y="avg_traffic_volume",
            color="source",
            markers=True,
            labels={
                "window_end": "Window end (UTC)",
                "avg_traffic_volume": "Average vehicles",
                "source": "Source",
            },
            hover_data={
                "event_count": True,
                "total_traffic_volume": ":,",
                "min_traffic_volume": True,
                "max_traffic_volume": True,
            },
            color_discrete_sequence=["#0d9488", "#2563eb", "#7c3aed"],
        )
        stream_fig.update_traces(line={"width": 2.5}, marker={"size": 7})
        stream_fig.update_layout(
            title="Recent five-minute traffic windows",
            hovermode="x unified",
        )
        _style_chart(stream_fig)

        with st.container(border=True):
            st.plotly_chart(
                stream_fig,
                use_container_width=True,
                config=CHART_CONFIG,
            )

    except Exception as exc:
        st.warning(f"Streaming information could not be displayed: {exc}")


def render(spark) -> None:
    """Render the TrafficFlow overview page."""
    st.markdown(
        '<div class="tf-eyebrow">TRAFFIC INTELLIGENCE</div>'
        '<h1 class="tf-page-title">TrafficFlow Overview</h1>'
        '<p class="tf-page-subtitle">'
        'Explore historical traffic patterns and monitor recent streaming activity.'
        '</p>',
        unsafe_allow_html=True,
    )

    try:
        bounds = _date_bounds(spark)
    except Exception as exc:
        st.error(f"Historical traffic data is unavailable: {exc}")
        bounds = None

    if bounds is None:
        st.info("No historical hourly traffic dates are available.")
    else:
        with st.container(border=True):
            filter_col, period_col = st.columns([1.4, 1])

            with filter_col:
                start, end = _make_date_picker(bounds)

            with period_col:
                st.markdown("**Selected reporting period**")
                if start <= end:
                    st.markdown(
                        f"**{start:%d %b %Y}** — **{end:%d %b %Y}**"
                    )
                    st.caption("Both start and end dates are included.")
                else:
                    st.caption("Select a valid date range.")

        if start > end:
            st.warning("Choose a start date on or before the end date.")
        else:
            try:
                view = _traffic_view_rows(
                    spark,
                    start.isoformat(),
                    end.isoformat(),
                )
                kpis = view["kpis"]

                st.markdown(
                    '<div class="tf-eyebrow">Historical performance</div>'
                    '<h3>Traffic at a glance</h3>',
                    unsafe_allow_html=True,
                )
                st.caption(
                    f"Reporting period: {start:%d %b %Y} to {end:%d %b %Y}"
                )

                metric_cols = st.columns(4, gap="medium")

                with metric_cols[0]:
                    with st.container(border=True):
                        st.metric(
                            "Observations",
                            f"{kpis['observations']:,}",
                        )
                        st.caption("Recorded traffic observations")

                with metric_cols[1]:
                    with st.container(border=True):
                        st.metric(
                            "Average traffic",
                            (
                                f"{kpis['average_traffic']:,.1f}"
                                if kpis["average_traffic"] is not None
                                else "N/A"
                            ),
                        )
                        st.caption("Vehicles per observation")

                with metric_cols[2]:
                    with st.container(border=True):
                        total_traffic = int(kpis["total_traffic"] or 0)
                        compact_total = (
                            f"{total_traffic / 1_000_000:.2f}M"
                            if total_traffic >= 1_000_000
                            else f"{total_traffic / 1_000:.1f}K"
                            if total_traffic >= 10_000
                            else f"{total_traffic:,}"
                        )
                        st.metric(
                            "Total traffic volume",
                            compact_total,
                            help=f"Exact total: {total_traffic:,} vehicles.",
                        )
                        st.caption("Vehicles across selected observations")

                with metric_cols[3]:
                    peak = kpis["peak_hour"]
                    with st.container(border=True):
                        st.metric(
                            "Peak average hour",
                            f"{peak:02d}:00" if peak is not None else "N/A",
                        )
                        st.caption("Highest average traffic by hour")

                st.markdown(
                    '<div class="tf-eyebrow">Historical exploration</div>'
                    '<h3>Understand traffic patterns</h3>',
                    unsafe_allow_html=True,
                )

                if kpis["observations"] == 0:
                    st.info("No traffic observations exist in this date range.")
                else:
                    _render_historical_charts(view)

            except Exception as exc:
                st.error(f"Could not load historical traffic view: {exc}")

    st.divider()
    _render_streaming(spark)
