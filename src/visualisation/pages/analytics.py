
"""Interactive traffic, weather, and taxi analytics."""

from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st

from src.analytics.traffic_queries import run_traffic_analytics
from src.visualisation import data_access
from src.visualisation import uploaded_data as data_access_uploaded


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

CHART_FONT = "Inter, sans-serif"
MAX_HOURLY_CHART_POINTS = 2_000


@st.cache_data(ttl=300, show_spinner="Calculating traffic and weather summaries...")
def _traffic_results(_spark) -> dict[str, list[dict]]:
    results = run_traffic_analytics(_spark, data_access.TRAFFIC_FEATURES_PATH)
    return {
        name: [row.asDict(recursive=True) for row in frame.collect()]
        for name, frame in results.items()
    }


@st.cache_data(ttl=300, show_spinner="Loading hourly Gold traffic trend...")
def _hourly_traffic_trend(_spark) -> list[dict]:
    """Load timestamped traffic-volume points from the existing hourly Gold product."""
    frame = (
        data_access.load_traffic_hourly(_spark)
        .select("date_time", "total_traffic_volume")
        .orderBy("date_time")
    )
    return [row.asDict(recursive=True) for row in frame.collect()]


@st.cache_data(ttl=300, show_spinner="Loading published taxi summaries...")
def _taxi_results(_spark) -> dict[str, list[dict]]:
    results = data_access.load_taxi_aggregates(_spark)
    return {
        name: [row.asDict(recursive=True) for row in frame.collect()]
        for name, frame in results.items()
    }


def filter_rows(rows: list[dict], column: str, selected: set) -> list[dict]:
    """Apply a simple category selection to collected chart rows."""
    if not selected:
        return []
    return [row for row in rows if row.get(column) in selected]


def _style_chart(fig):
    """Apply consistent styling to Plotly charts."""
    fig.update_layout(
        template="plotly_white",
        font={"family": CHART_FONT, "size": 12, "color": "#334155"},
        title={
            "font": {"size": 17, "color": "#172554"},
            "x": 0.02,
            "xanchor": "left",
        },
        margin={"l": 20, "r": 20, "t": 65, "b": 25},
        hovermode="x unified",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        legend={"orientation": "h", "y": 1.08, "x": 0},
    )
    fig.update_xaxes(showgrid=False, zeroline=False)
    fig.update_yaxes(
        showgrid=True,
        gridcolor="#E8EDF4",
        zeroline=False,
    )
    return fig


def chart_frame(
    rows: list[dict],
    x: str,
    y: str,
    title: str,
    *,
    color: str | None = None,
    labels: dict | None = None,
):
    """Build an interactive Plotly chart from a bounded summary result."""
    if not rows:
        return None

    frame = pd.DataFrame(rows)
    fig = px.bar(
        frame,
        x=x,
        y=y,
        color=color,
        title=title,
        labels=labels or {},
        hover_data=list(frame.columns),
        template="plotly_white",
    )
    fig.update_traces(
        marker_line_width=0,
        opacity=0.9,
    )
    return _style_chart(fig)


def _render_chart(
    rows: list[dict],
    x: str,
    y: str,
    title: str,
    *,
    color: str | None = None,
    labels: dict | None = None,
) -> None:
    fig = chart_frame(rows, x, y, title, color=color, labels=labels)
    if fig is None:
        st.info(f"{title}: no matching data.")
        return

    st.plotly_chart(
        fig,
        use_container_width=True,
        config=CHART_CONFIG,
    )


def _section_heading(title: str, description: str) -> None:
    st.markdown(f"#### {title}")
    st.caption(description)


def _downsample_hourly_chart_frame(
    frame: pd.DataFrame,
    max_points: int = MAX_HOURLY_CHART_POINTS,
) -> pd.DataFrame:
    """Evenly thin chart-only rows, retaining chronological endpoints."""
    if max_points < 2:
        raise ValueError("max_points must be at least 2.")
    if len(frame) <= max_points:
        return frame

    step = max(1, (len(frame) - 1 + max_points - 2) // (max_points - 1))
    indices = list(range(0, len(frame), step))
    if indices[-1] != len(frame) - 1:
        indices.append(len(frame) - 1)
    return frame.iloc[indices].copy()


def _hourly_traffic_chart(rows: list[dict]):
    """Create a chronological line chart from hourly Gold observations."""
    if not rows:
        return None

    frame = pd.DataFrame(rows)
    if "date_time" not in frame or "total_traffic_volume" not in frame:
        raise ValueError(
            "Hourly Gold data requires date_time and total_traffic_volume columns."
        )
    frame["date_time"] = pd.to_datetime(frame["date_time"], errors="coerce")
    frame["total_traffic_volume"] = pd.to_numeric(
        frame["total_traffic_volume"], errors="coerce"
    )
    frame = frame.dropna(subset=["date_time", "total_traffic_volume"])
    frame = frame.sort_values("date_time")
    if frame.empty:
        return None

    frame = _downsample_hourly_chart_frame(frame)

    fig = px.line(
        frame,
        x="date_time",
        y="total_traffic_volume",
        title="Hourly traffic volume over time",
        labels={
            "date_time": "Hour",
            "total_traffic_volume": "Total traffic volume (vehicles)",
        },
        markers=False,
    )
    return _style_chart(fig)


def _render_hourly_traffic_trend(rows: list[dict]) -> None:
    """Render the chronological hourly Gold trend with normal chart controls."""
    _section_heading(
        "Chronological hourly traffic trend",
        "Total traffic volume recorded in each hour, ordered by timestamp.",
    )
    try:
        figure = _hourly_traffic_chart(rows)
    except (KeyError, TypeError, ValueError) as exc:
        st.warning(f"Hourly traffic trend is unavailable: {exc}")
        return
    if figure is None:
        st.info("No timestamped hourly traffic-volume data is available.")
        return
    st.plotly_chart(figure, use_container_width=True, config=CHART_CONFIG)
    if len(rows) > MAX_HOURLY_CHART_POINTS:
        st.caption(
            f"Displayed {MAX_HOURLY_CHART_POINTS:,} evenly spaced points from "
            f"{len(rows):,} hourly observations; Gold data and analytics are unchanged."
        )


def _render_traffic_tab(
    traffic: dict[str, list[dict]],
    hourly_trend_rows: list[dict] | None = None,
) -> None:
    hourly_rows = traffic.get("traffic_by_hour", [])
    weekday_rows = traffic.get("traffic_by_weekday", [])
    level_rows = traffic.get("traffic_by_level", [])

    total_observations = sum(
        int(row.get("observation_count", 0) or 0)
        for row in level_rows
    )
    average_traffic = None

    if hourly_rows:
        weighted_total = sum(
            float(row.get("average_traffic", 0) or 0)
            * int(row.get("observation_count", 0) or 0)
            for row in hourly_rows
        )
        observation_total = sum(
            int(row.get("observation_count", 0) or 0)
            for row in hourly_rows
        )
        if observation_total:
            average_traffic = weighted_total / observation_total

    peak_hour = None
    if hourly_rows:
        peak = max(
            hourly_rows,
            key=lambda row: float(row.get("average_traffic", 0) or 0),
        )
        peak_hour = peak.get("hour")

    st.markdown("### Traffic overview")
    st.caption("Explore historical traffic patterns across hours, weekdays and traffic levels.")

    metric_cols = st.columns(3)
    with metric_cols[0]:
        st.metric("Total observations", f"{total_observations:,}")
    with metric_cols[1]:
        st.metric(
            "Weighted average traffic",
            f"{average_traffic:,.1f}" if average_traffic is not None else "N/A",
            help="Average vehicles per observation, weighted by observation count.",
        )
    with metric_cols[2]:
        st.metric(
            "Peak traffic hour",
            f"{int(peak_hour):02d}:00" if peak_hour is not None else "N/A",
        )

    st.divider()

    _render_hourly_traffic_trend(hourly_trend_rows or [])

    st.divider()

    _section_heading(
        "Hourly traffic profile",
        "Compare average traffic across the hours of the day.",
    )

    hours = sorted({row["hour"] for row in hourly_rows})
    selected_hours = st.multiselect(
        "Filter by hour",
        hours,
        default=hours,
        key="analytics-hours",
        help="Choose the hours included in the chart.",
    )

    filtered_hourly = filter_rows(
        hourly_rows,
        "hour",
        set(selected_hours),
    )

    _render_chart(
        filtered_hourly,
        "hour",
        "average_traffic",
        "Average traffic by hour of day",
        labels={
            "hour": "Hour of day",
            "average_traffic": "Vehicles / observation",
        },
    )

    chart_cols = st.columns(2)

    with chart_cols[0]:
        _section_heading(
            "Weekday patterns",
            "Compare average traffic across weekdays.",
        )
        _render_chart(
            weekday_rows,
            "day_name",
            "average_traffic",
            "Average traffic by weekday",
            labels={
                "day_name": "Weekday",
                "average_traffic": "Vehicles / observation",
            },
        )

    with chart_cols[1]:
        _section_heading(
            "Traffic distribution",
            "Understand how observations are distributed across traffic levels.",
        )
        _render_chart(
            level_rows,
            "traffic_level",
            "observation_count",
            "Observations by traffic level",
            color="traffic_level",
            labels={
                "traffic_level": "Traffic level",
                "observation_count": "Observations",
            },
        )


def _render_weather_tab(traffic: dict[str, list[dict]]) -> None:
    weather_rows = traffic.get("traffic_by_weather", [])

    st.markdown("### Weather impact analysis")
    st.caption(
        "Explore the relationship between precipitation and average traffic "
        "across recorded weather categories."
    )

    if not weather_rows:
        st.info("No weather summary data is available.")
        return

    categories = sorted(
        {
            row["weather_main"]
            for row in weather_rows
            if row.get("weather_main") is not None
        }
    )

    selected_categories = st.multiselect(
        "Weather categories",
        categories,
        default=categories,
        key="analytics-weather-categories",
    )

    selected_weather = filter_rows(
        weather_rows,
        "weather_main",
        set(selected_categories),
    )

    if not selected_weather:
        st.info("Select at least one weather category to view the relationship.")
        return

    weather_frame = pd.DataFrame(selected_weather)

    metric_cols = st.columns(3)
    with metric_cols[0]:
        st.metric("Weather categories", f"{len(selected_weather):,}")
    with metric_cols[1]:
        st.metric(
            "Total observations",
            f"{int(weather_frame['observation_count'].sum()):,}",
        )
    with metric_cols[2]:
        st.metric(
            "Average precipitation",
            f"{weather_frame['average_precipitation_mm'].mean():.2f} mm",
        )

    scatter = px.scatter(
        weather_frame,
        x="average_precipitation_mm",
        y="average_traffic",
        size="observation_count",
        color="weather_main",
        hover_name="weather_main",
        hover_data=[
            "observation_count",
            "average_precipitation_mm",
            "average_traffic",
        ],
        title="Average traffic versus average precipitation",
        labels={
            "average_precipitation_mm": "Average precipitation (mm)",
            "average_traffic": "Average vehicles / observation",
            "weather_main": "Weather category",
            "observation_count": "Observations",
        },
    )
    scatter.update_traces(marker={"opacity": 0.8, "line": {"width": 1}})
    _style_chart(scatter)
    scatter.update_layout(hovermode="closest")

    st.plotly_chart(
        scatter,
        use_container_width=True,
        config=CHART_CONFIG,
    )

    st.caption(
        "Bubble size represents the number of observations. "
        "This chart shows association, not proof of causation."
    )


def _render_taxi_tab(spark) -> None:
    st.markdown("### Taxi analytics")
    st.caption(
        "Explore the published taxi aggregate products without reprocessing "
        "the underlying trip records."
    )

    taxi = _taxi_results(spark)

    chart_specs = [
        (
            "pickup_hour",
            "pickup_hour",
            "Trips by pickup hour",
            [
                "trip_count",
                "average_duration_minutes",
                "average_distance",
                "average_fare",
                "average_total_amount",
            ],
            "Pickup hour",
        ),
        (
            "payment_type",
            "payment_type",
            "Trips by payment type",
            [
                "trip_count",
                "average_fare",
                "average_tip",
                "average_total_amount",
            ],
            "Payment type",
        ),
        (
            "pickup_location",
            "PULocationID",
            "Top pickup locations",
            [
                "trip_count",
                "average_distance",
                "average_total_amount",
            ],
            "Pickup location ID",
        ),
        (
            "distance_band",
            "distance_band",
            "Trips by distance band",
            [
                "trip_count",
                "average_duration_minutes",
                "average_fare",
                "average_total_amount",
            ],
            "Distance band",
        ),
    ]

    pickup_hour_rows = taxi.get("pickup_hour", [])
    total_trips = sum(
        int(row.get("trip_count", 0) or 0)
        for row in pickup_hour_rows
    )

    payment_rows = taxi.get("payment_type", [])
    location_rows = taxi.get("pickup_location", [])

    metric_cols = st.columns(3)
    with metric_cols[0]:
        st.metric("Published trip count", f"{total_trips:,}")
    with metric_cols[1]:
        st.metric("Payment categories", f"{len(payment_rows):,}")
    with metric_cols[2]:
        st.metric("Pickup locations shown", f"{len(location_rows):,}")

    st.divider()

    for index, (name, x, title, measures, x_label) in enumerate(chart_specs):
        rows = taxi.get(name, [])

        if not rows:
            st.info(f"{title}: no data available.")
            continue

        present = [
            measure
            for measure in measures
            if measure in rows[0]
        ]

        if not present:
            st.info(f"{title}: no supported measures are available.")
            continue

        with st.container(border=True):
            _section_heading(
                title,
                "Select a measure to explore this published taxi summary.",
            )

            measure = st.selectbox(
                "Metric",
                present,
                index=0,
                format_func=lambda value: value.replace("_", " ").title(),
                key=f"taxi-measure-{name}",
            )

            _render_chart(
                rows,
                x,
                measure,
                f"{title} — {measure.replace('_', ' ').title()}",
                labels={
                    x: x_label,
                    measure: measure.replace("_", " ").title(),
                },
            )


@st.cache_data(ttl=300, show_spinner="Reading uploaded dataset sample...")
def _cached_uploaded_inspection(
    _spark,
    path: str,
    modified: str | None,
    filename: str,
    file_format: str,
    discovered_files: list[dict[str, Any]],
):
    """Cache inspection by staged path, file metadata, and discovery snapshot."""
    return data_access_uploaded.inspect_uploaded_file(
        _spark,
        {
            "hdfs_path": path,
            "modification_time": modified,
            "filename": filename,
            "format": file_format,
        },
        discovered_files=discovered_files,
    )


def _uploaded_chart_options(
    columns: list[dict[str, str]],
    sample: pd.DataFrame | None = None,
) -> dict[str, list[str]]:
    """List custom chart choices supported by schema and sample values."""
    numeric = [column["name"] for column in columns if column["category"] == "numeric"]
    categorical = [column["name"] for column in columns if column["category"] == "categorical"]
    date_time = [
        column["name"] for column in columns
        if column["category"] in {"date", "timestamp"}
    ]
    options: dict[str, list[str]] = {}
    if numeric:
        options["Numeric histogram"] = numeric
        options["Numeric box plot"] = numeric
    if len(numeric) >= 2:
        options["Numeric scatter plot"] = numeric
        options["Correlation heatmap"] = numeric
    if categorical:
        options["Categorical frequency"] = categorical
        if sample is None or any(2 <= sample[name].nunique(dropna=True) <= 8 for name in categorical):
            options["Pie / donut"] = categorical
    if numeric and categorical:
        options["Numeric by category"] = numeric
    if numeric and date_time:
        options["Time series"] = date_time
    return options


def _build_uploaded_chart(
    sample: pd.DataFrame,
    columns: list[dict[str, str]],
    chart_type: str,
    x: str,
    y: str | None = None,
    *,
    group: str | None = None,
    aggregation: str = "mean",
):
    """Build a Plotly chart from the bounded sample after validating columns."""
    categories = {column["name"]: column["category"] for column in columns}
    if x not in sample.columns:
        raise ValueError("Choose a column present in the uploaded sample.")

    if chart_type in {"Numeric histogram", "Numeric distribution"}:
        if categories.get(x) != "numeric":
            raise ValueError("Histograms require a numeric column.")
        values = sample[x].dropna()
        if len(values) < 2 or values.nunique() < 2:
            raise ValueError("At least two distinct numeric observations are required.")
        fig = px.histogram(sample, x=x, title=f"Sample distribution of {x}", labels={x: x})
    elif chart_type == "Numeric box plot":
        if categories.get(x) != "numeric":
            raise ValueError("Box plots require a numeric column.")
        values = sample[x].dropna()
        if len(values) < 2 or values.nunique() < 2:
            raise ValueError("At least two distinct numeric observations are required.")
        fig = px.box(sample, y=x, title=f"Sample spread of {x}", labels={x: x})
    elif chart_type in {"Numeric scatter plot", "Numeric comparison"}:
        if categories.get(x) != "numeric" or categories.get(y) != "numeric":
            raise ValueError("Scatter plots require two numeric columns.")
        if x == y:
            raise ValueError("Choose two different numeric columns.")
        pairs = sample[[x, y]].dropna()
        if len(pairs) < 3:
            raise ValueError("At least three complete observations are required.")
        fig = px.scatter(pairs, x=x, y=y, title=f"Sample comparison: {x} vs {y}")
    elif chart_type in {"Categorical frequency", "Categorical counts"}:
        if categories.get(x) != "categorical":
            raise ValueError("Frequency charts require a categorical column.")
        counts = sample[x].dropna().astype("string").value_counts()
        if counts.empty:
            raise ValueError("No non-missing sample values are available for this category.")
        count_frame = counts.rename_axis(x).reset_index(name="sample_count")
        fig = px.bar(count_frame, x=x, y="sample_count", title=f"Sample frequency of {x}")
    elif chart_type == "Pie / donut":
        if categories.get(x) != "categorical":
            raise ValueError("Pie charts require a categorical column.")
        counts = sample[x].dropna().astype("string").value_counts()
        if not 2 <= len(counts) <= 8:
            raise ValueError("Pie/donut charts require 2?8 observed categories.")
        fig = px.pie(names=counts.index, values=counts.values, hole=0.45, title=f"Sample share by {x}")
    elif chart_type in {"Numeric by category", "Numeric grouped by category"}:
        category = group or y
        if categories.get(x) != "numeric" or categories.get(category) != "categorical":
            raise ValueError("Grouped charts require a numeric measure and categorical group.")
        if aggregation not in {"mean", "sum", "min", "max"}:
            raise ValueError("Aggregation must be mean, sum, min, or max.")
        usable = sample[[category, x]].dropna()
        if usable.empty:
            raise ValueError("No complete sample rows are available to group.")
        grouped = usable.groupby(category, as_index=False, observed=True)[x].agg(aggregation)
        fig = px.bar(
            grouped, x=category, y=x,
            title=f"Sample {aggregation} of {x} by {category}",
            labels={category: category, x: f"Sample {aggregation} of {x}"},
        )
    elif chart_type == "Time series":
        if categories.get(x) not in {"date", "timestamp"} or categories.get(y) != "numeric":
            raise ValueError("Time series require a date/time column and numeric measure.")
        usable = sample[[x, y]].dropna().sort_values(x)
        if len(usable) < 3 or usable[x].nunique() < 2:
            raise ValueError("At least three observations over two time points are required.")
        fig = px.line(usable, x=x, y=y, markers=True, title=f"Sample {y} over time")
    elif chart_type == "Correlation heatmap":
        numeric = [column["name"] for column in columns if column["category"] == "numeric"]
        if len(numeric) < 2:
            raise ValueError("Correlation heatmaps require at least two numeric columns.")
        correlation_data = sample[numeric].apply(pd.to_numeric, errors="coerce")
        if len(correlation_data.dropna(how="all")) < 3:
            raise ValueError("At least three sample observations are required.")
        correlation = correlation_data.corr(min_periods=3)
        if correlation.dropna(how="all").shape[0] < 2:
            raise ValueError("Not enough complete numeric data for correlation.")
        fig = px.imshow(
            correlation, text_auto=".2f", zmin=-1, zmax=1,
            color_continuous_scale="RdBu_r", title="Sample numeric correlation",
            labels={"color": "Sample correlation"},
        )
    else:
        raise ValueError("Choose a supported chart type.")

    return _style_chart(fig)


def _automatic_uploaded_charts(
    sample: pd.DataFrame,
    columns: list[dict[str, str]],
    *,
    max_charts: int = 24,
) -> list[tuple[str, Any]]:
    """Build a bounded gallery of suitable charts from the analytical sample."""
    if len(sample) < 2:
        return []

    type_by_name = {column["name"]: column["category"] for column in columns}
    numeric = [name for name, kind in type_by_name.items() if kind == "numeric"]
    categorical = [name for name, kind in type_by_name.items() if kind == "categorical"]
    date_time = [name for name, kind in type_by_name.items() if kind in {"date", "timestamp"}]
    charts: list[tuple[str, Any]] = []

    def add(title: str, kind: str, x: str, y: str | None = None, **kwargs) -> None:
        if len(charts) >= max_charts:
            return
        try:
            figure = _build_uploaded_chart(sample, columns, kind, x, y, **kwargs)
        except (KeyError, TypeError, ValueError):
            return
        charts.append((title, figure))

    for name in numeric:
        if sample[name].dropna().nunique() >= 2:
            add(f"Distribution of {name}", "Numeric histogram", name)
            add(f"Box plot of {name}", "Numeric box plot", name)
    for name in categorical:
        counts = sample[name].dropna().astype("string").value_counts()
        if not counts.empty:
            add(f"Frequency of {name}", "Categorical frequency", name)
        if 2 <= len(counts) <= 8:
            add(f"Share by {name}", "Pie / donut", name)
    for category in categorical:
        if not 2 <= sample[category].nunique(dropna=True) <= 20:
            continue
        for measure in numeric:
            for method in ("mean", "sum", "min", "max"):
                add(
                    f"{method.title()} {measure} by {category}",
                    "Numeric by category", measure,
                    group=category, aggregation=method,
                )
    for index, first in enumerate(numeric):
        for second in numeric[index + 1:]:
            add(f"{first} vs {second}", "Numeric scatter plot", first, second)
    for time_column in date_time:
        if sample[time_column].nunique(dropna=True) >= 2:
            for measure in numeric:
                add(f"{measure} over {time_column}", "Time series", time_column, measure)
    if len(numeric) >= 2:
        add("Numeric correlation heatmap", "Correlation heatmap", numeric[0])
    return charts


def _render_uploaded_tab(spark) -> None:
    """Display a sampled overview, generated chart gallery, and custom charts."""
    st.markdown("### Uploaded dataset analytics")
    st.caption(
        "Explore files in HDFS staging. Preview, statistics, and charts use "
        "a bounded sample; they do not publish or change uploaded data."
    )
    try:
        uploads = data_access_uploaded.discover_uploaded_files()
    except Exception as exc:
        st.warning(f"Uploaded datasets could not be discovered: {exc}")
        return
    if not uploads:
        st.info("No CSV or Parquet uploads are available in HDFS staging.")
        return

    labels = [f"{item['filename']} ({item['format']})" for item in uploads]
    selected_label = st.selectbox("Select uploaded dataset", labels, key="uploaded-analytics-file")
    selected = uploads[labels.index(selected_label)]
    st.write(f"**Filename:** {selected['filename']}")
    st.write(f"**Format:** {selected['format'].upper()}")
    st.write(f"**HDFS path:** `{selected['hdfs_path']}`")
    if selected.get("modification_time"):
        st.write(f"**Modified (UTC):** {selected['modification_time']}")

    try:
        inspected = _cached_uploaded_inspection(
            spark,
            selected["hdfs_path"],
            selected.get("modification_time"),
            selected["filename"],
            selected["format"],
            uploads,
        )
    except Exception as exc:
        st.warning(f"The selected uploaded dataset could not be read: {exc}")
        return

    statistics = inspected["statistics"]
    numeric_stats = [row for row in statistics if row["category"] == "numeric"]
    missing_total = sum(row["sample_null_count"] for row in statistics)
    st.markdown("#### Analytical sample overview")
    metric_columns = st.columns(4)
    metric_columns[0].metric("Sample rows", f"{inspected['sample_rows']:,}")
    metric_columns[1].metric("Columns", f"{len(inspected['columns']):,}")
    metric_columns[2].metric("Missing sample values", f"{missing_total:,}")
    metric_columns[3].metric("Sample limit", f"{inspected['sample_limit']:,} rows")
    averages = [
        {"Column": row["column"], "Sample average": row.get("sample_mean")}
        for row in numeric_stats
    ]
    if averages:
        st.dataframe(pd.DataFrame(averages), use_container_width=True, hide_index=True)
    st.caption(inspected["statistics_scope"])
    st.caption(
        "Overview statistics and charts describe only this analytical sample, "
        "not full-dataset totals."
    )
    with st.expander("Schema, preview, and sample statistics", expanded=False):
        st.markdown("**Column schema**")
        st.dataframe(pd.DataFrame(inspected["columns"]), use_container_width=True, hide_index=True)
        st.markdown("**Preview (maximum 100 rows)**")
        st.dataframe(inspected["preview"], use_container_width=True, hide_index=True)
        st.markdown("**Descriptive statistics for the sample**")
        st.dataframe(pd.DataFrame(statistics), use_container_width=True, hide_index=True)

    charts = _automatic_uploaded_charts(inspected["sample"], inspected["columns"])
    st.markdown("#### Automatic chart gallery")
    if not charts:
        st.info(
            "No automatic charts fit this sample. Many chart types need at least "
            "two distinct values and three complete observations."
        )
    else:
        if len(charts) == 24:
            st.caption("Gallery is limited to 24 charts for responsive rendering.")
        for index in range(0, len(charts), 2):
            chart_columns = st.columns(2)
            for slot, (title, figure) in zip(chart_columns, charts[index:index + 2]):
                with slot:
                    st.plotly_chart(
                        figure,
                        use_container_width=True,
                        config={
                            **CHART_CONFIG,
                            "toImageButtonOptions": {
                                **CHART_CONFIG["toImageButtonOptions"],
                                "filename": f"trafficflow_{selected['filename']}_{index + 1}",
                            },
                        },
                        key=f"uploaded-auto-{selected['hdfs_path']}-{index}-{title}",
                    )

    st.markdown("#### Custom chart builder")
    options = _uploaded_chart_options(inspected["columns"], inspected["sample"])
    if not options:
        st.info("No supported columns are available for a custom chart.")
        return
    chart_type = st.selectbox("Chart type", list(options), key="uploaded-analytics-chart-type")
    numeric = [column["name"] for column in inspected["columns"] if column["category"] == "numeric"]
    categorical = [column["name"] for column in inspected["columns"] if column["category"] == "categorical"]
    date_time = [column["name"] for column in inspected["columns"] if column["category"] in {"date", "timestamp"}]
    x: str | None = None
    y: str | None = None
    group: str | None = None
    aggregation = "mean"

    if chart_type in {"Numeric histogram", "Numeric box plot"}:
        x = st.selectbox("Numeric column", options[chart_type], key="uploaded-chart-x")
    elif chart_type in {"Numeric scatter plot", "Correlation heatmap"}:
        cols = st.columns(2)
        with cols[0]:
            x = st.selectbox("X numeric column", numeric, key="uploaded-chart-x")
        if chart_type == "Numeric scatter plot":
            with cols[1]:
                y = st.selectbox("Y numeric column", [column for column in numeric if column != x], key="uploaded-chart-y")
    elif chart_type in {"Categorical frequency", "Pie / donut"}:
        x = st.selectbox("Category column", options[chart_type], key="uploaded-chart-x")
    elif chart_type == "Numeric by category":
        cols = st.columns(2)
        with cols[0]:
            x = st.selectbox("Numeric measure", numeric, key="uploaded-chart-x")
        with cols[1]:
            group = st.selectbox("Grouping column", categorical, key="uploaded-chart-group")
        aggregation = st.selectbox("Aggregation", ["mean", "sum", "min", "max"], key="uploaded-chart-aggregation")
    elif chart_type == "Time series":
        cols = st.columns(2)
        with cols[0]:
            x = st.selectbox("Date/time column", date_time, key="uploaded-chart-x")
        with cols[1]:
            y = st.selectbox("Numeric measure", numeric, key="uploaded-chart-y")

    try:
        figure = _build_uploaded_chart(
            inspected["sample"], inspected["columns"], chart_type, x or "", y,
            group=group, aggregation=aggregation,
        )
    except (KeyError, TypeError, ValueError) as exc:
        st.info(f"This chart configuration is not suitable: {exc}")
    else:
        st.plotly_chart(
            figure,
            use_container_width=True,
            config=CHART_CONFIG,
            key=f"uploaded-custom-{selected['hdfs_path']}",
        )

def _render_selected_analytics_section(spark, selected_section: str) -> None:
    """Load only the selected Analytics section's data."""
    if selected_section == "Traffic patterns":
        try:
            traffic = _traffic_results(spark)
        except Exception as exc:
            st.warning(f"Traffic analytics are unavailable: {exc}")
            st.info("Traffic charts require the traffic features Gold product.")
            return
        try:
            hourly_trend = _hourly_traffic_trend(spark)
        except Exception as exc:
            hourly_trend = []
            st.warning(f"Hourly traffic trend is unavailable: {exc}")
        _render_traffic_tab(traffic, hourly_trend)
    elif selected_section == "Weather impact":
        try:
            traffic = _traffic_results(spark)
        except Exception as exc:
            st.warning(f"Traffic analytics are unavailable: {exc}")
            st.info("Weather charts require the traffic/weather features Gold product.")
            return
        _render_weather_tab(traffic)
    elif selected_section == "Taxi analytics":
        try:
            _render_taxi_tab(spark)
        except Exception as exc:
            st.warning(f"Published taxi analytics are unavailable: {exc}")
    elif selected_section == "Uploaded Dataset":
        _render_uploaded_tab(spark)


def render(spark) -> None:
    """Render analytics for only the selected section."""
    st.markdown(
        '<div class="tf-eyebrow">DATA ANALYSIS</div>'
        '<h1 class="tf-page-title">Analytics</h1>',
        unsafe_allow_html=True,
    )
    st.caption(
        "Discover patterns across traffic, weather conditions and taxi activity."
    )

    selected_section = st.radio(
        "Analytics section",
        ["Traffic patterns", "Weather impact", "Taxi analytics", "Uploaded Dataset"],
        horizontal=True,
        key="analytics-section",
    )
    _render_selected_analytics_section(spark, selected_section)
