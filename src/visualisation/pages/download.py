
"""Bounded, on-demand CSV exports of existing dashboard products."""

import streamlit as st

from src.visualisation import data_access


DOWNLOADS = {
    "Traffic features": (
        "traffic_features_v1",
        data_access.TRAFFIC_FEATURES_PATH,
    ),
    "Hourly traffic": (
        "traffic_hourly_v1",
        data_access.TRAFFIC_HOURLY_PATH,
    ),
    **{
        f"Taxi {name.replace('_', ' ').title()}": (
            f"taxi_by_{name}_v1",
            path,
        )
        for name, path in data_access.TAXI_AGGREGATE_PATHS.items()
    },
    "Streaming window metrics": (
        "traffic_window_metrics_v1",
        data_access.STREAMING_METRICS_PATH,
    ),
}


PRODUCT_DESCRIPTIONS = {
    "Traffic features": (
        "Joined traffic and weather observations with engineered "
        "features for downstream analysis."
    ),
    "Hourly traffic": (
        "Aggregated traffic observations organised by hour."
    ),
    "Taxi Pickup Hour": (
        "Taxi trip aggregates grouped by pickup hour."
    ),
    "Taxi Payment Type": (
        "Taxi trip aggregates grouped by payment type."
    ),
    "Taxi Pickup Location": (
        "Taxi trip aggregates grouped by pickup location."
    ),
    "Taxi Distance Band": (
        "Taxi trip aggregates grouped by trip distance."
    ),
    "Streaming window metrics": (
        "Five-minute traffic window metrics produced by the streaming pipeline."
    ),
}


def _to_csv_bytes(frame, max_rows: int = 100_000) -> bytes:
    """Collect at most max_rows plus one sentinel row for an in-memory CSV."""
    rows = frame.limit(max_rows + 1).collect()

    if len(rows) > max_rows:
        raise ValueError(
            f"Export exceeds the {max_rows:,}-row limit; "
            "narrow the dataset first."
        )

    import pandas as pd

    return pd.DataFrame(
        [row.asDict(recursive=True) for row in rows]
    ).to_csv(index=False).encode("utf-8")


@st.cache_data(ttl=300, show_spinner=False)
def _cached_csv(_spark, path: str) -> bytes:
    """Load and cache a bounded CSV export for five minutes."""
    if path == data_access.STREAMING_METRICS_PATH:
        frame = data_access.load_streaming_metrics(_spark)
    else:
        frame = _spark.read.parquet(path)

    return _to_csv_bytes(frame)


def _format_size(size_bytes: int) -> str:
    """Format an export size for display."""
    if size_bytes < 1024:
        return f"{size_bytes} B"
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} KB"
    return f"{size_bytes / (1024 * 1024):.2f} MB"


def render(spark) -> None:
    """Render the bounded product download page."""

    st.markdown(
        '<div class="tf-eyebrow">DATA EXPORT</div>'
        '<h1 class="tf-page-title">Download Products</h1>'
        '<p class="tf-page-subtitle">'
        'Export published TrafficFlow data products for offline analysis, '
        'reporting, and further exploration.'
        '</p>',
        unsafe_allow_html=True,
    )

    st.markdown("")

    # Export overview
    col1, col2, col3 = st.columns(3)

    with col1:
        st.metric("Available products", len(DOWNLOADS))

    with col2:
        st.metric("Export format", "CSV")

    with col3:
        st.metric("Maximum rows", "100,000")

    st.markdown("")

    # Export configuration
    with st.container(border=True):
        st.markdown(
            '<div class="tf-section-label">01 · SELECT DATA PRODUCT</div>',
            unsafe_allow_html=True,
        )

        selected = st.selectbox(
            "Choose a product",
            list(DOWNLOADS),
            key="download-product",
            help="Select an existing published product to export.",
        )

        name, path = DOWNLOADS[selected]

        description = PRODUCT_DESCRIPTIONS.get(
            selected,
            "An existing TrafficFlow analytical data product.",
        )

        st.markdown(f"**{selected}**")
        st.caption(description)

        st.markdown("---")

        left, right = st.columns(2)

        with left:
            st.caption("PRODUCT ID")
            st.code(name, language=None)

        with right:
            st.caption("EXPORT FORMAT")
            st.code("CSV · UTF-8", language=None)

    # Generate and download
    st.markdown("")

    with st.container(border=True):
        st.markdown(
            '<div class="tf-section-label">02 · GENERATE EXPORT</div>',
            unsafe_allow_html=True,
        )

        st.caption(
            "The export is generated from the existing Parquet product. "
            "No source data or curated products are modified."
        )

        st.info(
            "Exports are limited to 100,000 rows. "
            "Products exceeding this limit will not be downloaded."
        )

        if st.button(
            "Generate export",
            key="generate-export",
            type="primary",
        ):
            with st.spinner("Preparing CSV export..."):
                try:
                    st.session_state["generated_csv_export"] = {
                        "product": selected,
                        "name": name,
                        "csv_bytes": _cached_csv(spark, path),
                    }
                except Exception as exc:
                    st.session_state.pop("generated_csv_export", None)
                    st.error(f"The selected product could not be exported: {exc}")
                else:
                    st.success(f"CSV export for {selected} is ready to download.")

        generated_export = st.session_state.get("generated_csv_export")
        if generated_export and generated_export["product"] == selected:
            csv_bytes = generated_export["csv_bytes"]
            file_size = _format_size(len(csv_bytes))

            metric_col1, metric_col2 = st.columns(2)

            with metric_col1:
                st.metric("Export size", file_size)

            with metric_col2:
                st.metric("File type", "CSV")

            st.download_button(
                label=f"Download {selected} as CSV",
                data=csv_bytes,
                file_name=f"{name}.csv",
                mime="text/csv",
                key=f"download-{name}",
                help="Save the generated CSV file to your computer.",
            )

            st.caption(
                "This generated export remains available in this session."
            )

    st.markdown("")
    st.caption(
        "TrafficFlow · Data exports are read-only and generated on demand."
    )
