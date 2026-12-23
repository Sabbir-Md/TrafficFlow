
"""Interactive catalogue for existing TrafficFlow data products."""

import pandas as pd
import streamlit as st

from src.visualisation import data_access


PRODUCTS = [
    {
        "name": "traffic_features_v1",
        "layer": "Gold",
        "path": data_access.TRAFFIC_FEATURES_PATH,
        "contract": "contracts/traffic_features_v1.yaml",
        "expected_rows": 48_187,
        "description": "Enriched traffic and weather observations.",
    },
    {
        "name": "traffic_hourly_v1",
        "layer": "Gold",
        "path": data_access.TRAFFIC_HOURLY_PATH,
        "contract": "contracts/traffic_hourly_v1.yaml",
        "expected_rows": 40_575,
        "description": "Hourly traffic aggregation and historical trends.",
    },
    *[
        {
            "name": f"taxi_by_{name}_v1",
            "layer": "Analytics",
            "path": path,
            "contract": None,
            "expected_rows": {
                "pickup_hour": 24,
                "payment_type": 5,
                "pickup_location": 20,
                "distance_band": 5,
            }[name],
            "description": {
                "pickup_hour": "Taxi trip patterns by pickup hour.",
                "payment_type": "Taxi trips grouped by payment category.",
                "pickup_location": "Top taxi pickup locations.",
                "distance_band": "Taxi trips grouped by distance range.",
            }[name],
        }
        for name, path in data_access.TAXI_AGGREGATE_PATHS.items()
    ],
    {
        "name": "traffic_window_metrics_v1",
        "layer": "Gold / streaming",
        "path": data_access.STREAMING_METRICS_PATH,
        "contract": "contracts/traffic_window_metrics_v1.yaml",
        "expected_rows": None,
        "description": "Five-minute event-time traffic window metrics.",
    },
]


def product_display_rows(products: list[dict]) -> list[dict]:
    """Create concise, accurate catalogue rows for display and tests."""
    return [
        {
            "Product": product["name"],
            "Layer": product["layer"],
            "Expected rows": product["expected_rows"] or "Variable",
            "Contract": product["contract"] or "Not defined",
            "HDFS location": product["path"],
        }
        for product in products
    ]


@st.cache_data(ttl=600, show_spinner=False)
def _schema_for_product(
    _spark,
    product_name: str,
    path: str,
) -> list[dict[str, str]]:
    """Load and cache schema metadata only for the selected product."""
    try:
        schema = _spark.read.parquet(path).schema
        return [
            {
                "name": field.name,
                "type": field.dataType.simpleString(),
                "nullable": str(field.nullable),
            }
            for field in schema.fields
        ]
    except Exception as exc:
        return [{"error": str(exc)}]


def _render_product_summary() -> None:
    gold_count = sum(
        product["layer"] == "Gold"
        for product in PRODUCTS
    )
    analytics_count = sum(
        product["layer"] == "Analytics"
        for product in PRODUCTS
    )
    streaming_count = sum(
        "streaming" in product["layer"].lower()
        for product in PRODUCTS
    )

    cols = st.columns(4)
    with cols[0]:
        st.metric("Total products", len(PRODUCTS))
    with cols[1]:
        st.metric("Gold products", gold_count)
    with cols[2]:
        st.metric("Analytics products", analytics_count)
    with cols[3]:
        st.metric("Streaming products", streaming_count)


def render(spark) -> None:
    """Render the TrafficFlow dataset catalogue."""
    st.markdown(
        '<div class="tf-eyebrow">DATA MANAGEMENT</div>'
        '<h1 class="tf-page-title">Dataset Catalogue</h1>',
        unsafe_allow_html=True,
    )
    st.caption(
        "Explore published TrafficFlow products, storage locations, "
        "contract references and schemas."
    )

    _render_product_summary()

    st.divider()

    st.markdown("### Published data products")
    st.caption(
        "Expected row counts are reference counts, not live HDFS scans."
    )

    search = st.text_input(
        "Search products",
        placeholder="Search by product name or layer...",
        key="catalog-search",
    )

    filtered_products = [
        product
        for product in PRODUCTS
        if search.lower() in (
            product["name"] + " " + product["layer"]
        ).lower()
    ]

    if filtered_products:
        st.dataframe(
            pd.DataFrame(product_display_rows(filtered_products)),
            use_container_width=True,
            hide_index=True,
            column_config={
                "Product": st.column_config.TextColumn(
                    "Product",
                    width="medium",
                ),
                "Layer": st.column_config.TextColumn(
                    "Layer",
                    width="small",
                ),
                "Expected rows": st.column_config.TextColumn(
                    "Expected rows",
                    width="small",
                ),
                "Contract": st.column_config.TextColumn(
                    "Contract",
                    width="medium",
                ),
                "HDFS location": st.column_config.TextColumn(
                    "HDFS location",
                    width="large",
                ),
            },
        )
    else:
        st.info("No products match your search.")

    st.divider()

    if not filtered_products:
        return

    st.markdown("### Product details and schema")
    st.caption(
        "Select a published product to inspect its description, "
        "contract reference, HDFS location and column definitions."
    )

    product_names = [
        product["name"]
        for product in filtered_products
    ]

    selected = st.selectbox(
        "Select product",
        product_names,
        key="catalog-product",
    )

    product = next(
        item for item in PRODUCTS
        if item["name"] == selected
    )

    detail_cols = st.columns(2)

    with detail_cols[0]:
        st.markdown("**Description**")
        st.write(product["description"])

        st.markdown("**Data layer**")
        st.write(product["layer"])

    with detail_cols[1]:
        st.markdown("**Expected rows**")
        st.write(
            f"{product['expected_rows']:,}"
            if product["expected_rows"] is not None
            else "Variable"
        )

        st.markdown("**Contract**")
        st.write(product["contract"] or "Not defined")

    st.markdown("**HDFS location**")
    st.code(product["path"], language="text")

    st.divider()

    st.markdown("### Column schema")

    schema_rows = _schema_for_product(
        spark,
        product["name"],
        product["path"],
    )

    if schema_rows and "error" in schema_rows[0]:
        st.info(
            f"Schema unavailable: {schema_rows[0]['error']}"
        )
        return

    schema_cols = st.columns(2)

    with schema_cols[0]:
        st.metric("Columns", len(schema_rows))

    with schema_cols[1]:
        nullable_count = sum(
            row["nullable"].lower() == "true"
            for row in schema_rows
        )
        st.metric("Nullable columns", nullable_count)

    st.dataframe(
        pd.DataFrame(schema_rows),
        use_container_width=True,
        hide_index=True,
        column_config={
            "name": st.column_config.TextColumn("Column name"),
            "type": st.column_config.TextColumn("Data type"),
            "nullable": st.column_config.TextColumn("Nullable"),
        },
    )
