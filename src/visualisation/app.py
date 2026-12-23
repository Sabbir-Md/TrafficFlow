"""Streamlit entry point for the TrafficFlow dashboard."""

import streamlit as st

from src.visualisation import data_access
from src.visualisation.pages import analytics, dashboard, datasets, download, upload


st.set_page_config(
    page_title="TrafficFlow Analytics",
    page_icon="\U0001F6A6",
    layout="wide",
)

st.markdown(
    """
    <style>
      :root {
        --tf-blue: #2563eb;
        --tf-blue-soft: #eff6ff;
        --tf-teal: #0d9488;
        --tf-violet: #7c3aed;
        --tf-ink: #172b4d;
        --tf-muted: #64748b;
        --tf-line: #e6edf5;
        --tf-surface: #ffffff;
        --tf-background: #f5f8fc;
      }

      .stApp {
        background: var(--tf-background);
        color: var(--tf-ink);
        font-family: Inter, ui-sans-serif, system-ui, sans-serif;
      }

      .block-container {
        max-width: 1560px;
        padding-top: 3rem;
        padding-bottom: 2.5rem;
      }

      /* Light navigation */
      [data-testid="stSidebar"] {
        background: #ffffff;
        border-right: 1px solid var(--tf-line);
      }

      [data-testid="stSidebar"] * {
        color: var(--tf-ink);
      }

      [data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p {
        color: var(--tf-muted);
      }

      [data-testid="stSidebar"] [data-testid="stPageLink-NavLink"] {
        border-radius: 10px;
        margin: 4px 0;
        transition: background .15s ease;
      }

      [data-testid="stSidebar"] [data-testid="stPageLink-NavLink"]:hover {
        background: #f1f5f9;
      }

      [data-testid="stSidebar"] [aria-current="page"] {
        background: var(--tf-blue-soft);
        border-radius: 10px;
        box-shadow: inset 3px 0 var(--tf-blue);
      }

      /* Typography */
      h1, h2, h3 {
        color: var(--tf-ink);
        letter-spacing: -.035em;
      }

      h1 {
        font-weight: 760;
      }

      h2, h3 {
        font-weight: 700;
      }

      [data-testid="stCaptionContainer"] {
        color: var(--tf-muted);
      }

      /* KPI surfaces */
      [data-testid="stMetric"] {
        background: var(--tf-surface);
        border: 1px solid var(--tf-line);
        border-radius: 14px;
        padding: 16px 18px;
        box-shadow: 0 3px 12px rgba(23, 43, 77, .035);
      }

      [data-testid="stMetricLabel"] {
        color: var(--tf-muted);
        font-size: .78rem;
        font-weight: 650;
        letter-spacing: .025em;
      }

      [data-testid="stMetricValue"] {
        color: var(--tf-ink);
        font-weight: 760;
        font-size: clamp(1.05rem, 1.8vw, 1.65rem);
        line-height: 1.25;
        overflow-wrap: anywhere;
      }

      /* Containers and tabs */
      [data-testid="stVerticalBlockBorderWrapper"] {
        border-color: var(--tf-line);
        border-radius: 14px;
        background: var(--tf-surface);
        box-shadow: 0 3px 14px rgba(23, 43, 77, .03);
      }

      [data-testid="stTabs"] button {
        font-weight: 650;
      }

      [data-testid="stTabs"] button[aria-selected="true"] {
        color: var(--tf-blue);
      }

      /* Controls */
      [data-testid="stDownloadButton"] button,
      [data-testid="stFormSubmitButton"] button {
        border-radius: 9px;
        font-weight: 650;
      }

      [data-testid="stBaseButton-primary"] {
        background: var(--tf-blue);
        border-color: var(--tf-blue);
      }

      /* TrafficFlow sidebar identity */
      .tf-brand {
        padding: 8px 4px 22px;
        margin-bottom: 18px;
        border-bottom: 1px solid var(--tf-line);
      }

      .tf-brand-mark {
        display: inline-flex;
        width: 38px;
        height: 38px;
        align-items: center;
        justify-content: center;
        border-radius: 11px;
        background: linear-gradient(135deg, #2563eb, #0d9488);
        color: #ffffff !important;
        font-size: 15px;
        font-weight: 800;
        letter-spacing: -.04em;
        margin-right: 10px;
        vertical-align: middle;
      }

      .tf-brand-name {
        color: var(--tf-ink) !important;
        font-size: 19px;
        font-weight: 780;
        letter-spacing: -.045em;
        vertical-align: middle;
      }

      .tf-brand-sub {
        color: var(--tf-muted) !important;
        font-size: 10px;
        font-weight: 650;
        letter-spacing: .13em;
        text-transform: uppercase;
        margin: 8px 0 0 48px;
      }

      /* Reusable page heading styles */
      .tf-eyebrow {
        display: block;
        color: var(--tf-blue);
        font-family: Inter, sans-serif;
        font-size: .8rem;
        font-weight: 750;
        letter-spacing: .13em;
        text-transform: uppercase;
        line-height: 1.6;
        padding: .2rem 0 .25rem;
        margin: 0 0 .45rem;
        overflow: visible;
      }

      .tf-page-title {
        color: var(--tf-ink);
        font-size: 2rem;
        line-height: 1.12;
        font-weight: 780;
        letter-spacing: -.045em;
        margin: 0;
      }

      .tf-page-subtitle {
        color: var(--tf-muted);
        margin: .4rem 0 1.2rem;
        font-size: .94rem;
      }

      .tf-section-label {
        color: var(--tf-muted);
        font-size: .72rem;
        font-weight: 750;
        letter-spacing: .11em;
        text-transform: uppercase;
        margin: .2rem 0 .45rem;
      }

      @media (max-width: 720px) {
        .block-container {
          padding: 3rem .8rem 1.2rem;
        }

        .tf-page-title {
          font-size: 1.65rem;
        }
      }
    </style>
    """,
    unsafe_allow_html=True,
)

st.sidebar.markdown(
    '<div class="tf-brand">'
    '<span class="tf-brand-mark">TF</span>'
    '<span class="tf-brand-name">TrafficFlow</span>'
    '<div class="tf-brand-sub">Mobility intelligence</div>'
    '</div>',
    unsafe_allow_html=True,
)


@st.cache_resource(show_spinner="Connecting to the analytics engine...")
def get_spark_session():
    """Return the shared Spark session for this Streamlit process."""
    return data_access.create_spark_session("TrafficFlow-Dashboard")


pages = [
    st.Page(
        lambda: dashboard.render(get_spark_session()),
        title="Dashboard",
        icon=":material/dashboard:",
        url_path="",
        default=True,
    ),
    st.Page(
        lambda: analytics.render(get_spark_session()),
        title="Analytics",
        icon=":material/insights:",
        url_path="analytics",
    ),
    st.Page(
        lambda: datasets.render(get_spark_session()),
        title="Datasets",
        icon=":material/database:",
        url_path="datasets",
    ),
    st.Page(
        lambda: download.render(get_spark_session()),
        title="Download",
        icon=":material/download:",
        url_path="download",
    ),
    st.Page(
        upload.render,
        title="Upload",
        icon=":material/upload_file:",
        url_path="upload",
    ),
]

st.navigation(pages).run()
