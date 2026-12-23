"""Validated CSV and Parquet uploads to an isolated HDFS staging area."""

from __future__ import annotations

import hashlib
import io
import re
import tempfile
import uuid
from pathlib import Path, PurePosixPath

import pandas as pd
import pyarrow.parquet as pq
import streamlit as st

from src.storage.hdfs_client import HDFSClient
from src.visualisation import data_access


MAX_UPLOAD_BYTES = 25 * 1024 * 1024
MAX_PREVIEW_ROWS = 100
HDFS_STAGING_DIRECTORY = "/trafficflow/staging/uploads"


class UploadValidationError(ValueError):
    """Raised when an uploaded file is not safe to stage."""


def _safe_filename(filename: str) -> str:
    """Return a plain filename containing only safe ASCII characters."""
    basename = PurePosixPath(filename.replace("\\", "/")).name
    sanitized = re.sub(r"[^A-Za-z0-9._-]+", "_", basename).strip("._")

    if not sanitized or sanitized in {".", ".."}:
        raise UploadValidationError("The uploaded filename is invalid.")

    return sanitized


def validate_upload(filename: str, content: bytes) -> dict:
    """Validate a bounded upload and return its schema and preview."""
    safe_name = _safe_filename(filename)
    size_bytes = len(content)

    if size_bytes == 0:
        raise UploadValidationError("The uploaded file is empty.")
    if size_bytes > MAX_UPLOAD_BYTES:
        raise UploadValidationError(
            f"File exceeds the 25 MiB upload limit ({size_bytes:,} bytes)."
        )

    extension = Path(safe_name).suffix.lower()
    if extension not in {".csv", ".parquet"}:
        raise UploadValidationError(
            "Unsupported file type. Choose a CSV or Parquet file."
        )

    try:
        if extension == ".csv":
            preview_frame = None
            row_count = 0
            schema = []
            for frame in pd.read_csv(
                io.BytesIO(content),
                chunksize=10_000,
            ):
                row_count += len(frame)
                if preview_frame is None:
                    schema = [
                        {"Column": column, "Type": str(dtype)}
                        for column, dtype in frame.dtypes.items()
                    ]
                    preview_frame = frame.head(MAX_PREVIEW_ROWS)
            if row_count == 0 or preview_frame is None:
                raise UploadValidationError(
                    "The CSV contains column headers but no data rows."
                )
            truncated = row_count > MAX_PREVIEW_ROWS
        else:
            parquet_file = pq.ParquetFile(io.BytesIO(content))
            metadata = parquet_file.metadata
            if metadata.num_rows == 0 or metadata.num_columns == 0:
                raise UploadValidationError(
                    "The Parquet file contains no data rows or columns."
                )
            schema = [
                {"Column": field.name, "Type": str(field.type)}
                for field in parquet_file.schema_arrow
            ]
            first_batch = next(
                parquet_file.iter_batches(
                    batch_size=MAX_PREVIEW_ROWS + 1,
                    columns=parquet_file.schema_arrow.names,
                ),
                None,
            )
            if first_batch is None or first_batch.num_rows == 0:
                raise UploadValidationError(
                    "The Parquet file contains no readable data rows."
                )
            preview_frame = first_batch.slice(0, MAX_PREVIEW_ROWS).to_pandas()
            truncated = metadata.num_rows > MAX_PREVIEW_ROWS
    except UploadValidationError:
        raise
    except Exception as exc:
        raise UploadValidationError(
            f"Unable to read the uploaded {extension[1:].upper()} file: {exc}"
        ) from exc

    if not schema:
        raise UploadValidationError("The uploaded file has no columns.")

    return {
        "filename": safe_name,
        "size_bytes": size_bytes,
        "schema": schema,
        "preview": preview_frame,
        "preview_truncated": truncated,
        "identity": hashlib.sha256(content).hexdigest(),
    }


def upload_to_hdfs(content: bytes, filename: str) -> str:
    """Write one file to a unique staging directory without overwrite."""
    safe_name = _safe_filename(filename)
    upload_id = uuid.uuid4().hex
    upload_directory = f"{HDFS_STAGING_DIRECTORY}/{upload_id}"
    destination = f"{upload_directory}/{safe_name}"
    client = HDFSClient(
        namenode_url=data_access.HDFS_WEBHDFS_URL,
        datanode_host=data_access.HDFS_DATANODE_HOST,
    )

    try:
        if client.exists(upload_directory) or client.exists(destination):
            raise FileExistsError(
                f"Upload destination already exists: {destination}"
            )
        if not client.create_directory(upload_directory):
            raise RuntimeError(
                f"Could not create HDFS staging directory: {upload_directory}"
            )

        with tempfile.TemporaryDirectory(prefix="trafficflow-upload-") as temp_dir:
            local_path = Path(temp_dir) / safe_name
            local_path.write_bytes(content)
            if not client.upload_file(
                local_path=local_path,
                hdfs_path=destination,
                overwrite=False,
            ):
                raise RuntimeError("HDFS reported that the upload failed.")
    finally:
        client.close()

    return destination


def _format_size(size_bytes: int) -> str:
    if size_bytes < 1024:
        return f"{size_bytes} B"
    return f"{size_bytes / (1024 * 1024):.2f} MiB"


def render() -> None:
    """Validate, preview, and explicitly stage one uploaded file."""
    st.markdown(
        '<div class="tf-eyebrow">DATA INGESTION</div>'
        '<h1 class="tf-page-title">Data Intake</h1>'
        '<p class="tf-page-subtitle">'
        'Review a CSV or Parquet file, then explicitly stage it in HDFS. '
        'Staging never publishes or modifies curated products.'
        '</p>',
        unsafe_allow_html=True,
    )

    with st.container(border=True):
        st.markdown(
            "<div style='text-align:center; padding:24px 12px;'>"
            "<div style='font-size:42px; color:#2563eb;'>&#8679;</div>"
            "<h3 style='margin:12px 0 6px 0;'>"
            "Bring your data into TrafficFlow</h3>"
            "</div>",
            unsafe_allow_html=True,
        )
        st.caption("CSV and Parquet files only · Maximum size 25 MiB")
        uploaded_file = st.file_uploader(
            "Choose a CSV or Parquet file",
            type=["csv", "parquet"],
            max_upload_size=25,
            key="trafficflow-upload-file",
        )

    if uploaded_file is None:
        st.info("Choose a CSV or Parquet file to validate and preview it.")
        return

    try:
        details = validate_upload(uploaded_file.name, uploaded_file.getvalue())
    except UploadValidationError as exc:
        st.error(str(exc))
        return

    st.markdown("### File review")
    st.write(f"**Filename:** {details['filename']}")
    st.write(f"**File size:** {_format_size(details['size_bytes'])}")
    st.markdown("**Schema**")
    st.dataframe(pd.DataFrame(details["schema"]), hide_index=True)
    st.markdown(f"**Preview (up to {MAX_PREVIEW_ROWS} rows)**")
    st.dataframe(details["preview"], use_container_width=True, hide_index=True)
    if details["preview_truncated"]:
        st.caption("Preview is limited to the first 100 rows.")

    st.info(
        "The file will be stored only under "
        f"`{HDFS_STAGING_DIRECTORY}`. This does not publish data or run ETL."
    )
    confirmed = st.checkbox(
        "I confirm that I want to upload this file to the HDFS staging area.",
        key="trafficflow-upload-confirm",
    )
    upload_clicked = st.button(
        "Upload to HDFS staging",
        type="primary",
        disabled=not confirmed,
        key="trafficflow-upload-submit",
    )

    if upload_clicked and confirmed:
        st.session_state.pop("trafficflow-upload-success", None)
        with st.spinner("Uploading file to HDFS staging..."):
            try:
                destination = upload_to_hdfs(
                    uploaded_file.getvalue(),
                    details["filename"],
                )
            except Exception as exc:
                st.error(f"Upload failed; no overwrite was attempted: {exc}")
            else:
                st.session_state["trafficflow-upload-success"] = {
                    "identity": details["identity"],
                    "destination": destination,
                }

    result = st.session_state.get("trafficflow-upload-success")
    if result and result["identity"] == details["identity"]:
        st.success("Upload complete. The file is available at:")
        st.code(result["destination"], language="text")

    st.markdown('<div class="tf-section-label">STAGING WORKFLOW</div>', unsafe_allow_html=True)
    stages = [
        ("01", "Select dataset", "Choose a local CSV or Parquet file."),
        ("02", "Validate and preview", "Inspect its schema and a bounded preview."),
        ("03", "Confirm upload", "Explicitly approve writing to the staging area."),
        ("04", "Stage only", "Keep the uploaded file separate from curated products."),
    ]
    for number, title, description in stages:
        with st.container(border=True):
            col1, col2 = st.columns([1, 8])
            with col1:
                st.markdown(
                    f"<div style='font-size:22px; font-weight:700; "
                    f"color:#2563eb; padding-top:4px;'>{number}</div>",
                    unsafe_allow_html=True,
                )
            with col2:
                st.markdown(f"**{title}**")
                st.caption(description)

    st.caption(
        "TrafficFlow · Uploaded files remain in staging and are not connected "
        "to the processing or publishing pipeline."
    )
