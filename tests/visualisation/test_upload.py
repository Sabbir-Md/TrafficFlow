import importlib
import io
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


@pytest.fixture
def upload_module(monkeypatch):
    streamlit = ModuleType("streamlit")
    streamlit.__getattr__ = lambda _name: MagicMock()
    monkeypatch.setitem(sys.modules, "streamlit", streamlit)

    module_name = "src.visualisation.pages.upload"
    sys.modules.pop(module_name, None)
    module = importlib.import_module(module_name)
    yield module
    sys.modules.pop(module_name, None)


def _parquet_bytes(frame: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(frame), buffer)
    return buffer.getvalue()


def test_valid_csv_schema_and_preview_is_bounded(upload_module):
    content = "value,label\n" + "".join(
        f"{index},row-{index}\n" for index in range(150)
    )

    result = upload_module.validate_upload("sample.csv", content.encode())

    assert result["filename"] == "sample.csv"
    assert result["size_bytes"] == len(content.encode())
    assert len(result["schema"]) == 2
    assert len(result["preview"]) == 100
    assert result["preview_truncated"] is True


def test_valid_parquet_schema_and_preview_is_bounded(upload_module):
    frame = pd.DataFrame({"value": range(150), "label": ["x"] * 150})

    result = upload_module.validate_upload("sample.parquet", _parquet_bytes(frame))

    assert [column["Column"] for column in result["schema"]] == [
        "value", "label"
    ]
    assert len(result["preview"]) == 100
    assert result["preview_truncated"] is True


def test_small_file_preview_is_not_marked_truncated(upload_module):
    result = upload_module.validate_upload("small.csv", b"a,b\n1,2\n")

    assert len(result["preview"]) == 1
    assert result["preview_truncated"] is False


@pytest.mark.parametrize(
    ("filename", "content", "message"),
    [
        ("empty.csv", b"", "empty"),
        ("unsupported.json", b"{}", "Unsupported"),
        ("broken.csv", b'"unterminated', "Unable to read"),
        ("header-only.csv", b"a,b\n", "no data rows"),
        ("broken.parquet", b"not parquet", "Unable to read"),
    ],
)
def test_rejects_invalid_uploads(upload_module, filename, content, message):
    with pytest.raises(upload_module.UploadValidationError, match=message):
        upload_module.validate_upload(filename, content)


def test_rejects_upload_above_page_size_limit(upload_module):
    content = b"x" * (upload_module.MAX_UPLOAD_BYTES + 1)

    with pytest.raises(upload_module.UploadValidationError, match="25 MiB"):
        upload_module.validate_upload("large.csv", content)


def test_rejects_filename_without_safe_basename(upload_module):
    with pytest.raises(upload_module.UploadValidationError, match="filename"):
        upload_module.validate_upload("...", b"a\n1\n")


def test_sanitizes_filename(upload_module):
    assert upload_module._safe_filename(r"C:\data\my file.csv") == "my_file.csv"


def test_upload_uses_unique_destination_and_never_overwrites(
    upload_module, monkeypatch, tmp_path
):
    client = MagicMock()
    client.exists.return_value = False
    client.create_directory.return_value = True
    uploaded_content = {}

    def capture_upload(**kwargs):
        uploaded_content["bytes"] = Path(kwargs["local_path"]).read_bytes()
        uploaded_content["kwargs"] = kwargs
        return True

    client.upload_file.side_effect = capture_upload
    monkeypatch.setattr(upload_module, "HDFSClient", lambda **_kwargs: client)
    monkeypatch.setattr(upload_module.uuid, "uuid4", lambda: SimpleNamespace(hex="abc123"))

    destination = upload_module.upload_to_hdfs(b"a,b\n1,2\n", "my file.csv")

    assert destination == "/trafficflow/staging/uploads/abc123/my_file.csv"
    client.create_directory.assert_called_once_with(
        "/trafficflow/staging/uploads/abc123"
    )
    assert uploaded_content["bytes"] == b"a,b\n1,2\n"
    assert uploaded_content["kwargs"]["hdfs_path"] == destination
    assert uploaded_content["kwargs"]["overwrite"] is False
    client.close.assert_called_once()


def test_collision_stops_before_upload(upload_module, monkeypatch):
    client = MagicMock()
    client.exists.side_effect = [True]
    monkeypatch.setattr(upload_module, "HDFSClient", lambda **_kwargs: client)
    monkeypatch.setattr(upload_module.uuid, "uuid4", lambda: SimpleNamespace(hex="exists"))

    with pytest.raises(FileExistsError, match="already exists"):
        upload_module.upload_to_hdfs(b"a\n1\n", "sample.csv")

    client.create_directory.assert_not_called()
    client.upload_file.assert_not_called()
    client.close.assert_called_once()


def test_upload_error_is_not_retried(upload_module, monkeypatch):
    client = MagicMock()
    client.exists.return_value = False
    client.create_directory.return_value = True
    client.upload_file.side_effect = RuntimeError("WebHDFS unavailable")
    monkeypatch.setattr(upload_module, "HDFSClient", lambda **_kwargs: client)

    with pytest.raises(RuntimeError, match="WebHDFS unavailable"):
        upload_module.upload_to_hdfs(b"a\n1\n", "sample.csv")

    client.upload_file.assert_called_once()
    client.close.assert_called_once()


def test_render_requires_explicit_checkbox_before_upload(upload_module, monkeypatch):
    client_factory = MagicMock()
    monkeypatch.setattr(upload_module, "HDFSClient", client_factory)
    uploaded = SimpleNamespace(name="sample.csv", getvalue=lambda: b"a\n1\n")
    monkeypatch.setattr(upload_module.st, "file_uploader", lambda *args, **kwargs: uploaded)
    monkeypatch.setattr(upload_module.st, "checkbox", lambda *args, **kwargs: False)
    button_calls = []
    monkeypatch.setattr(
        upload_module.st,
        "button",
        lambda *args, **kwargs: button_calls.append(kwargs) or False,
    )
    monkeypatch.setattr(upload_module.st, "session_state", {})
    monkeypatch.setattr(
        upload_module.st,
        "columns",
        lambda _spec: (MagicMock(), MagicMock()),
    )

    upload_module.render()

    client_factory.assert_not_called()
    assert button_calls[0]["disabled"] is True


def test_confirmed_upload_displays_destination(upload_module, monkeypatch):
    uploaded = SimpleNamespace(name="sample.csv", getvalue=lambda: b"a\n1\n")
    monkeypatch.setattr(upload_module.st, "file_uploader", lambda *args, **kwargs: uploaded)
    monkeypatch.setattr(upload_module.st, "checkbox", lambda *args, **kwargs: True)
    monkeypatch.setattr(upload_module.st, "button", lambda *args, **kwargs: True)
    monkeypatch.setattr(upload_module.st, "session_state", {})
    monkeypatch.setattr(upload_module.st, "columns", lambda _spec: (MagicMock(), MagicMock()))
    monkeypatch.setattr(
        upload_module,
        "upload_to_hdfs",
        lambda content, filename: "/trafficflow/staging/uploads/id/sample.csv",
    )
    code = MagicMock()
    monkeypatch.setattr(upload_module.st, "code", code)

    upload_module.render()

    code.assert_called_once_with(
        "/trafficflow/staging/uploads/id/sample.csv",
        language="text",
    )


def test_confirmed_upload_reports_hdfs_error(upload_module, monkeypatch):
    uploaded = SimpleNamespace(name="sample.csv", getvalue=lambda: b"a\n1\n")
    monkeypatch.setattr(upload_module.st, "file_uploader", lambda *args, **kwargs: uploaded)
    monkeypatch.setattr(upload_module.st, "checkbox", lambda *args, **kwargs: True)
    monkeypatch.setattr(upload_module.st, "button", lambda *args, **kwargs: True)
    monkeypatch.setattr(upload_module.st, "session_state", {})
    monkeypatch.setattr(upload_module.st, "columns", lambda _spec: (MagicMock(), MagicMock()))
    monkeypatch.setattr(
        upload_module,
        "upload_to_hdfs",
        MagicMock(side_effect=RuntimeError("WebHDFS unavailable")),
    )
    error = MagicMock()
    monkeypatch.setattr(upload_module.st, "error", error)

    upload_module.render()

    assert "Upload failed" in error.call_args.args[0]
    assert "WebHDFS unavailable" in error.call_args.args[0]


def test_config_sets_25_mib_streamlit_upload_limit():
    config = Path(".streamlit/config.toml").read_text(encoding="utf-8")

    assert "[server]" in config
    assert "maxUploadSize = 25" in config
