
"""Unit tests for the WebHDFS client."""

from unittest.mock import Mock

import pytest
import requests

from src.storage.hdfs_client import HDFSClient, HDFSClientError



def make_response(status_code=200, json_data=None, headers=None):
    """Create a mock-compatible requests.Response."""
    import json

    response = requests.Response()
    response.status_code = status_code
    response.headers.update(headers or {})

    if json_data is not None:
        response._content = json.dumps(json_data).encode("utf-8")
        response.headers["Content-Type"] = "application/json"
    else:
        response._content = b""

    # Simulate a fully consumed response body.
    response._content_consumed = True

    return response


@pytest.fixture
def session():
    return Mock(spec=requests.Session)


@pytest.fixture
def client(session):
    return HDFSClient(session=session)


def test_normalize_hdfs_path():
    assert HDFSClient._normalize_path("trafficflow/data") == (
        "/trafficflow/data"
    )
    assert HDFSClient._normalize_path("/traffic flow/data") == (
        "/traffic%20flow/data"
    )


def test_normalize_empty_path():
    with pytest.raises(ValueError):
        HDFSClient._normalize_path("")


def test_create_directory(client, session):
    session.request.return_value = make_response(
        json_data={"boolean": True}
    )

    result = client.create_directory("/trafficflow/test")

    assert result is True
    session.request.assert_called_once()

    call = session.request.call_args
    assert call.kwargs["method"] == "PUT"
    assert call.kwargs["params"]["op"] == "MKDIRS"


def test_upload_file_and_close_source(client, session, tmp_path):
    source = tmp_path / "sample.txt"
    source.write_text("TrafficFlow storage test", encoding="utf-8")

    session.request.return_value = make_response(status_code=201)

    result = client.upload_file(source, "/trafficflow/sample.txt")

    assert result is True

    uploaded_stream = session.request.call_args.kwargs["data"]
    assert uploaded_stream.closed is True


def test_upload_file_rewinds_stream_after_redirect(
    client, session, tmp_path
):
    source = tmp_path / "sample.txt"
    source.write_text("TrafficFlow storage test", encoding="utf-8")

    redirect = make_response(
        status_code=307,
        headers={
            "Location": (
                "http://datanode:9864/webhdfs/v1/trafficflow/sample.txt"
                "?op=CREATE"
            )
        },
    )
    uploaded = make_response(status_code=201)

    def request_side_effect(**kwargs):
        if kwargs["url"].startswith("http://localhost:9870"):
            kwargs["data"].read(5)
            return redirect

        assert kwargs["data"].tell() == 0
        return uploaded

    session.request.side_effect = request_side_effect

    assert client.upload_file(source, "/trafficflow/sample.txt") is True
    assert session.request.call_count == 2


def test_exists_returns_true(client, session):
    session.request.return_value = make_response(
        json_data={"FileStatus": {"type": "FILE"}}
    )

    assert client.exists("/trafficflow/sample.txt") is True


def test_exists_returns_false_for_404(client, session):
    session.request.return_value = make_response(
        status_code=404,
        json_data={
            "RemoteException": {
                "exception": "FileNotFoundException",
                "message": "File does not exist",
            }
        },
    )

    assert client.exists("/trafficflow/missing.txt") is False


def test_exists_propagates_non_404_errors(client, session):
    session.request.return_value = make_response(
        status_code=500,
        json_data={"error": "Internal server error"},
    )

    with pytest.raises(HDFSClientError):
        client.exists("/trafficflow/sample.txt")


def test_list_directory(client, session):
    expected_files = [
        {"pathSuffix": "traffic.parquet", "length": 1024},
        {"pathSuffix": "weather.parquet", "length": 2048},
    ]

    session.request.return_value = make_response(
        json_data={
            "FileStatuses": {
                "FileStatus": expected_files
            }
        }
    )

    result = client.list_directory("/trafficflow")

    assert result == expected_files


def test_delete_file(client, session):
    session.request.return_value = make_response(
        json_data={"boolean": True}
    )

    result = client.delete("/trafficflow/sample.txt")

    assert result is True

    call = session.request.call_args
    assert call.kwargs["method"] == "DELETE"
    assert call.kwargs["params"]["op"] == "DELETE"
