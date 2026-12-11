
"""Unit tests for the storage manager."""

from pathlib import Path
from unittest.mock import Mock

import pytest

from src.storage.storage_manager import StorageManager


@pytest.fixture
def hdfs_client():
    return Mock()


@pytest.fixture
def storage_manager(tmp_path, hdfs_client):
    return StorageManager(
        local_storage_dir=tmp_path / "storage",
        hdfs_client=hdfs_client,
    )


def test_initializes_local_storage_directory(tmp_path, hdfs_client):
    storage_dir = tmp_path / "storage"

    StorageManager(
        local_storage_dir=storage_dir,
        hdfs_client=hdfs_client,
    )

    assert storage_dir.exists()
    assert storage_dir.is_dir()


def test_upload_file_delegates_to_hdfs(storage_manager, hdfs_client):
    hdfs_client.upload_file.return_value = True

    result = storage_manager.upload_file(
        "sample.parquet",
        "/trafficflow/sample.parquet",
        overwrite=False,
    )

    assert result is True
    hdfs_client.upload_file.assert_called_once_with(
        local_path="sample.parquet",
        hdfs_path="/trafficflow/sample.parquet",
        overwrite=False,
    )


def test_download_file_uses_local_storage_directory(
    storage_manager, hdfs_client, tmp_path
):
    expected_path = tmp_path / "storage" / "sample.parquet"
    hdfs_client.download_file.return_value = expected_path

    result = storage_manager.download_file(
        "/trafficflow/sample.parquet",
        "sample.parquet",
    )

    assert result == expected_path
    hdfs_client.download_file.assert_called_once_with(
        hdfs_path="/trafficflow/sample.parquet",
        local_path=expected_path,
    )


def test_download_file_preserves_absolute_path(
    storage_manager, hdfs_client, tmp_path
):
    destination = tmp_path / "custom" / "sample.parquet"
    hdfs_client.download_file.return_value = destination

    result = storage_manager.download_file(
        "/trafficflow/sample.parquet",
        destination,
    )

    assert result == destination
    hdfs_client.download_file.assert_called_once_with(
        hdfs_path="/trafficflow/sample.parquet",
        local_path=destination,
    )


def test_create_directory_delegates_to_hdfs(
    storage_manager, hdfs_client
):
    hdfs_client.create_directory.return_value = True

    result = storage_manager.create_directory("/trafficflow/test")

    assert result is True
    hdfs_client.create_directory.assert_called_once_with(
        "/trafficflow/test"
    )


def test_list_directory_delegates_to_hdfs(
    storage_manager, hdfs_client
):
    expected = [
        {"pathSuffix": "traffic.parquet", "length": 1024}
    ]
    hdfs_client.list_directory.return_value = expected

    result = storage_manager.list_directory("/trafficflow")

    assert result == expected
    hdfs_client.list_directory.assert_called_once_with("/trafficflow")


def test_exists_delegates_to_hdfs(storage_manager, hdfs_client):
    hdfs_client.exists.return_value = True

    result = storage_manager.exists("/trafficflow/sample.parquet")

    assert result is True
    hdfs_client.exists.assert_called_once_with(
        "/trafficflow/sample.parquet"
    )


def test_delete_delegates_to_hdfs(storage_manager, hdfs_client):
    hdfs_client.delete.return_value = True

    result = storage_manager.delete(
        "/trafficflow/sample.parquet",
        recursive=True,
    )

    assert result is True
    hdfs_client.delete.assert_called_once_with(
        hdfs_path="/trafficflow/sample.parquet",
        recursive=True,
    )


def test_close_does_not_close_injected_client(storage_manager, hdfs_client):
    storage_manager.close()

    hdfs_client.close.assert_not_called()


def test_context_manager_does_not_close_injected_client(
    tmp_path, hdfs_client
):
    with StorageManager(
        local_storage_dir=tmp_path / "storage",
        hdfs_client=hdfs_client,
    ):
        pass

    hdfs_client.close.assert_not_called()


def test_manager_closes_client_it_owns(monkeypatch, tmp_path):
    mock_client = Mock()

    monkeypatch.setattr(
        "src.storage.storage_manager.HDFSClient",
        lambda: mock_client,
    )

    with StorageManager(local_storage_dir=tmp_path / "storage"):
        pass

    mock_client.close.assert_called_once()
