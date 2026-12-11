
"""Storage management interface for local and HDFS storage."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.storage.hdfs_client import HDFSClient


class StorageManager:
    """Coordinate file operations between local storage and HDFS."""

    def __init__(
        self,
        local_storage_dir: str | Path = "data/processed",
        hdfs_client: HDFSClient | None = None,
    ) -> None:
        self.local_storage_dir = Path(local_storage_dir)
        self.local_storage_dir.mkdir(parents=True, exist_ok=True)

        self.hdfs = hdfs_client or HDFSClient()
        self._owns_client = hdfs_client is None

    def upload_file(
        self,
        local_path: str | Path,
        hdfs_path: str,
        overwrite: bool = True,
    ) -> bool:
        """Upload a local file to HDFS."""
        return self.hdfs.upload_file(
            local_path=local_path,
            hdfs_path=hdfs_path,
            overwrite=overwrite,
        )

    def download_file(
        self,
        hdfs_path: str,
        local_path: str | Path,
    ) -> Path:
        """Download an HDFS file to local storage."""
        destination = Path(local_path)

        if not destination.is_absolute():
            destination = self.local_storage_dir / destination

        return self.hdfs.download_file(
            hdfs_path=hdfs_path,
            local_path=destination,
        )

    def create_directory(self, hdfs_path: str) -> bool:
        """Create an HDFS directory."""
        return self.hdfs.create_directory(hdfs_path)

    def list_directory(self, hdfs_path: str) -> list[dict[str, Any]]:
        """List the contents of an HDFS directory."""
        return self.hdfs.list_directory(hdfs_path)

    def exists(self, hdfs_path: str) -> bool:
        """Check whether an HDFS path exists."""
        return self.hdfs.exists(hdfs_path)

    def delete(
        self,
        hdfs_path: str,
        recursive: bool = False,
    ) -> bool:
        """Delete an HDFS file or directory."""
        return self.hdfs.delete(
            hdfs_path=hdfs_path,
            recursive=recursive,
        )

    def close(self) -> None:
        """Close the HDFS client if this manager created it."""
        if self._owns_client:
            self.hdfs.close()

    def __enter__(self) -> StorageManager:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
