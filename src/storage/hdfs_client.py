
"""WebHDFS client for the TrafficFlow storage layer."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

import requests


class HDFSClientError(Exception):
    """Raised when an HDFS operation fails."""

    def __init__(
        self,
        message: str,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code


class HDFSClient:
    """A configurable WebHDFS client supporting Windows and Docker environments."""

    def __init__(
        self,
        namenode_url: str = "http://localhost:9870",
        username: str = "hadoop",
        datanode_host: str = "localhost",
        timeout: int = 30,
        session: requests.Session | None = None,
    ) -> None:
        self.namenode_url = namenode_url.rstrip("/")
        self.username = username
        self.datanode_host = datanode_host
        self.timeout = timeout
        self.session = session or requests.Session()

    @staticmethod
    def _normalize_path(hdfs_path: str) -> str:
        """Normalize and URL-encode an HDFS path."""
        if not hdfs_path or not hdfs_path.strip():
            raise ValueError("HDFS path cannot be empty.")

        normalized = "/" + hdfs_path.strip().strip("/")
        return quote(normalized, safe="/")

    def _build_url(self, hdfs_path: str) -> str:
        """Build a NameNode WebHDFS endpoint URL."""
        path = self._normalize_path(hdfs_path)
        return f"{self.namenode_url}/webhdfs/v1{path}"

    def _adjust_redirect_url(self, location: str) -> str:
        """Rewrite the Docker DataNode hostname for Windows access."""
        parts = urlsplit(location)

        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        query["user.name"] = self.username

        netloc = parts.netloc

        if parts.hostname:
            port = f":{parts.port}" if parts.port else ""
            netloc = f"{self.datanode_host}{port}"

        return urlunsplit(
            (
                parts.scheme,
                netloc,
                parts.path,
                urlencode(query),
                parts.fragment,
            )
        )

    def _request(
        self,
        method: str,
        hdfs_path: str,
        operation: str,
        *,
        params: dict[str, Any] | None = None,
        data: Any = None,
        stream: bool = False,
    ) -> requests.Response:
        """Send a WebHDFS request and handle NameNode redirects."""
        request_params = dict(params or {})
        request_params["op"] = operation
        request_params["user.name"] = self.username

        url = self._build_url(hdfs_path)

        try:
            response = self.session.request(
                method=method,
                url=url,
                params=request_params,
                data=data,
                timeout=self.timeout,
                allow_redirects=False,
                stream=stream,
            )

            if response.status_code in (307, 308):
                location = response.headers.get("Location")

                if not location:
                    response.close()
                    raise HDFSClientError(
                        "NameNode returned a redirect without a Location header."
                    )

                datanode_url = self._adjust_redirect_url(location)

                response.close()

                # Rewind upload streams before sending them to the DataNode.
                if data is not None and hasattr(data, "seek"):
                    data.seek(0)

                response = self.session.request(
                    method=method,
                    url=datanode_url,
                    data=data,
                    timeout=self.timeout,
                    allow_redirects=True,
                    stream=stream,
                )

            if not response.ok:
                status_code = response.status_code
                details = response.text[:500]
                response.close()

                raise HDFSClientError(
                    f"WebHDFS operation '{operation}' failed for "
                    f"'{hdfs_path}' (HTTP {status_code}): {details}",
                    status_code=status_code,
                )

            return response

        except requests.RequestException as exc:
            raise HDFSClientError(
                f"WebHDFS operation '{operation}' failed for "
                f"'{hdfs_path}': {exc}"
            ) from exc

    @staticmethod
    def _json(response: requests.Response) -> dict[str, Any]:
        """Parse a WebHDFS JSON response."""
        try:
            return response.json()
        except (ValueError, json.JSONDecodeError) as exc:
            raise HDFSClientError(
                "WebHDFS returned an invalid JSON response."
            ) from exc

    def create_directory(self, hdfs_path: str) -> bool:
        """Create an HDFS directory and its missing parent directories."""
        response = self._request("PUT", hdfs_path, "MKDIRS")

        try:
            result = self._json(response)
            return result.get("boolean") is True
        finally:
            response.close()

    def upload_file(
        self,
        local_path: str | Path,
        hdfs_path: str,
        overwrite: bool = True,
    ) -> bool:
        """Upload a local file to HDFS."""
        local_file = Path(local_path)

        if not local_file.is_file():
            raise FileNotFoundError(
                f"Local file does not exist: {local_file}"
            )

        with local_file.open("rb") as source:
            response = self._request(
                "PUT",
                hdfs_path,
                "CREATE",
                params={
                    "overwrite": str(overwrite).lower(),
                    "createparent": "true",
                },
                data=source,
            )

        response.close()
        return True

    def download_file(
        self,
        hdfs_path: str,
        local_path: str | Path,
    ) -> Path:
        """Download an HDFS file to the local filesystem."""
        destination = Path(local_path)
        destination.parent.mkdir(parents=True, exist_ok=True)

        response = self._request(
            "GET",
            hdfs_path,
            "OPEN",
            stream=True,
        )

        try:
            with destination.open("wb") as output:
                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if chunk:
                        output.write(chunk)
        finally:
            response.close()

        return destination

    def list_directory(self, hdfs_path: str) -> list[dict[str, Any]]:
        """List the files and directories at an HDFS path."""
        response = self._request("GET", hdfs_path, "LISTSTATUS")

        try:
            result = self._json(response)
            return result.get("FileStatuses", {}).get("FileStatus", [])
        finally:
            response.close()

    def exists(self, hdfs_path: str) -> bool:
        """Check whether an HDFS path exists."""
        try:
            response = self._request(
                "GET",
                hdfs_path,
                "GETFILESTATUS",
            )
            response.close()
            return True

        except HDFSClientError as exc:
            if exc.status_code == 404:
                return False
            raise

    def delete(
        self,
        hdfs_path: str,
        recursive: bool = False,
    ) -> bool:
        """Delete an HDFS file or directory."""
        response = self._request(
            "DELETE",
            hdfs_path,
            "DELETE",
            params={"recursive": str(recursive).lower()},
        )

        try:
            result = self._json(response)
            return result.get("boolean") is True
        finally:
            response.close()

    def close(self) -> None:
        """Close the underlying HTTP session."""
        self.session.close()

    def __enter__(self) -> HDFSClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
