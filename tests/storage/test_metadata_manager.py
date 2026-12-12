
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.storage.metadata_manager import (
    MetadataManagerError,
    _calculate_sha256,
    generate_metadata_catalog,
    generate_product_metadata,
    load_metadata_catalog,
)


def create_parquet_file(path, rows=3):
    """Create a small Parquet file for testing."""
    path.parent.mkdir(parents=True, exist_ok=True)

    table = pa.table(
        {
            "id": list(range(1, rows + 1)),
            "volume": [100, 200, 300][:rows],
        }
    )

    pq.write_table(table, path)
    return path


def make_product(path, name="test_product"):
    """Create a sample registered product."""
    return {
        "name": name,
        "version": "1.0",
        "layer": "gold",
        "format": "parquet",
        "description": "Test product",
        "data_path": str(path),
    }


class TestCalculateSHA256:

    def test_calculates_correct_checksum(self, tmp_path):
        file_path = tmp_path / "sample.txt"
        content = b"TrafficFlow metadata test"
        file_path.write_bytes(content)

        expected = hashlib.sha256(content).hexdigest()

        assert _calculate_sha256(file_path) == expected

    def test_rejects_invalid_chunk_size(self, tmp_path):
        file_path = tmp_path / "sample.txt"
        file_path.write_text("test")

        with pytest.raises(ValueError, match="chunk_size"):
            _calculate_sha256(file_path, chunk_size=0)


class TestGenerateProductMetadata:

    def test_generates_metadata_successfully(self, tmp_path):
        path = create_parquet_file(
            tmp_path / "product.parquet"
        )

        metadata = generate_product_metadata(
            make_product(path),
            hdfs_path="/trafficflow/gold/product.parquet",
        )

        assert metadata["product_name"] == "test_product"
        assert metadata["version"] == "1.0"
        assert metadata["layer"] == "gold"
        assert metadata["format"] == "parquet"
        assert metadata["status"] == "available"

        assert metadata["file"]["row_count"] == 3
        assert metadata["file"]["column_count"] == 2
        assert metadata["file"]["file_size_bytes"] == path.stat().st_size

        assert len(metadata["file"]["sha256"]) == 64

        assert metadata["storage"]["hdfs_path"] == (
            "/trafficflow/gold/product.parquet"
        )

        assert len(metadata["schema"]["columns"]) == 2
        assert metadata["schema"]["columns"][0]["name"] == "id"
        assert "generated_at" in metadata

    def test_generates_correct_checksum(self, tmp_path):
        path = create_parquet_file(
            tmp_path / "product.parquet"
        )

        metadata = generate_product_metadata(
            make_product(path)
        )

        expected = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

        assert metadata["file"]["sha256"] == expected

    def test_missing_product_name(self):
        with pytest.raises(
            MetadataManagerError,
            match="no name",
        ):
            generate_product_metadata(
                {"data_path": "sample.parquet"}
            )

    def test_missing_data_path(self):
        with pytest.raises(
            MetadataManagerError,
            match="no configured data path",
        ):
            generate_product_metadata(
                {"name": "test_product"}
            )

    def test_missing_product_file(self, tmp_path):
        path = tmp_path / "missing.parquet"

        with pytest.raises(
            MetadataManagerError,
            match="does not exist",
        ):
            generate_product_metadata(
                make_product(path)
            )

    def test_product_path_is_directory(self, tmp_path):
        directory = tmp_path / "product.parquet"
        directory.mkdir()

        with pytest.raises(
            MetadataManagerError,
            match="not a file",
        ):
            generate_product_metadata(
                make_product(directory)
            )

    def test_rejects_unsupported_format(self, tmp_path):
        path = tmp_path / "product.csv"
        path.write_text("id,volume\n1,100\n")

        product = make_product(path)
        product["format"] = "csv"

        with pytest.raises(
            MetadataManagerError,
            match="Unsupported product format",
        ):
            generate_product_metadata(product)

    def test_rejects_invalid_parquet_file(self, tmp_path):
        path = tmp_path / "invalid.parquet"
        path.write_text("not a parquet file")

        with pytest.raises(
            MetadataManagerError,
            match="Unable to generate metadata",
        ):
            generate_product_metadata(
                make_product(path)
            )

    def test_rejects_empty_parquet_product(self, tmp_path):
        path = tmp_path / "empty.parquet"

        table = pa.table(
            {
                "id": pa.array([], type=pa.int64()),
            }
        )

        pq.write_table(table, path)

        with pytest.raises(
            MetadataManagerError,
            match="no data rows",
        ):
            generate_product_metadata(
                make_product(path)
            )


class TestGenerateMetadataCatalog:

    def test_generates_catalog_successfully(
        self,
        tmp_path,
        monkeypatch,
    ):
        from src.storage import metadata_manager

        path = create_parquet_file(
            tmp_path / "product.parquet"
        )

        product = make_product(path)

        monkeypatch.setattr(
            metadata_manager,
            "load_product_registry",
            lambda **kwargs: {"products": {}},
        )

        monkeypatch.setattr(
            metadata_manager,
            "get_enabled_products",
            lambda registry: [product],
        )

        output = tmp_path / "reports" / "catalog.json"

        catalog = generate_metadata_catalog(
            output_path=output
        )

        assert catalog["overall_status"] == "passed"
        assert catalog["total_products"] == 1
        assert catalog["successful_products"] == 1
        assert catalog["failed_products"] == 0

        assert output.is_file()

        saved_catalog = json.loads(
            output.read_text(encoding="utf-8")
        )

        assert saved_catalog["products"]["test_product"][
            "status"
        ] == "available"

    def test_records_failed_product(
        self,
        tmp_path,
        monkeypatch,
    ):
        from src.storage import metadata_manager

        product = make_product(
            tmp_path / "missing.parquet"
        )

        monkeypatch.setattr(
            metadata_manager,
            "load_product_registry",
            lambda **kwargs: {"products": {}},
        )

        monkeypatch.setattr(
            metadata_manager,
            "get_enabled_products",
            lambda registry: [product],
        )

        output = tmp_path / "catalog.json"

        catalog = generate_metadata_catalog(
            output_path=output
        )

        assert catalog["overall_status"] == "failed"
        assert catalog["total_products"] == 1
        assert catalog["successful_products"] == 0
        assert catalog["failed_products"] == 1

        assert (
            catalog["products"]["test_product"]["status"]
            == "failed"
        )

        assert "error" in catalog["products"]["test_product"]

    def test_passes_hdfs_paths_to_product_metadata(
        self,
        tmp_path,
        monkeypatch,
    ):
        from src.storage import metadata_manager

        path = create_parquet_file(
            tmp_path / "product.parquet"
        )

        product = make_product(path)

        monkeypatch.setattr(
            metadata_manager,
            "load_product_registry",
            lambda **kwargs: {"products": {}},
        )

        monkeypatch.setattr(
            metadata_manager,
            "get_enabled_products",
            lambda registry: [product],
        )

        catalog = generate_metadata_catalog(
            output_path=tmp_path / "catalog.json",
            hdfs_paths={
                "test_product": "/trafficflow/test_product.parquet"
            },
        )

        assert (
            catalog["products"]["test_product"]["storage"]["hdfs_path"]
            == "/trafficflow/test_product.parquet"
        )

    def test_wraps_registry_loading_errors(
        self,
        tmp_path,
        monkeypatch,
    ):
        from src.storage import metadata_manager
        from src.products.product_registry import ProductRegistryError

        def raise_registry_error(**kwargs):
            raise ProductRegistryError("Registry unavailable")

        monkeypatch.setattr(
            metadata_manager,
            "load_product_registry",
            raise_registry_error,
        )

        with pytest.raises(
            MetadataManagerError,
            match="Unable to load registered products",
        ):
            generate_metadata_catalog(
                output_path=tmp_path / "catalog.json"
            )


class TestLoadMetadataCatalog:

    def test_loads_valid_catalog(self, tmp_path):
        path = tmp_path / "catalog.json"

        expected = {
            "project": "TrafficFlow",
            "products": {},
            "overall_status": "passed",
        }

        path.write_text(
            json.dumps(expected),
            encoding="utf-8",
        )

        result = load_metadata_catalog(path)

        assert result == expected

    def test_rejects_missing_catalog(self, tmp_path):
        path = tmp_path / "missing.json"

        with pytest.raises(
            MetadataManagerError,
            match="not found",
        ):
            load_metadata_catalog(path)

    def test_rejects_invalid_json(self, tmp_path):
        path = tmp_path / "invalid.json"
        path.write_text("{invalid json")

        with pytest.raises(
            MetadataManagerError,
            match="Unable to load metadata catalog",
        ):
            load_metadata_catalog(path)

    def test_rejects_non_object_json(self, tmp_path):
        path = tmp_path / "catalog.json"
        path.write_text("[]")

        with pytest.raises(
            MetadataManagerError,
            match="JSON object",
        ):
            load_metadata_catalog(path)

    def test_rejects_missing_products_mapping(self, tmp_path):
        path = tmp_path / "catalog.json"
        path.write_text(
            json.dumps({"project": "TrafficFlow"})
        )

        with pytest.raises(
            MetadataManagerError,
            match="products mapping",
        ):
            load_metadata_catalog(path)
