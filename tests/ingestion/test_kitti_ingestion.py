from pathlib import Path

import pyarrow.parquet as pq
import pytest
from PIL import Image

from src.ingestion.kitti_ingestion import build_kitti_manifest


ANNOTATION = (
    "Pedestrian 0.00 0 -0.20 "
    "712.40 143.00 810.73 307.92 "
    "1.89 0.48 1.20 1.84 1.47 8.41 0.01"
)

DONTCARE_ANNOTATION = (
    "DontCare -1 -1 -10 "
    "0.00 0.00 50.00 50.00 "
    "-1 -1 -1 -1000 -1000 -1000 -10"
)


def create_sample_kitti(tmp_path: Path):
    """Create a small synthetic KITTI dataset."""

    image_dir = tmp_path / "image_2"
    label_dir = tmp_path / "label_2"

    image_dir.mkdir()
    label_dir.mkdir()

    Image.new("RGB", (1242, 375)).save(
        image_dir / "000000.png"
    )

    Image.new("RGB", (1242, 375)).save(
        image_dir / "000001.png"
    )

    (label_dir / "000000.txt").write_text(
        ANNOTATION + "\n" + DONTCARE_ANNOTATION + "\n",
        encoding="utf-8",
    )

    (label_dir / "000001.txt").write_text(
        "",
        encoding="utf-8",
    )

    return image_dir, label_dir


def test_build_kitti_manifest(tmp_path):
    image_dir, label_dir = create_sample_kitti(tmp_path)
    output_path = tmp_path / "gold" / "manifest.parquet"

    summary = build_kitti_manifest(
        image_dir,
        label_dir,
        output_path,
    )

    table = pq.read_table(output_path)
    result = table.to_pylist()

    assert summary["image_count"] == 2
    assert summary["annotation_count"] == 2
    assert summary["output_rows"] == 2

    assert output_path.exists()
    assert len(result) == 2

    first_image = result[0]

    assert first_image["image_id"] == "000000"
    assert first_image["image_width"] == 1242
    assert first_image["image_height"] == 375
    assert first_image["image_format"] == "PNG"
    assert first_image["color_mode"] == "RGB"

    assert first_image["annotation_count"] == 2
    assert len(first_image["annotations"]) == 2

    assert first_image["annotations"][0]["class_name"] == "Pedestrian"
    assert first_image["annotations"][1]["class_name"] == "DontCare"

    assert result[1]["annotation_count"] == 0
    assert result[1]["annotations"] == []


def test_missing_label_raises_error(tmp_path):
    image_dir = tmp_path / "image_2"
    label_dir = tmp_path / "label_2"

    image_dir.mkdir()
    label_dir.mkdir()

    Image.new("RGB", (100, 100)).save(
        image_dir / "000000.png"
    )

    with pytest.raises(
        ValueError,
        match="image-label mismatch",
    ):
        build_kitti_manifest(
            image_dir,
            label_dir,
            tmp_path / "output.parquet",
        )


def test_missing_image_raises_error(tmp_path):
    image_dir = tmp_path / "image_2"
    label_dir = tmp_path / "label_2"

    image_dir.mkdir()
    label_dir.mkdir()

    (label_dir / "000000.txt").write_text(
        ANNOTATION,
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="No PNG images found",
    ):
        build_kitti_manifest(
            image_dir,
            label_dir,
            tmp_path / "output.parquet",
        )


def test_invalid_annotation_field_count_raises_error(tmp_path):
    image_dir = tmp_path / "image_2"
    label_dir = tmp_path / "label_2"

    image_dir.mkdir()
    label_dir.mkdir()

    Image.new("RGB", (100, 100)).save(
        image_dir / "000000.png"
    )

    (label_dir / "000000.txt").write_text(
        "Pedestrian 0.00 0",
        encoding="utf-8",
    )

    with pytest.raises(
        ValueError,
        match="expected 15 fields",
    ):
        build_kitti_manifest(
            image_dir,
            label_dir,
            tmp_path / "output.parquet",
        )


def test_missing_directory_raises_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        build_kitti_manifest(
            tmp_path / "missing_images",
            tmp_path / "missing_labels",
            tmp_path / "output.parquet",
        )
