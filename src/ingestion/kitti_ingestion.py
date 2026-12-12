"""Build the KITTI road image manifest data product."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from PIL import Image


IMAGE_DIR = Path("data/samples/kitti/training/image_2")
LABEL_DIR = Path("data/samples/kitti/training/label_2")
OUTPUT_PATH = Path(
    "data/processed/gold/road_image_manifest_v1.parquet"
)

ANNOTATION_SCHEMA = pa.struct([
    pa.field("class_name", pa.string(), nullable=False),
    pa.field("truncation", pa.float64(), nullable=False),
    pa.field("occlusion", pa.int32(), nullable=False),
    pa.field("alpha", pa.float64(), nullable=False),
    pa.field("bbox_left", pa.float64(), nullable=False),
    pa.field("bbox_top", pa.float64(), nullable=False),
    pa.field("bbox_right", pa.float64(), nullable=False),
    pa.field("bbox_bottom", pa.float64(), nullable=False),
    pa.field("dimensions_height", pa.float64(), nullable=False),
    pa.field("dimensions_width", pa.float64(), nullable=False),
    pa.field("dimensions_length", pa.float64(), nullable=False),
    pa.field("location_x", pa.float64(), nullable=False),
    pa.field("location_y", pa.float64(), nullable=False),
    pa.field("location_z", pa.float64(), nullable=False),
    pa.field("rotation_y", pa.float64(), nullable=False),
])

MANIFEST_SCHEMA = pa.schema([
    pa.field("image_id", pa.string(), nullable=False),
    pa.field("image_path", pa.string(), nullable=False),
    pa.field("label_path", pa.string(), nullable=False),
    pa.field("image_width", pa.int32(), nullable=False),
    pa.field("image_height", pa.int32(), nullable=False),
    pa.field("image_format", pa.string(), nullable=False),
    pa.field("color_mode", pa.string(), nullable=False),
    pa.field("file_size_bytes", pa.int64(), nullable=False),
    pa.field("annotation_count", pa.int32(), nullable=False),
    pa.field(
        "annotations",
        pa.list_(ANNOTATION_SCHEMA),
        nullable=False,
    ),
])


def _parse_label_file(label_path: Path) -> list[dict]:
    """Parse a KITTI label file into annotation records."""

    annotations = []

    with label_path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            line = line.strip()

            if not line:
                continue

            fields = line.split()

            if len(fields) != 15:
                raise ValueError(
                    f"Invalid annotation in {label_path}, "
                    f"line {line_number}: expected 15 fields, "
                    f"found {len(fields)}."
                )

            try:
                annotation = {
                    "class_name": fields[0],
                    "truncation": float(fields[1]),
                    "occlusion": int(fields[2]),
                    "alpha": float(fields[3]),
                    "bbox_left": float(fields[4]),
                    "bbox_top": float(fields[5]),
                    "bbox_right": float(fields[6]),
                    "bbox_bottom": float(fields[7]),
                    "dimensions_height": float(fields[8]),
                    "dimensions_width": float(fields[9]),
                    "dimensions_length": float(fields[10]),
                    "location_x": float(fields[11]),
                    "location_y": float(fields[12]),
                    "location_z": float(fields[13]),
                    "rotation_y": float(fields[14]),
                }
            except ValueError as exc:
                raise ValueError(
                    f"Invalid numeric annotation in {label_path}, "
                    f"line {line_number}: {exc}"
                ) from exc

            annotations.append(annotation)

    return annotations


def build_kitti_manifest(
    image_dir: str | Path = IMAGE_DIR,
    label_dir: str | Path = LABEL_DIR,
    output_path: str | Path = OUTPUT_PATH,
) -> dict:
    """Build the KITTI image manifest and write it to Parquet."""

    image_dir = Path(image_dir)
    label_dir = Path(label_dir)
    output_path = Path(output_path)

    if not image_dir.is_dir():
        raise FileNotFoundError(
            f"KITTI image directory not found: {image_dir}"
        )

    if not label_dir.is_dir():
        raise FileNotFoundError(
            f"KITTI label directory not found: {label_dir}"
        )

    image_files = {
        path.stem: path
        for path in image_dir.glob("*.png")
    }

    label_files = {
        path.stem: path
        for path in label_dir.glob("*.txt")
    }

    if not image_files:
        raise ValueError(
            f"No PNG images found in {image_dir}"
        )

    missing_labels = sorted(
        set(image_files) - set(label_files)
    )
    missing_images = sorted(
        set(label_files) - set(image_files)
    )

    if missing_labels or missing_images:
        raise ValueError(
            "KITTI image-label mismatch. "
            f"Images without labels: {len(missing_labels)}; "
            f"labels without images: {len(missing_images)}."
        )

    records = []
    total_annotations = 0
    class_counts = {}

    for image_id in sorted(image_files):
        image_path = image_files[image_id]
        label_path = label_files[image_id]

        try:
            with Image.open(image_path) as image:
                image.load()

                if image.format != "PNG":
                    raise ValueError(
                        f"Expected PNG image: {image_path}"
                    )

                width, height = image.size
                image_format = image.format
                color_mode = image.mode

        except Exception as exc:
            raise ValueError(
                f"Unable to read KITTI image: {image_path}"
            ) from exc

        annotations = _parse_label_file(label_path)

        for annotation in annotations:
            class_name = annotation["class_name"]
            class_counts[class_name] = (
                class_counts.get(class_name, 0) + 1
            )

        annotation_count = len(annotations)
        total_annotations += annotation_count

        records.append({
            "image_id": image_id,
            "image_path": image_path.as_posix(),
            "label_path": label_path.as_posix(),
            "image_width": width,
            "image_height": height,
            "image_format": image_format,
            "color_mode": color_mode,
            "file_size_bytes": image_path.stat().st_size,
            "annotation_count": annotation_count,
            "annotations": annotations,
        })

    table = pa.Table.from_pylist(
        records,
        schema=MANIFEST_SCHEMA,
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    pq.write_table(
        table,
        output_path,
        compression="snappy",
    )

    return {
        "image_count": len(records),
        "annotation_count": total_annotations,
        "class_counts": class_counts,
        "output_path": str(output_path),
        "output_rows": table.num_rows,
        "output_size_bytes": output_path.stat().st_size,
    }


if __name__ == "__main__":
    result = build_kitti_manifest()

    print("\nKITTI Manifest Summary")
    print("=" * 45)

    for key, value in result.items():
        print(f"{key}: {value}")
