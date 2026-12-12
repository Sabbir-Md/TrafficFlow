
"""Run reusable data quality rules against TrafficFlow data products."""

from pathlib import Path

import pyarrow.parquet as pq
import yaml
from PIL import Image


def _load_contract(contract_path):
    """Load a YAML data product contract."""
    contract_path = Path(contract_path)

    if not contract_path.is_file():
        raise FileNotFoundError(
            f"Contract not found: {contract_path}"
        )

    with contract_path.open("r", encoding="utf-8-sig") as file:
        contract = yaml.safe_load(file)

    if not isinstance(contract, dict):
        raise ValueError("Invalid or empty YAML contract")

    return contract


def _record(checks, name, passed, details=""):
    """Add one quality check result."""
    checks.append({
        "check": name,
        "passed": bool(passed),
        "details": str(details),
    })


def _validate_traffic_hourly(
    parquet_file,
    rules,
    checks,
    reference_path=None,
    batch_size=2048,
):
    """Validate traffic_hourly_v1."""

    required_columns = {
        "date_time",
        "record_count",
        "total_traffic_volume",
    }

    missing = required_columns - set(parquet_file.schema_arrow.names)

    if missing:
        raise ValueError(
            f"traffic_hourly_v1 is missing required columns: "
            f"{sorted(missing)}"
        )

    row_count = 0
    duplicate_timestamps = 0
    invalid_timestamps = 0
    non_chronological = 0
    invalid_record_counts = 0
    invalid_traffic = 0

    total_traffic = 0
    total_records = 0
    previous_timestamp = None

    # Tracks timestamps across all batches.
    seen_timestamps = set()

    for batch in parquet_file.iter_batches(
        batch_size=batch_size
    ):
        data = batch.to_pydict()
        row_count += batch.num_rows

        timestamps = data["date_time"]

        if rules.get("require_unique_timestamps", False):
            for timestamp in timestamps:
                if timestamp is None:
                    continue

                if timestamp in seen_timestamps:
                    duplicate_timestamps += 1
                else:
                    seen_timestamps.add(timestamp)

        for timestamp in timestamps:
            if timestamp is None:
                invalid_timestamps += 1
                continue

            if (
                rules.get("require_chronological_sort", False)
                and previous_timestamp is not None
                and timestamp < previous_timestamp
            ):
                non_chronological += 1

            previous_timestamp = timestamp

        for value in data["record_count"]:
            if value is None or value <= 0:
                invalid_record_counts += 1
            else:
                total_records += value

        for value in data["total_traffic_volume"]:
            if value is None or value < 0:
                invalid_traffic += 1
            else:
                total_traffic += value

    _record(
        checks,
        "valid_timestamps",
        invalid_timestamps == 0,
        f"Invalid timestamps: {invalid_timestamps}",
    )

    if rules.get("require_unique_timestamps", False):
        _record(
            checks,
            "unique_timestamps",
            duplicate_timestamps == 0,
            f"Duplicate timestamps: {duplicate_timestamps}",
        )

    if rules.get("require_chronological_sort", False):
        _record(
            checks,
            "chronological_sort",
            non_chronological == 0,
            f"Out-of-order timestamps: {non_chronological}",
        )

    if rules.get("require_positive_record_count", False):
        _record(
            checks,
            "positive_record_count",
            invalid_record_counts == 0,
            f"Invalid record counts: {invalid_record_counts}",
        )

    _record(
        checks,
        "nonnegative_traffic_volume",
        invalid_traffic == 0,
        f"Null or negative traffic values: {invalid_traffic}",
    )

    if rules.get("preserve_input_row_count", False):
        if reference_path is None:
            _record(
                checks,
                "preserve_input_row_count",
                False,
                "Reference Parquet path was not provided",
            )
        else:
            reference_file = pq.ParquetFile(reference_path)
            reference_rows = reference_file.metadata.num_rows

            _record(
                checks,
                "preserve_input_row_count",
                total_records == reference_rows,
                f"Source rows: {reference_rows}; "
                f"aggregated record_count: {total_records}",
            )

    if rules.get("preserve_total_traffic_volume", False):
        if reference_path is None:
            _record(
                checks,
                "preserve_total_traffic_volume",
                False,
                "Reference Parquet path was not provided",
            )
        else:
            reference_file = pq.ParquetFile(reference_path)

            if "traffic_volume" not in reference_file.schema_arrow.names:
                raise ValueError(
                    "Reference dataset must contain traffic_volume"
                )

            reference_total = 0
            reference_nulls = 0

            for batch in reference_file.iter_batches(
                batch_size=batch_size,
                columns=["traffic_volume"],
            ):
                values = batch.column("traffic_volume")

                reference_nulls += values.null_count

                reference_total += sum(
                    value
                    for value in values.to_pylist()
                    if value is not None
                )

            _record(
                checks,
                "preserve_total_traffic_volume",
                total_traffic == reference_total
                and reference_nulls == 0,
                f"Source total: {reference_total}; "
                f"output total: {total_traffic}; "
                f"source nulls: {reference_nulls}",
            )


def _validate_traffic_features(
    parquet_file,
    rules,
    checks,
    reference_path=None,
    batch_size=2048,
):
    """Validate traffic_features_v1."""

    required_columns = {
        "date_time",
        "traffic_volume",
        "traffic_level",
    }

    missing = required_columns - set(parquet_file.schema_arrow.names)

    if missing:
        raise ValueError(
            f"traffic_features_v1 is missing required columns: "
            f"{sorted(missing)}"
        )

    row_count = 0
    invalid_timestamps = 0
    non_chronological = 0
    negative_traffic = 0
    invalid_levels = 0

    previous_timestamp = None
    valid_levels = {"low", "medium", "high"}

    for batch in parquet_file.iter_batches(
        batch_size=batch_size
    ):
        data = batch.to_pydict()
        row_count += batch.num_rows

        for timestamp in data["date_time"]:
            if timestamp is None:
                invalid_timestamps += 1
                continue

            if (
                rules.get("require_chronological_sort", False)
                and previous_timestamp is not None
                and timestamp < previous_timestamp
            ):
                non_chronological += 1

            previous_timestamp = timestamp

        for value in data["traffic_volume"]:
            if value is None or value < 0:
                negative_traffic += 1

        if rules.get("require_valid_traffic_level", False):
            for level in data["traffic_level"]:
                if level not in valid_levels:
                    invalid_levels += 1

    if rules.get("require_valid_timestamps", False):
        _record(
            checks,
            "valid_timestamps",
            invalid_timestamps == 0,
            f"Invalid timestamps: {invalid_timestamps}",
        )

    if rules.get("require_chronological_sort", False):
        _record(
            checks,
            "chronological_sort",
            non_chronological == 0,
            f"Out-of-order timestamps: {non_chronological}",
        )

    if rules.get("require_nonnegative_traffic_volume", False):
        _record(
            checks,
            "nonnegative_traffic_volume",
            negative_traffic == 0,
            f"Null or negative values: {negative_traffic}",
        )

    if rules.get("require_valid_traffic_level", False):
        _record(
            checks,
            "valid_traffic_level",
            invalid_levels == 0,
            f"Invalid traffic levels: {invalid_levels}",
        )

    if rules.get("preserve_input_row_count", False):
        if reference_path is None:
            _record(
                checks,
                "preserve_input_row_count",
                False,
                "Reference Parquet path was not provided",
            )
        else:
            reference_file = pq.ParquetFile(reference_path)
            reference_rows = reference_file.metadata.num_rows

            _record(
                checks,
                "preserve_input_row_count",
                row_count == reference_rows,
                f"Source rows: {reference_rows}; "
                f"output rows: {row_count}",
            )


def _validate_road_image_manifest(
    parquet_file,
    rules,
    checks,
    reference_path=None,
    batch_size=250,
):
    """Validate road_image_manifest_v1."""

    required_columns = {
        "image_id",
        "image_path",
        "label_path",
        "annotations",
        "annotation_count",
    }

    missing = required_columns - set(parquet_file.schema_arrow.names)

    if missing:
        raise ValueError(
            f"road_image_manifest_v1 is missing required columns: "
            f"{sorted(missing)}"
        )

    image_ids = set()

    duplicate_ids = 0
    missing_files = 0
    unreadable_images = 0
    invalid_annotation_fields = 0
    annotation_count_mismatches = 0
    annotation_records = 0

    for batch in parquet_file.iter_batches(
        batch_size=batch_size
    ):
        data = batch.to_pydict()

        for (
            image_id,
            image_path,
            label_path,
            annotations,
            count,
        ) in zip(
            data["image_id"],
            data["image_path"],
            data["label_path"],
            data["annotations"],
            data["annotation_count"],
        ):
            # Check unique image IDs across all batches.
            if image_id is None:
                duplicate_ids += 1
            elif image_id in image_ids:
                duplicate_ids += 1
            else:
                image_ids.add(image_id)

            # Check matching image and label files.
            if rules.get(
                "require_matching_image_and_label_files", False
            ):
                if (
                    image_path is None
                    or label_path is None
                    or not Path(image_path).is_file()
                    or not Path(label_path).is_file()
                ):
                    missing_files += 1

            # Check image readability.
            if rules.get("require_readable_images", False):
                try:
                    if image_path is None:
                        raise OSError("Missing image path")

                    with Image.open(image_path) as image:
                        image.verify()

                except (OSError, ValueError):
                    unreadable_images += 1

            # Check annotation count.
            actual_count = len(annotations) if annotations else 0

            if count is None or count < 0:
                invalid_annotation_fields += 1
                annotation_count_mismatches += 1
            elif actual_count != count:
                annotation_count_mismatches += 1
            else:
                annotation_records += count

            # Check the required 15 fields per annotation.
            if rules.get(
                "require_valid_annotation_field_count"
            ) == 15:
                for annotation in annotations or []:
                    if (
                        annotation is None
                        or len(annotation) != 15
                    ):
                        invalid_annotation_fields += 1

    if rules.get("require_unique_image_ids", False):
        _record(
            checks,
            "unique_image_ids",
            duplicate_ids == 0,
            f"Duplicate or null image IDs: {duplicate_ids}",
        )

    if rules.get("require_matching_image_and_label_files", False):
        _record(
            checks,
            "matching_image_and_label_files",
            missing_files == 0,
            f"Missing image or label files: {missing_files}",
        )

    if rules.get("require_readable_images", False):
        _record(
            checks,
            "readable_images",
            unreadable_images == 0,
            f"Unreadable images: {unreadable_images}",
        )

    if rules.get("require_valid_annotation_field_count") == 15:
        _record(
            checks,
            "valid_annotation_field_count",
            invalid_annotation_fields == 0,
            f"Invalid annotation records: {invalid_annotation_fields}",
        )

    if rules.get("require_annotation_count_match", False):
        _record(
            checks,
            "annotation_count_match",
            annotation_count_mismatches == 0,
            f"Annotation count mismatches: "
            f"{annotation_count_mismatches}",
        )

    if rules.get("preserve_all_annotations", False):
        _record(
            checks,
            "preserve_all_annotations",
            invalid_annotation_fields == 0
            and annotation_count_mismatches == 0,
            f"Valid manifest annotation records: {annotation_records}",
        )


def validate_quality_rules(
    parquet_path,
    contract_path,
    reference_path=None,
    batch_size=2048,
):
    """
    Run contract-defined quality rules against a Parquet product.

    Args:
        parquet_path: Product Parquet file.
        contract_path: YAML contract file.
        reference_path: Optional source Parquet file for preservation checks.
        batch_size: Number of rows processed per batch.

    Returns:
        Dictionary containing quality check results.
    """

    parquet_path = Path(parquet_path)
    contract_path = Path(contract_path)

    if not parquet_path.is_file():
        raise FileNotFoundError(
            f"Parquet file not found: {parquet_path}"
        )

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    if reference_path is not None:
        reference_path = Path(reference_path)

        if not reference_path.is_file():
            raise FileNotFoundError(
                f"Reference Parquet file not found: {reference_path}"
            )

    contract = _load_contract(contract_path)

    product = contract.get("product", {})
    product_name = product.get("name")

    if not product_name:
        raise ValueError("Contract is missing product.name")

    rules = contract.get("quality_rules", {})

    if not isinstance(rules, dict):
        raise ValueError("Contract quality_rules must be a mapping")

    parquet_file = pq.ParquetFile(parquet_path)
    checks = []

    if product_name == "traffic_hourly_v1":
        _validate_traffic_hourly(
            parquet_file,
            rules,
            checks,
            reference_path,
            batch_size,
        )

    elif product_name == "traffic_features_v1":
        _validate_traffic_features(
            parquet_file,
            rules,
            checks,
            reference_path,
            batch_size,
        )

    elif product_name == "road_image_manifest_v1":
        _validate_road_image_manifest(
            parquet_file,
            rules,
            checks,
            reference_path,
            min(batch_size, 250),
        )

    else:
        raise ValueError(
            f"Unsupported data product: {product_name}"
        )

    passed = sum(
        check["passed"] for check in checks
    )
    failed = len(checks) - passed

    return {
        "product": product_name,
        "parquet_path": str(parquet_path),
        "total_checks": len(checks),
        "passed": passed,
        "failed": failed,
        "success": failed == 0,
        "checks": checks,
    }
