
"""Validate Parquet schemas against YAML data product contracts."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml


TYPE_CHECKS = {
    "int32": pa.types.is_int32,
    "int64": pa.types.is_int64,
    "float64": pa.types.is_float64,
    "boolean": pa.types.is_boolean,
    "timestamp": pa.types.is_timestamp,
}



def _check_type(actual_type, expected_type):
    """Check whether an Arrow type matches the contract type."""

    # Handle dictionary-encoded columns, such as traffic_level.
    if pa.types.is_dictionary(actual_type):
        actual_type = actual_type.value_type

    if expected_type == "string":
        return (
            pa.types.is_string(actual_type)
            or pa.types.is_large_string(actual_type)
        )

    if expected_type == "list":
        return pa.types.is_list(actual_type)

    checker = TYPE_CHECKS.get(expected_type)
    return checker(actual_type) if checker else False


def validate_parquet_schema(
    parquet_path: str | Path,
    contract_path: str | Path,
) -> dict:
    """Validate a Parquet file against a YAML data product contract."""

    parquet_path = Path(parquet_path)
    contract_path = Path(contract_path)

    if not parquet_path.is_file():
        raise FileNotFoundError(
            f"Parquet file not found: {parquet_path}"
        )

    if not contract_path.is_file():
        raise FileNotFoundError(
            f"Contract not found: {contract_path}"
        )

    with contract_path.open("r", encoding="utf-8-sig") as file:
        contract = yaml.safe_load(file)

    parquet_file = pq.ParquetFile(parquet_path)
    actual_schema = parquet_file.schema_arrow
    expected_columns = contract["schema"]["columns"]

    checks = []

    def record(name, passed, details=""):
        checks.append({
            "check": name,
            "passed": bool(passed),
            "details": details,
        })

    # 1. Validate column names and order.
    expected_names = [
        column["name"] for column in expected_columns
    ]
    actual_names = actual_schema.names

    record(
        "column_names_and_order",
        actual_names == expected_names,
        f"Expected {expected_names}; found {actual_names}",
    )

    # 2. Validate column types and nested fields.
    for column in expected_columns:
        name = column["name"]

        if name not in actual_schema.names:
            record(
                f"{name}.exists",
                False,
                "Column is missing",
            )
            continue

        actual_field = actual_schema.field(name)
        expected_type = column["type"]

        type_matches = _check_type(
            actual_field.type,
            expected_type,
        )

        record(
            f"{name}.type",
            type_matches,
            f"Expected {expected_type}; found {actual_field.type}",
        )

        # Validate nested list/struct fields.
        if expected_type == "list" and type_matches:
            value_type = actual_field.type.value_type
            expected_fields = column.get("fields", [])

            expected_nested_names = [
                field["name"] for field in expected_fields
            ]
            actual_nested_names = value_type.names

            record(
                f"{name}.nested_fields",
                actual_nested_names == expected_nested_names,
                f"Expected {expected_nested_names}; "
                f"found {actual_nested_names}",
            )

            if pa.types.is_struct(value_type):
                for nested in expected_fields:
                    nested_name = nested["name"]

                    if nested_name not in value_type.names:
                        record(
                            f"{name}.{nested_name}.exists",
                            False,
                            "Nested field is missing",
                        )
                        continue

                    nested_field = value_type.field(nested_name)

                    nested_type_matches = _check_type(
                        nested_field.type,
                        nested["type"],
                    )

                    record(
                        f"{name}.{nested_name}.type",
                        nested_type_matches,
                        f"Expected {nested['type']}; "
                        f"found {nested_field.type}",
                    )

                    record(
                        f"{name}.{nested_name}.nullable",
                        nested_field.nullable == nested["nullable"],
                        f"Expected nullable={nested['nullable']}; "
                        f"found nullable={nested_field.nullable}",
                    )

    # 3. Validate actual null values in non-nullable top-level columns.
    # Process in batches to avoid loading the entire dataset into memory.
    null_counts = {
        column["name"]: 0
        for column in expected_columns
        if (
            not column["nullable"]
            and column["name"] in actual_schema.names
        )
    }

    for batch in parquet_file.iter_batches(batch_size=2048):
        for name in null_counts:
            null_counts[name] += batch.column(name).null_count

    for name, null_count in null_counts.items():
        record(
            f"{name}.nullable",
            null_count == 0,
            f"Found {null_count} null values",
        )

    # 4. Validate expected row count.
    expected_rows = contract["schema"].get("row_count")
    actual_rows = parquet_file.metadata.num_rows

    if expected_rows is not None:
        record(
            "row_count",
            actual_rows == expected_rows,
            f"Expected {expected_rows}; found {actual_rows}",
        )

    # 5. Build validation summary.
    passed = sum(
        check["passed"] for check in checks
    )
    failed = len(checks) - passed

    return {
        "product": contract["product"]["name"],
        "parquet_path": str(parquet_path),
        "total_checks": len(checks),
        "passed": passed,
        "failed": failed,
        "success": failed == 0,
        "checks": checks,
    }
