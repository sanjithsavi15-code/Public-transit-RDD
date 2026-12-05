"""Validate column counts and field data types on raw transit RDD records,
routing malformed rows to the quarantine RDD.
"""

from datetime import datetime
from typing import Any

from pyspark import RDD

from src.utils.metrics_logger import PipelineAccumulators


def _parse_and_validate_row(
    line: str, expected_cols: int = 9
) -> tuple[bool, dict[str, Any]]:
    """Parse a CSV line and validate column count and field types."""
    parts = [p.strip() for p in line.split(",")]
    if len(parts) != expected_cols:
        return False, {
            "raw_record": line,
            "trip_id": parts[0] if len(parts) > 0 else "",
            "route_id": parts[1] if len(parts) > 1 else "",
            "rejection_reason": f"SCHEMA_COLUMN_MISMATCH (expected {expected_cols}, got {len(parts)})",
        }

    (
        trip_id,
        route_id,
        stop_id,
        timestamp_str,
        lat_str,
        lon_str,
        pax_str,
        fare_str,
        delay_str,
    ) = parts

    if not trip_id or not route_id or not stop_id:
        return False, {
            "raw_record": line,
            "trip_id": trip_id,
            "route_id": route_id,
            "rejection_reason": "SCHEMA_MISSING_IDENTIFIER",
        }

    try:
        datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return False, {
            "raw_record": line,
            "trip_id": trip_id,
            "route_id": route_id,
            "stop_id": stop_id,
            "timestamp": timestamp_str,
            "rejection_reason": "SCHEMA_INVALID_TIMESTAMP",
        }

    try:
        latitude = float(lat_str)
        longitude = float(lon_str)
        passenger_count = int(pax_str)
        fare_amount = float(fare_str)
        delay_minutes = float(delay_str)
    except ValueError:
        return False, {
            "raw_record": line,
            "trip_id": trip_id,
            "route_id": route_id,
            "stop_id": stop_id,
            "timestamp": timestamp_str,
            "rejection_reason": "SCHEMA_INVALID_NUMERIC_TYPE",
        }

    return True, {
        "trip_id": trip_id,
        "route_id": route_id,
        "stop_id": stop_id,
        "timestamp": timestamp_str,
        "latitude": latitude,
        "longitude": longitude,
        "passenger_count": passenger_count,
        "fare_amount": fare_amount,
        "delay_minutes": delay_minutes,
    }


def validate_schema(
    raw_rdd: RDD[str],
    accumulators: PipelineAccumulators | None = None,
    expected_cols: int = 9,
) -> tuple[RDD[dict[str, Any]], RDD[dict[str, Any]]]:
    """Split raw CSV lines into (valid_schema_rdd, quarantine_schema_rdd)."""

    def _tag_row(line: str) -> tuple[bool, dict[str, Any]]:
        if accumulators is not None:
            accumulators.total_records.add(1)
        is_valid, payload = _parse_and_validate_row(line, expected_cols=expected_cols)
        if not is_valid and accumulators is not None:
            accumulators.schema_errors.add(1)
        return is_valid, payload

    tagged_rdd = raw_rdd.map(_tag_row).cache()
    valid_rdd = tagged_rdd.filter(lambda item: item[0]).map(lambda item: item[1])
    quarantine_schema_rdd = tagged_rdd.filter(lambda item: not item[0]).map(
        lambda item: item[1]
    )
    return valid_rdd, quarantine_schema_rdd
