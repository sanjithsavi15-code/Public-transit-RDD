"""Unit tests for the Spark RDD cleaning stage, covering schema validation,
deduplication, and anomaly filtering.
"""

import os
import sys

import pytest
from pyspark import SparkConf, SparkContext

from src.cleaning.anomaly_filter import filter_anomalies
from src.cleaning.deduplicator import deduplicate_trips
from src.cleaning.schema_validator import validate_schema
from src.utils.metrics_logger import create_accumulators


@pytest.fixture(scope="module")
def sc():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    conf = (
        SparkConf()
        .setAppName("TestTransitCleaning")
        .setMaster("local[2]")
        .set("spark.ui.enabled", "false")
        .set("spark.driver.host", "127.0.0.1")
        .set("spark.driver.bindAddress", "127.0.0.1")
    )
    context = SparkContext.getOrCreate(conf=conf)
    yield context


def test_schema_validation_splits_valid_and_quarantine(sc):
    acc = create_accumulators(sc)
    rows = [
        "TRP-001,R-101,S-001,2026-11-15 08:30:00,12.9716,77.5946,30,45.0,5.0",
        "TRP-002,R-101,S-002",  # missing columns
        "TRP-003,R-101,S-003,not-a-timestamp,12.9716,77.5946,20,30.0,2.0",
        "TRP-004,R-101,S-004,2026-11-15 09:00:00,12.9716,77.5946,NaN_int,30.0,2.0",
    ]
    raw_rdd = sc.parallelize(rows)
    valid_rdd, quarantine_rdd = validate_schema(raw_rdd, accumulators=acc)

    valid = valid_rdd.collect()
    quarantined = quarantine_rdd.collect()

    assert len(valid) == 1
    assert valid[0]["trip_id"] == "TRP-001"
    assert len(quarantined) == 3
    assert acc.total_records.value == 4
    assert acc.schema_errors.value == 3


def test_deduplicate_trips_removes_duplicate_trip_ids(sc):
    acc = create_accumulators(sc)
    records = [
        {"trip_id": "TRP-001", "route_id": "R-101", "timestamp": "2026-11-15 08:00:00"},
        {"trip_id": "TRP-001", "route_id": "R-101", "timestamp": "2026-11-15 08:05:00"},
        {"trip_id": "TRP-002", "route_id": "R-204", "timestamp": "2026-11-15 09:00:00"},
    ]
    rdd = sc.parallelize(records)
    deduped = deduplicate_trips(rdd, accumulators=acc).collect()

    assert len(deduped) == 2
    assert {r["trip_id"] for r in deduped} == {"TRP-001", "TRP-002"}
    assert acc.duplicates_removed.value == 1


def test_anomaly_filter_rejects_gps_fare_passenger_and_delay_anomalies(sc):
    acc = create_accumulators(sc)
    records = [
        {
            "trip_id": "TRP-VALID",
            "route_id": "R-101",
            "stop_id": "S-001",
            "timestamp": "2026-11-15 08:15:00",
            "latitude": 12.97,
            "longitude": 77.59,
            "passenger_count": 25,
            "fare_amount": 35.0,
            "delay_minutes": 4.0,
        },
        {
            "trip_id": "TRP-BAD-GPS",
            "route_id": "R-101",
            "stop_id": "S-001",
            "timestamp": "2026-11-15 08:15:00",
            "latitude": 0.0,
            "longitude": 0.0,
            "passenger_count": 25,
            "fare_amount": 35.0,
            "delay_minutes": 4.0,
        },
        {
            "trip_id": "TRP-NEG-FARE",
            "route_id": "R-101",
            "stop_id": "S-001",
            "timestamp": "2026-11-15 08:15:00",
            "latitude": 12.97,
            "longitude": 77.59,
            "passenger_count": 25,
            "fare_amount": -10.0,
            "delay_minutes": 4.0,
        },
        {
            "trip_id": "TRP-EXTREME-DELAY",
            "route_id": "R-101",
            "stop_id": "S-001",
            "timestamp": "2026-11-15 08:15:00",
            "latitude": 12.97,
            "longitude": 77.59,
            "passenger_count": 25,
            "fare_amount": 35.0,
            "delay_minutes": 250.0,
        },
    ]
    schema_quarantine = sc.parallelize(
        [{"raw_record": "bad", "rejection_reason": "SCHEMA_COLUMN_MISMATCH"}]
    )

    cleaned_rdd, quarantine_rdd = filter_anomalies(
        sc.parallelize(records),
        accumulators=acc,
        quarantine_schema_rdd=schema_quarantine,
    )

    cleaned = cleaned_rdd.collect()
    quarantined = quarantine_rdd.collect()

    assert len(cleaned) == 1
    assert cleaned[0]["trip_id"] == "TRP-VALID"
    assert len(quarantined) == 4
    reasons = {q["rejection_reason"] for q in quarantined}
    assert "ANOMALY_OUT_OF_BOUNDS_GPS" in reasons
    assert "ANOMALY_NEGATIVE_FARE" in reasons
    assert "ANOMALY_EXTREME_DELAY" in reasons
    assert "SCHEMA_COLUMN_MISMATCH" in reasons
    assert acc.valid_records.value == 1
    assert acc.anomalies_filtered.value == 3
