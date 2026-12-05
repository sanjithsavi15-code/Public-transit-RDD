"""Unit tests for the Spark RDD transformation stage, covering route
aggregations and peak-hour congestion analysis.
"""

import os
import sys

import pytest
from pyspark import SparkConf, SparkContext

from src.transformations.peak_hour_analyzer import analyze_peak_hours
from src.transformations.route_aggregator import aggregate_by_route


@pytest.fixture(scope="module")
def sc():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    conf = (
        SparkConf()
        .setAppName("TestTransitTransformations")
        .setMaster("local[2]")
        .set("spark.ui.enabled", "false")
        .set("spark.driver.host", "127.0.0.1")
        .set("spark.driver.bindAddress", "127.0.0.1")
    )
    context = SparkContext.getOrCreate(conf=conf)
    yield context


def test_aggregate_by_route_computes_ridership_delay_and_revenue(sc):
    cleaned = [
        {
            "trip_id": "T1",
            "route_id": "R-101",
            "passenger_count": 40,
            "delay_minutes": 10.0,
            "fare_amount": 50.0,
            "timestamp": "2026-11-15 08:00:00",
        },
        {
            "trip_id": "T2",
            "route_id": "R-101",
            "passenger_count": 20,
            "delay_minutes": 4.0,
            "fare_amount": 30.0,
            "timestamp": "2026-11-15 08:30:00",
        },
        {
            "trip_id": "T3",
            "route_id": "R-204",
            "passenger_count": 15,
            "delay_minutes": 2.0,
            "fare_amount": 25.0,
            "timestamp": "2026-11-15 14:00:00",
        },
    ]

    results = aggregate_by_route(sc.parallelize(cleaned))
    assert len(results) == 2

    r101 = next(r for r in results if r["route_id"] == "R-101")
    assert r101["total_ridership"] == 60
    assert r101["trip_count"] == 2
    assert r101["avg_delay_minutes"] == 7.0
    assert r101["total_revenue"] == 80.0

    r204 = next(r for r in results if r["route_id"] == "R-204")
    assert r204["total_ridership"] == 15
    assert r204["trip_count"] == 1


def test_analyze_peak_hours_returns_24_hours_with_correct_stats(sc):
    cleaned = [
        {
            "trip_id": "T1",
            "route_id": "R-101",
            "passenger_count": 50,
            "delay_minutes": 12.0,
            "timestamp": "2026-11-15 08:10:00",
        },
        {
            "trip_id": "T2",
            "route_id": "R-204",
            "passenger_count": 30,
            "delay_minutes": 8.0,
            "timestamp": "2026-11-15 08:45:00",
        },
        {
            "trip_id": "T3",
            "route_id": "R-101",
            "passenger_count": 20,
            "delay_minutes": 4.0,
            "timestamp": "2026-11-15 18:15:00",
        },
    ]

    hourly = analyze_peak_hours(sc.parallelize(cleaned))
    assert len(hourly) == 24

    h8 = hourly[8]
    assert h8["hour"] == 8
    assert h8["hour_label"] == "08:00"
    assert h8["total_passengers"] == 80
    assert h8["avg_delay_minutes"] == 10.0
    assert h8["trip_count"] == 2

    h18 = hourly[18]
    assert h18["total_passengers"] == 20
    assert h18["avg_delay_minutes"] == 4.0

    h0 = hourly[0]
    assert h0["total_passengers"] == 0
    assert h0["trip_count"] == 0
