"""Analyze time-windowed transit demand and congestion patterns across peak
and off-peak hours using Spark RDD transformations.
"""

from typing import Any

from pyspark import RDD


def analyze_peak_hours(cleaned_rdd: RDD[dict[str, Any]]) -> list[dict[str, Any]]:
    """Compute hourly passenger demand and average delay for hours 0-23."""
    hourly_rdd = (
        cleaned_rdd.map(
            lambda rec: (
                int(rec["timestamp"][11:13]),
                (int(rec["passenger_count"]), float(rec["delay_minutes"]), 1),
            )
        )
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
        .map(
            lambda kv: {
                "hour": kv[0],
                "hour_label": f"{kv[0]:02d}:00",
                "total_passengers": kv[1][0],
                "avg_delay_minutes": round(kv[1][1] / kv[1][2], 2),
                "trip_count": kv[1][2],
            }
        )
    )

    by_hour = {item["hour"]: item for item in hourly_rdd.collect()}
    full_24h: list[dict[str, Any]] = []
    for hour in range(24):
        if hour in by_hour:
            full_24h.append(by_hour[hour])
        else:
            full_24h.append(
                {
                    "hour": hour,
                    "hour_label": f"{hour:02d}:00",
                    "total_passengers": 0,
                    "avg_delay_minutes": 0.0,
                    "trip_count": 0,
                }
            )
    return full_24h
