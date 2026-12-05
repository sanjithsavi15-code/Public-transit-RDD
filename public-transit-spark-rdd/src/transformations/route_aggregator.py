"""Perform key-value RDD aggregations to compute delay statistics, trip counts,
total ridership, and total revenue per transit route.
"""

from typing import Any

from pyspark import RDD


def aggregate_by_route(cleaned_rdd: RDD[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate ridership, trip count, average delay, and revenue per route."""
    # Map to (route_id, (passenger_count, delay_minutes, fare_amount, 1))
    route_stats_rdd = (
        cleaned_rdd.map(
            lambda rec: (
                rec["route_id"],
                (
                    int(rec["passenger_count"]),
                    float(rec["delay_minutes"]),
                    float(rec["fare_amount"]),
                    1,
                ),
            )
        )
        .reduceByKey(
            lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3])
        )
        .map(
            lambda kv: {
                "route_id": kv[0],
                "total_ridership": kv[1][0],
                "avg_delay_minutes": round(kv[1][1] / kv[1][3], 2),
                "total_revenue": round(kv[1][2], 2),
                "trip_count": kv[1][3],
            }
        )
    )

    results = route_stats_rdd.collect()
    results.sort(key=lambda item: item["total_ridership"], reverse=True)
    return results
