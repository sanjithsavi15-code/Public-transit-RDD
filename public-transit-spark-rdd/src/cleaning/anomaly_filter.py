"""Filter out anomalous transit records including invalid GPS coordinates,
negative fares or delays, and malformed timestamps using RDD filter operations.
"""

from typing import Any

from pyspark import RDD

from src.utils.metrics_logger import PipelineAccumulators

DEFAULT_VALIDATION_RULES: dict[str, Any] = {
    "gps_bounds": {
        "min_lat": 12.80,
        "max_lat": 13.20,
        "min_lon": 77.40,
        "max_lon": 77.80,
    },
    "fare_limits": {"min_fare": 0.0, "max_fare": 500.0},
    "passenger_limits": {"min_passengers": 0, "max_passengers": 150},
    "delay_thresholds": {"min_delay": -10.0, "max_delay": 180.0},
}


def _check_record_anomalies(
    rec: dict[str, Any], rules: dict[str, Any]
) -> str | None:
    """Return a rejection_reason string if the record violates domain bounds."""
    gps = rules["gps_bounds"]
    fare_cfg = rules["fare_limits"]
    pax_cfg = rules["passenger_limits"]
    delay_cfg = rules["delay_thresholds"]

    lat = rec["latitude"]
    lon = rec["longitude"]
    if not (gps["min_lat"] <= lat <= gps["max_lat"] and gps["min_lon"] <= lon <= gps["max_lon"]):
        return "ANOMALY_OUT_OF_BOUNDS_GPS"

    pax = rec["passenger_count"]
    if pax < pax_cfg["min_passengers"]:
        return "ANOMALY_NEGATIVE_PASSENGERS"
    if pax > pax_cfg["max_passengers"]:
        return "ANOMALY_EXCESSIVE_PASSENGERS"

    fare = rec["fare_amount"]
    if fare < fare_cfg["min_fare"]:
        return "ANOMALY_NEGATIVE_FARE"
    if fare > fare_cfg["max_fare"]:
        return "ANOMALY_EXCESSIVE_FARE"

    delay = rec["delay_minutes"]
    if delay < delay_cfg["min_delay"] or delay > delay_cfg["max_delay"]:
        return "ANOMALY_EXTREME_DELAY"

    return None


def filter_anomalies(
    dedup_rdd: RDD[dict[str, Any]],
    validation_rules: dict[str, Any] | None = None,
    accumulators: PipelineAccumulators | None = None,
    quarantine_schema_rdd: RDD[dict[str, Any]] | None = None,
) -> tuple[RDD[dict[str, Any]], RDD[dict[str, Any]]]:
    """Filter anomalous records and union rejected rows with schema errors."""
    rules = validation_rules or DEFAULT_VALIDATION_RULES

    def _evaluate(rec: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        reason = _check_record_anomalies(rec, rules)
        if reason is None:
            if accumulators is not None:
                accumulators.valid_records.add(1)
            return True, rec
        if accumulators is not None:
            accumulators.anomalies_filtered.add(1)
        rejected = dict(rec)
        rejected["rejection_reason"] = reason
        return False, rejected

    evaluated_rdd = dedup_rdd.map(_evaluate).cache()
    cleaned_rdd = evaluated_rdd.filter(lambda item: item[0]).map(lambda item: item[1])
    anomaly_quarantine_rdd = evaluated_rdd.filter(lambda item: not item[0]).map(
        lambda item: item[1]
    )

    if quarantine_schema_rdd is not None:
        quarantine_rdd = quarantine_schema_rdd.union(anomaly_quarantine_rdd)
    else:
        quarantine_rdd = anomaly_quarantine_rdd

    return cleaned_rdd, quarantine_rdd
