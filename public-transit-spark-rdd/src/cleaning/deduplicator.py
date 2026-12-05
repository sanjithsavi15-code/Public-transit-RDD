"""Remove duplicate public transit records using Spark RDD transformations
such as map and reduceByKey.
"""

from typing import Any

from pyspark import RDD

from src.utils.metrics_logger import PipelineAccumulators


def deduplicate_trips(
    valid_schema_rdd: RDD[dict[str, Any]],
    accumulators: PipelineAccumulators | None = None,
) -> RDD[dict[str, Any]]:
    """Deduplicate records by trip_id using map + reduceByKey."""

    def _keep_first(
        rec_a: dict[str, Any], rec_b: dict[str, Any]
    ) -> dict[str, Any]:
        if accumulators is not None:
            accumulators.duplicates_removed.add(1)
        # Deterministic tie-breaker: keep the earlier timestamp if different
        return rec_a if rec_a.get("timestamp", "") <= rec_b.get("timestamp", "") else rec_b

    dedup_rdd = (
        valid_schema_rdd.map(lambda rec: (rec["trip_id"], rec))
        .reduceByKey(_keep_first)
        .map(lambda kv: kv[1])
        .cache()
    )
    return dedup_rdd
