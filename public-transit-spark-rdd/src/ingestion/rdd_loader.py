"""Load raw text and CSV public transit datasets (GPS logs, trip/ridership
records) into Spark RDDs via SparkContext.
"""

from pyspark import RDD, SparkContext


def _strip_header_partition(partition_index: int, iterator):
    """Strip the CSV header row from partition 0 (and any empty lines)."""
    for row_idx, line in enumerate(iterator):
        stripped = line.strip()
        if not stripped:
            continue
        if partition_index == 0 and row_idx == 0 and stripped.lower().startswith("trip_id,"):
            continue
        if stripped.lower().startswith("trip_id,route_id,"):
            continue
        yield stripped


def load_raw_rdd(
    sc: SparkContext, input_path: str, num_partitions: int = 4
) -> RDD[str]:
    """Read raw CSV file(s) into a partitioned Spark RDD without the header row."""
    raw_rdd = sc.textFile(input_path, minPartitions=num_partitions)
    return raw_rdd.mapPartitionsWithIndex(_strip_header_partition)
