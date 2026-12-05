"""Define and manage custom Spark Accumulators for tracking valid, quarantined,
deduplicated, and dropped transit records across RDD stages.
"""

from dataclasses import dataclass
from pyspark import Accumulator, SparkContext


@dataclass
class PipelineAccumulators:
    """Container for Spark Accumulators tracking RDD pipeline data quality."""

    total_records: Accumulator
    valid_records: Accumulator
    schema_errors: Accumulator
    duplicates_removed: Accumulator
    anomalies_filtered: Accumulator

    def to_dict(self) -> dict[str, int]:
        """Return accumulator values as a plain dictionary."""
        total = int(self.total_records.value)
        valid = int(self.valid_records.value)
        schema_err = int(self.schema_errors.value)
        dups = int(self.duplicates_removed.value)
        anomalies = int(self.anomalies_filtered.value)
        quality_score = round((valid / total) * 100.0, 2) if total > 0 else 0.0
        return {
            "total_records": total,
            "valid_records": valid,
            "schema_errors": schema_err,
            "duplicates_removed": dups,
            "anomalies_filtered": anomalies,
            "quarantined_records": schema_err + anomalies,
            "data_quality_score": quality_score,
        }


def create_accumulators(sc: SparkContext) -> PipelineAccumulators:
    """Initialize all Spark Accumulators on the given SparkContext."""
    return PipelineAccumulators(
        total_records=sc.accumulator(0),
        valid_records=sc.accumulator(0),
        schema_errors=sc.accumulator(0),
        duplicates_removed=sc.accumulator(0),
        anomalies_filtered=sc.accumulator(0),
    )
