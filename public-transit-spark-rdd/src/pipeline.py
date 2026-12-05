"""Main entry point orchestrating the end-to-end Spark RDD public transit
data processing, cleaning, quarantine, and aggregation pipeline.
"""

import argparse
import glob
import json
import os
import shutil
import time
from datetime import datetime, timezone
from typing import Any

from pyspark import RDD

from src.cleaning.anomaly_filter import filter_anomalies
from src.cleaning.deduplicator import deduplicate_trips
from src.cleaning.schema_validator import validate_schema
from src.ingestion.rdd_loader import load_raw_rdd
from src.transformations.peak_hour_analyzer import analyze_peak_hours
from src.transformations.route_aggregator import aggregate_by_route
from src.utils.metrics_logger import create_accumulators
from src.utils.spark_session import create_spark_context, load_config


def _resolve_input_path(input_arg: str | None, raw_dir: str) -> str:
    """Resolve input CSV path, picking the newest CSV in raw_dir if omitted."""
    if input_arg:
        return input_arg
    csv_files = sorted(
        glob.glob(os.path.join(raw_dir, "*.csv")),
        key=os.path.getmtime,
        reverse=True,
    )
    if not csv_files:
        raise FileNotFoundError(
            f"No CSV files found in '{raw_dir}'. Generate or upload a dataset first."
        )
    return csv_files[0]


def _save_rdd_json_lines(rdd: RDD[dict[str, Any]], output_dir: str) -> None:
    """Safely recreate output_dir and save an RDD of dicts as JSON lines."""
    if os.path.exists(output_dir):
        shutil.rmtree(output_dir, ignore_errors=True)
    os.makedirs(output_dir, exist_ok=True)
    # Preserve .gitkeep for repository structure
    open(os.path.join(output_dir, ".gitkeep"), mode="w", encoding="utf-8").close()

    json_rdd = rdd.map(lambda rec: json.dumps(rec))
    use_python_writer = os.name == "nt" and not os.environ.get("HADOOP_HOME")
    if not use_python_writer:
        try:
            staging_dir = os.path.join(output_dir, "_spark_out")
            if os.path.exists(staging_dir):
                shutil.rmtree(staging_dir, ignore_errors=True)
            json_rdd.saveAsTextFile(staging_dir)
            for fname in os.listdir(staging_dir):
                shutil.move(os.path.join(staging_dir, fname), os.path.join(output_dir, fname))
            shutil.rmtree(staging_dir, ignore_errors=True)
            return
        except Exception:
            pass

    # Write part files via Python after glom().collect() when Hadoop/winutils is unavailable
    partitions = json_rdd.glom().collect()
    for part_idx, lines in enumerate(partitions):
        part_path = os.path.join(output_dir, f"part-{part_idx:05d}")
        with open(part_path, mode="w", encoding="utf-8") as fh:
            for line in lines:
                fh.write(line + "\n")


def run_pipeline(
    input_path: str | None = None,
    config_path: str = "config/spark_config.yaml",
) -> dict[str, Any]:
    """Execute the full Spark RDD cleaning and analytics pipeline."""
    start_time = time.perf_counter()
    config = load_config(config_path)
    paths_cfg = config.get("paths", {})
    spark_cfg = config.get("spark", {})
    validation_cfg = config.get("validation", {})

    resolved_input = _resolve_input_path(
        input_path, paths_cfg.get("raw_data", "data/raw")
    )
    cleaned_dir = paths_cfg.get("cleaned_output", "data/cleaned")
    quarantine_dir = paths_cfg.get("quarantine_output", "data/quarantine")
    metrics_path = paths_cfg.get("metrics_output", "data/metrics/latest_run.json")
    num_partitions = int(spark_cfg.get("num_partitions", 4))
    expected_cols = int(validation_cfg.get("expected_columns", 9))

    sc = create_spark_context(config)
    try:
        accumulators = create_accumulators(sc)

        raw_rdd = load_raw_rdd(sc, resolved_input, num_partitions=num_partitions)
        valid_schema_rdd, quarantine_schema_rdd = validate_schema(
            raw_rdd, accumulators=accumulators, expected_cols=expected_cols
        )
        dedup_rdd = deduplicate_trips(valid_schema_rdd, accumulators=accumulators)
        cleaned_rdd, quarantine_rdd = filter_anomalies(
            dedup_rdd,
            validation_rules=validation_cfg,
            accumulators=accumulators,
            quarantine_schema_rdd=quarantine_schema_rdd,
        )

        cleaned_rdd = cleaned_rdd.cache()
        quarantine_rdd = quarantine_rdd.cache()

        # Materialize outputs and compute analytics via RDD transformations
        _save_rdd_json_lines(cleaned_rdd, cleaned_dir)
        _save_rdd_json_lines(quarantine_rdd, quarantine_dir)

        route_stats = aggregate_by_route(cleaned_rdd)
        peak_hours = analyze_peak_hours(cleaned_rdd)

        cleaned_sample = cleaned_rdd.take(200)
        quarantine_sample = quarantine_rdd.take(200)

        elapsed_seconds = round(time.perf_counter() - start_time, 3)
        metrics_dict = accumulators.to_dict()

        report: dict[str, Any] = {
            "run_timestamp": datetime.now(timezone.utc).isoformat(),
            "input_file": os.path.abspath(resolved_input),
            "execution_time_seconds": elapsed_seconds,
            "metrics": metrics_dict,
            "route_aggregations": route_stats,
            "peak_hours": peak_hours,
            "samples": {
                "cleaned": cleaned_sample,
                "quarantine": quarantine_sample,
            },
        }

        os.makedirs(os.path.dirname(os.path.abspath(metrics_path)), exist_ok=True)
        with open(metrics_path, mode="w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)

        return report
    finally:
        sc.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Spark RDD Public Transit Cleaning & Analytics Pipeline."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help="Path to raw CSV input file (defaults to newest CSV in data/raw)",
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/spark_config.yaml",
        help="Path to spark_config.yaml",
    )
    args = parser.parse_args()

    report = run_pipeline(input_path=args.input, config_path=args.config)
    m = report["metrics"]
    print(
        f"Pipeline completed in {report['execution_time_seconds']}s | "
        f"Total={m['total_records']} Valid={m['valid_records']} "
        f"Duplicates={m['duplicates_removed']} Quarantined={m['quarantined_records']} "
        f"Quality={m['data_quality_score']}%"
    )


if __name__ == "__main__":
    main()
