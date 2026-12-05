"""Initialize and configure the SparkContext for the public transit RDD
pipeline using settings from config/spark_config.yaml.
"""

import os
import sys
from typing import Any

import yaml
from pyspark import SparkConf, SparkContext


def load_config(config_path: str = "config/spark_config.yaml") -> dict[str, Any]:
    """Load pipeline configuration from a YAML file."""
    with open(config_path, mode="r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def create_spark_context(config: dict[str, Any] | None = None) -> SparkContext:
    """Create or retrieve a configured SparkContext using Spark RDD settings."""
    if config is None:
        config = load_config()

    # Ensure Spark workers use the active Python interpreter (avoids WindowsApps stub).
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Prefer JDK 17+ over Java 8 if JAVA_HOME is unset on Windows
    if not os.environ.get("JAVA_HOME"):
        adoptium_dir = r"C:\Program Files\Eclipse Adoptium"
        if os.path.isdir(adoptium_dir):
            jdks = sorted(os.listdir(adoptium_dir), reverse=True)
            if jdks:
                jdk_path = os.path.join(adoptium_dir, jdks[0])
                os.environ["JAVA_HOME"] = jdk_path
                os.environ["PATH"] = os.path.join(jdk_path, "bin") + os.pathsep + os.environ.get("PATH", "")

    spark_cfg = config.get("spark", {})
    conf = (
        SparkConf()
        .setAppName(spark_cfg.get("app_name", "PublicTransitRDDPipeline"))
        .setMaster(spark_cfg.get("master", "local[1]"))
        .set("spark.executor.memory", spark_cfg.get("executor_memory", "2g"))
        .set("spark.driver.memory", spark_cfg.get("driver_memory", "2g"))
        .set("spark.python.worker.reuse", "false")
        .set("spark.python.worker.faulthandler.enabled", "true")
        .set("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true")
        .set("spark.network.timeout", "300s")
        .set("spark.driver.host", "127.0.0.1")
        .set("spark.driver.bindAddress", "127.0.0.1")
        .set(
            "spark.default.parallelism",
            str(spark_cfg.get("num_partitions", 4)),
        )
    )

    sc = SparkContext.getOrCreate(conf=conf)
    sc.setLogLevel("WARN")
    return sc
