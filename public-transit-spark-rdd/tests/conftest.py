"""Pytest configuration for Spark RDD tests on Windows."""

import os
import sys


def pytest_configure(config):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    if not os.environ.get("JAVA_HOME"):
        adoptium_dir = r"C:\Program Files\Eclipse Adoptium"
        if os.path.isdir(adoptium_dir):
            jdks = sorted(os.listdir(adoptium_dir), reverse=True)
            if jdks:
                jdk_path = os.path.join(adoptium_dir, jdks[0])
                os.environ["JAVA_HOME"] = jdk_path
                os.environ["PATH"] = os.path.join(jdk_path, "bin") + os.pathsep + os.environ.get("PATH", "")
