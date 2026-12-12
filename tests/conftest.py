"""Shared pytest fixtures: one small local Spark session for the whole test run."""

import os
import sys

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    # Use the same Python interpreter for Spark workers as for pytest (matters on Windows).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("energidata-tests")
        .config("spark.sql.session.timeZone", "UTC")  # same as the notebooks
        .config("spark.sql.ansi.enabled", "true")  # same as Databricks serverless
        # Tiny test data: switch off features that only pay off on large data, to keep tests fast.
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
