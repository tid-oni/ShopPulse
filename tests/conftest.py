"""Session Spark locale pour les tests (aucun accès à Kafka, MinIO ni PostgreSQL)."""
import os

import pytest

os.environ.setdefault("PSEUDO_SALT", "sel-de-test")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("shoppulse-tests")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
