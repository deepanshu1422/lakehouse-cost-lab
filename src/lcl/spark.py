"""SparkSession factory wired to a local Iceberg Hadoop catalog on the filesystem."""
from __future__ import annotations

import os

from . import config

SPARK_VERSION = "3.5"
ICEBERG_VERSION = os.environ.get("LCL_ICEBERG_VERSION", "1.7.1")
ICEBERG_PACKAGE = f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_VERSION}_2.12:{ICEBERG_VERSION}"


def _ensure_java() -> None:
    """Homebrew's openjdk@17 is keg-only (not on PATH); use it when JAVA_HOME is unset."""
    if os.environ.get("JAVA_HOME"):
        return
    for cand in ("/opt/homebrew/opt/openjdk@17", "/usr/local/opt/openjdk@17"):
        if os.path.isdir(cand):
            os.environ["JAVA_HOME"] = cand
            os.environ["PATH"] = f"{cand}/bin:{os.environ.get('PATH', '')}"
            return


def get_spark(app: str = "lakehouse-cost-lab", cores: str | None = None, memory: str | None = None):
    from pyspark.sql import SparkSession

    _ensure_java()
    cores = cores or os.environ.get("LCL_SPARK_CORES", "*")
    memory = memory or os.environ.get("LCL_SPARK_MEMORY", "8g")
    config.WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app)
        .master(f"local[{cores}]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{config.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{config.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{config.CATALOG}.warehouse", str(config.WAREHOUSE_DIR))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("LCL_SHUFFLE_PARTITIONS", "64"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.appStateStore.asyncTracking.enable", "false")
        # Iceberg's Arrow-based vectorized Parquet reader corrupted JVM memory
        # (SIGSEGV in C1-compiled VectorizedDictionaryEncodedParquetValuesReader)
        # on macOS 27 / arm64 with both JDK 17 and 21. The row-based reader is
        # stable; it is slower in absolute terms but the same for every layout.
        .config("spark.sql.iceberg.vectorization.enabled",
                os.environ.get("LCL_ICEBERG_VECTORIZATION", "false"))
        .config("spark.driver.extraJavaOptions", "-XX:+UseG1GC")
    )
    jar = os.environ.get("LCL_ICEBERG_JAR")  # pre-downloaded (Docker image); else fetch from Maven
    builder = builder.config("spark.jars", jar) if jar else builder.config("spark.jars.packages", ICEBERG_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
