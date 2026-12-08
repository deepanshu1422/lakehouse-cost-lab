# Airflow 2.x + Java 17 + PySpark (local mode) + Iceberg runtime jar.
FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
RUN [ -d "$JAVA_HOME" ] || ln -s /usr/lib/jvm/java-17-openjdk-amd64 "$JAVA_HOME"

ARG ICEBERG_VERSION=1.7.1
RUN mkdir -p /opt/jars && curl -fsSL -o /opt/jars/iceberg-spark-runtime.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar
ENV LCL_ICEBERG_JAR=/opt/jars/iceberg-spark-runtime.jar \
    LCL_ICEBERG_VERSION=${ICEBERG_VERSION}

USER airflow
# Pin against Airflow's constraints so pip does not upgrade Airflow's own deps
# (the constraints file also pins the exact pyspark 3.5.x).
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.11.txt" \
    "pyspark>=3.5,<3.6" "duckdb" "pyarrow" "numpy" "fastapi" "uvicorn"
