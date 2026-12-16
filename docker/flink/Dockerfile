# Resolve Parquet runtime dependencies outside the final Flink image.
FROM maven:3.9-eclipse-temurin-17 AS parquet-deps

COPY pom.xml /tmp/pom.xml

RUN mvn -B -f /tmp/pom.xml \
    dependency:copy-dependencies \
    -DincludeScope=runtime \
    -DexcludeGroupIds=org.apache.hadoop,org.apache.flink,org.slf4j,com.google.code.findbugs \
    -DoutputDirectory=/opt/parquet-deps


# Final Flink runtime image.
FROM apache/flink:2.3.1-java17

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        passwd \
        python3 \
        python3-venv \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 100 users 2>/dev/null || true \
    && useradd --uid 1001 --gid 100 --create-home --shell /bin/bash hadoop

RUN python3 -m venv /opt/pyflink-venv \
    && /opt/pyflink-venv/bin/pip install --no-cache-dir \
        apache-flink==2.3.1

# Keep the existing Hadoop client version.
RUN set -eux; \
    curl -fsSL \
      https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-api/3.5.0/hadoop-client-api-3.5.0.jar \
      -o /opt/flink/lib/hadoop-client-api-3.5.0.jar; \
    curl -fsSL \
      https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.5.0/hadoop-client-runtime-3.5.0.jar \
      -o /opt/flink/lib/hadoop-client-runtime-3.5.0.jar; \
    curl -fsSL \
      https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/5.1.0-2.3/flink-connector-kafka-5.1.0-2.3.jar \
      -o /opt/flink/lib/flink-connector-kafka-5.1.0-2.3.jar; \
    curl -fsSL \
      https://repo.maven.apache.org/maven2/org/apache/flink/flink-parquet/2.3.1/flink-parquet-2.3.1.jar \
      -o /opt/flink/lib/flink-parquet-2.3.1.jar; \
    curl -fsSL \
      https://repo.maven.apache.org/maven2/org/apache/flink/flink-hadoop-fs/2.3.1/flink-hadoop-fs-2.3.1.jar \
      -o /opt/flink/lib/flink-hadoop-fs-2.3.1.jar

# Add the resolved Parquet runtime dependencies.
COPY --from=parquet-deps /opt/parquet-deps/ /opt/flink/lib/

RUN mkdir -p /opt/hadoop/etc/hadoop \
    && chown -R 1001:100 /opt/flink /home/hadoop /opt/pyflink-venv

ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV PATH=/opt/pyflink-venv/bin:$PATH
ENV PYFLINK_CLIENT_EXECUTABLE=/opt/pyflink-venv/bin/python

USER 1001:100

WORKDIR /opt/flink