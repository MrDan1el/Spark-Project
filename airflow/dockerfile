# Включаем BuildKit для лучшего кеширования
# syntax=docker/dockerfile:1.7

FROM apache/airflow:2.10.4-python3.12

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Копируем модифицированный constraint-файл внутрь образа
COPY constraints-2.10.4.txt /tmp/constraints-2.10.4.txt
COPY requirements.txt /tmp/requirements.txt

# JAR-зависимости запекаем в образ.
RUN mkdir -p /opt/spark-jars && cd /opt/spark-jars && \
    curl -fSL -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar && \
    curl -fSL -O https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar && \
    curl -fSL -O https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar && \
    curl -fSL -O https://repo1.maven.org/maven2/org/wildfly/openssl/wildfly-openssl/2.2.5.Final/wildfly-openssl-2.2.5.Final.jar && \
    curl -fSL -O https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.9.8/clickhouse-jdbc-0.9.8-all.jar && \
    curl -fSL -O https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar

# Устанавливаем зависимости с кешированием pip
RUN --mount=type=cache,target=/pip-cache \
    PIP_CACHE_DIR=/pip-cache \
    python3 -m pip install \
    --constraint /tmp/constraints-2.10.4.txt \
    -r /tmp/requirements.txt

USER airflow