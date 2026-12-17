
FROM apache/airflow:3.4.1

USER root

# Install Java 21
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

# Install data engineering dependencies
RUN pip install --no-cache-dir \
    "pyspark==4.3.0" \
    "pandas<3.0" \
    pyarrow \
    numpy
