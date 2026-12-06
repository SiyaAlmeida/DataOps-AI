FROM apache/airflow:2.10.5-python3.12

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && arch="$(dpkg --print-architecture)" \
    && ln -s "/usr/lib/jvm/java-17-openjdk-${arch}" /usr/local/openjdk-17 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN mkdir -p /opt/airflow/secrets /opt/airflow/logs

RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    "pyspark==4.0.1" \
    "dbt-core==1.11.17" \
    "dbt-postgres==1.11.0" \
    "SQLAlchemy>=2.0.25,<2.1" \
    "psycopg[binary]>=3.2,<4" \
    "pydantic-settings==2.1.0" \
    "python-dotenv>=1.0,<2" \
    "pyarrow>=17,<24" \
    "minio>=7.2,<8" \
    "kafka-python>=2.2.0,<3.0" \
    "requests>=2.31,<3" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"

ENV JAVA_HOME=/usr/local/openjdk-17
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY --chown=airflow:root backend /opt/airflow/project/backend
COPY --chown=airflow:root ingestion /opt/airflow/project/ingestion
COPY --chown=airflow:root processing /opt/airflow/project/processing
COPY --chown=airflow:root storage /opt/airflow/project/storage
COPY --chown=airflow:root orchestration /opt/airflow/project/orchestration
