FROM python:3.11-slim-bookworm AS base
WORKDIR /app
RUN pip install --no-cache-dir python-dotenv==1.0.1 kafka-python==2.2.15 faker==24.0.0
COPY producer/order_producer.py .

FROM base AS publisher
COPY events.py .

FROM base AS ui
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 streamlit==1.45.1
COPY dashboard.py .

FROM base AS consumer
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl
RUN pip install --no-cache-dir pyspark==3.5.1
RUN set -e; cd /usr/local/lib/python3.11/site-packages/pyspark/jars; \
    for artifact in org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1 org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1 org/apache/kafka/kafka-clients/3.4.1 org/apache/commons/commons-pool2/2.11.1 org/postgresql/postgresql/42.7.3; do \
    name=$(basename "$(dirname "$artifact")"); curl -fsSLO --retry 3 "https://repo.maven.apache.org/maven2/$artifact/$name-${artifact##*/}.jar"; done
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
COPY events.py integrity.py stream_v2.py verify_v2.py setup/v2.sql ./
