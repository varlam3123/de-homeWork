FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential libkrb5-dev openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
USER airflow
RUN pip install --no-cache-dir \
    apache-airflow==2.10.5 \
    apache-airflow-providers-apache-hdfs==4.7.0 \
    apache-airflow-providers-apache-spark==4.11.3 \
    pyspark==3.5.3 \
    psycopg2-binary==2.9.10
