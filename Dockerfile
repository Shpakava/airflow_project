
FROM apache/airflow:2.8.2-python3.10

USER root

USER airflow

COPY requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir -r /tmp/requirements.txt