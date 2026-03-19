FROM apache/airflow:3.0.1-python3.12

USER root
RUN mkdir -p /opt/airflow/source /opt/airflow/bronze /opt/airflow/staging /opt/airflow/config
RUN chown -R airflow:root /opt/airflow/source /opt/airflow/bronze /opt/airflow/staging /opt/airflow/config

USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
