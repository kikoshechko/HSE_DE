FROM apache/airflow:3.4.0

# dbt ставлю в отдельное окружение, чтобы его зависимости не конфликтовали с Airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
