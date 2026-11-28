# Airflow image + the packages our src/ code needs.
# Built once by `docker compose build`; rebuild after changing requirements.txt.
FROM apache/airflow:3.3.2-python3.12

COPY requirements.txt /requirements.txt

# Pinning apache-airflow in the same install stops pip from up/downgrading it.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
