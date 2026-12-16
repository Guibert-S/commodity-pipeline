# Official Airflow image + the libraries our pipeline code needs.
FROM apache/airflow:3.4.1-python3.12

COPY requirements-airflow.txt /requirements-airflow.txt

# Re-stating "apache-airflow==<version>" pins Airflow: installing our libraries
# can never silently upgrade or downgrade Airflow itself.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements-airflow.txt

# Lesson 18 - bake the pipeline code into the image, so Kubernetes task pods have it
# (docker-compose mounts the same folders on top for live editing).
COPY src /opt/airflow/src
COPY sql/migrations /opt/airflow/sql/migrations
