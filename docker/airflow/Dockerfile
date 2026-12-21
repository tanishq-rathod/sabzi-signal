# The official Airflow image plus the libraries the pipeline code needs.
FROM apache/airflow:3.4.1

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
