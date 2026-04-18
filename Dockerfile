FROM apache/airflow:2.10.4-python3.12

# Install the meddiagnose-ml package (used by MedGemma operator plugin)
RUN pip install --no-cache-dir git+https://github.com/AngadBindra46/meddiagnose-ml.git

COPY dags/ /opt/airflow/dags/
COPY plugins/ /opt/airflow/plugins/
