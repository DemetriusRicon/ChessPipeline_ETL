FROM apache/airflow:2.9.2-python3.11

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Módulos do projeto (src/ é montado em /opt/airflow/src)
ENV PYTHONPATH="/opt/airflow/src:${PYTHONPATH}"
