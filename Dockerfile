FROM apache/airflow:2.8.1-python3.11

USER root
# Install Java JRE which is required for PySpark spark-submit client
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER airflow
# Copy requirements.txt to container
COPY requirements.txt /requirements.txt

# Install all requirements pre-baked into the image
RUN pip install --no-cache-dir --user -r /requirements.txt
