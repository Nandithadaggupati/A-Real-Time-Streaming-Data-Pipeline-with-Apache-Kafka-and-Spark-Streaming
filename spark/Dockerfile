FROM python:3.9-slim

USER root

# Install Java and standard utilities
RUN apt-get update && \
    apt-get install -y default-jre procps netcat-openbsd && \
    rm -rf /var/lib/apt/lists/*

# Install Python dependencies and PySpark
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir pyspark==3.5.0 -r /tmp/requirements.txt

# The application code will be mounted at /opt/spark/app via docker-compose
WORKDIR /opt/spark/app
