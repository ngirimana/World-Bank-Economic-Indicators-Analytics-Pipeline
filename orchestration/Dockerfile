FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
        git \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy orchestration definitions
COPY definitions.py /app/definitions.py

# Ingestion code is mounted at /ingestion via docker-compose volume.
# dbt project is mounted at /dbt via docker-compose volume.

ENV DAGSTER_HOME=/dagster_home
RUN mkdir -p /dagster_home

EXPOSE 3000

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-f", "/app/definitions.py"]
