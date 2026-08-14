# WD Dashboard -- sample-data ingestion image.
#
# Builds a minimal image that can run the local CSV ingestion pipeline
# (python scripts/run_sample_pipeline.py) and its tests. It does not
# install Airflow, dbt, or any Snowflake driver -- those belong to the
# future integration stages and are installed separately via the
# optional dependency groups in pyproject.toml when needed.

FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml ./
COPY ingestion ./ingestion
COPY scripts ./scripts
COPY tests ./tests
COPY data/sample ./data/sample

RUN pip install --no-cache-dir .[dev]

RUN mkdir -p data/processed

CMD ["python", "scripts/run_sample_pipeline.py"]
