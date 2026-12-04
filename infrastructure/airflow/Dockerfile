# DataLakeX custom Apache Airflow image

FROM apache/airflow:3.4.0-python3.12

USER airflow

# Install DataLakeX runtime dependencies.
RUN pip install --no-cache-dir \
    "numpy==2.1.3" \
    "pandas==2.2.3" \
    "pyarrow==18.1.0" \
    "psycopg[binary]==3.2.9" \
    "psycopg2-binary==2.9.10" \
    "python-dotenv==1.2.2" \
    "duckdb==1.4.3"
