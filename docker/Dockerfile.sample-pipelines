# Runtime for the sample pipeline steps. Code is NOT baked in: it is mounted from
# ConfigMaps at /code by scripts/sync_code.sh, so code changes need no rebuild.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DUCKDB_EXTENSION_DIRECTORY=/opt/duckdb_extensions \
    PYTHONPATH=/code

RUN pip install "duckdb>=1.2,<3" "pyarrow>=16" "pandas>=2.2" "numpy>=1.26"

# Pre-install the httpfs extension so pods never download it at run time.
RUN mkdir -p /opt/duckdb_extensions \
 && python -c "import duckdb; c = duckdb.connect(); c.execute(\"SET extension_directory='/opt/duckdb_extensions'\"); c.execute('INSTALL httpfs'); c.execute('LOAD httpfs'); print('httpfs ok', duckdb.__version__)" \
 && chmod -R a+rX /opt/duckdb_extensions

WORKDIR /code
