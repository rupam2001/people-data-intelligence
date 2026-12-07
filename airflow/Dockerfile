# Airflow + the python packages the pipeline steps need. the project's code is NOT copied in: it's mounted at
# /opt/people-data-intelligence (docker-compose.yml), so code changes need no rebuild.
FROM apache/airflow:3.0.0

# torch from pytorch's CPU index first (no GPU in docker on a mac, and the CPU build is much smaller),
# then the rest. apache-airflow pinned in the same install so pip can't upgrade or downgrade Airflow itself
RUN pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu
COPY requirements.txt /tmp/pdi-requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.0.0" -r /tmp/pdi-requirements.txt
