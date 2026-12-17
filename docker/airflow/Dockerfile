FROM apache/airflow:3.4.1-python3.12

# dbt and the loader run in their own virtualenv.
# Installing them into Airflow's environment fights Airflow's pinned constraints
# (shared deps like jinja2, protobuf, sqlalchemy), so we keep the two apart.
# Tasks call ${DBT_VENV}/bin/dbt and ${DBT_VENV}/bin/python explicitly.
ENV DBT_VENV=/home/airflow/dbt-venv

COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

RUN python -m venv "${DBT_VENV}" \
 && "${DBT_VENV}/bin/pip" install --no-cache-dir --upgrade pip \
 && "${DBT_VENV}/bin/pip" install --no-cache-dir -r /tmp/requirements.txt \
 && "${DBT_VENV}/bin/dbt" --version
