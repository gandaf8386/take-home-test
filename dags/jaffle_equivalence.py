"""On demand (or from CI): prove the incremental build equals a full refresh.

Rebuilds everything from raw into the *_shadow schemas with --full-refresh, then runs the
tag:equivalence tests, which compare every incremental relation with its shadow copy.
Run it after jaffle_pipeline has loaded the data you want to check.
"""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PRE = "set -euo pipefail; cd $DBT_PROJECT_DIR; "
DBT = "$DBT_VENV/bin/dbt --no-use-colors"
LOG = "$BUILD_OUTPUT_DIR"

with DAG(
    dag_id="jaffle_equivalence",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["jaffle_shop", "dbt"],
) as dag:
    full_refresh_shadow = BashOperator(
        task_id="full_refresh_shadow",
        bash_command=PRE
        + f"[ -d dbt_packages/dbt_utils ] || {DBT} deps; "
        + f"{DBT} build --full-refresh --target shadow --exclude tag:equivalence "
        + f"--exclude-resource-type unit_test 2>&1 | tee {LOG}/full_refresh_shadow.log",
    )
    equivalence_check = BashOperator(
        task_id="equivalence_check",
        bash_command=PRE + f"{DBT} test --select tag:equivalence 2>&1 | tee {LOG}/equivalence.log",
    )

    full_refresh_shadow >> equivalence_check
