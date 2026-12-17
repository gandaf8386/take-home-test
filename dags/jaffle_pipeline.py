"""Production pipeline: every 5 minutes, load whatever was dropped in the landing folder, then build.

  check_landing  -> skip the run when the landing folder holds no CSV
  load_landing   -> load each CSV into raw (append-only; content already loaded is skipped) and move it
                    to landing/processed/<label>/; prints the label for the next task
  dbt_build      -> incremental dbt build + tests, then unit tests; log in build_output/<label>.log

Trigger with conf {"label": "batch_1"} to name the drop; scheduled runs use a UTC timestamp.
"""
import os
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, Param

PRE = "set -euo pipefail; cd $DBT_PROJECT_DIR; "
DBT = "$DBT_VENV/bin/dbt --no-use-colors"
LOAD = "$DBT_VENV/bin/python /opt/airflow/scripts/load_raw.py"


def landing_has_files() -> bool:
    return any(Path(os.environ["LANDING_DIR"]).glob("*.csv"))


with DAG(
    dag_id="jaffle_pipeline",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"label": Param("", type="string", description="Name of this drop; empty = UTC timestamp")},
    tags=["jaffle_shop", "dbt"],
) as dag:
    check_landing = ShortCircuitOperator(task_id="check_landing", python_callable=landing_has_files)

    load_landing = BashOperator(
        task_id="load_landing",
        bash_command=PRE
        + 'LABEL="{{ params.label }}"; LABEL="${LABEL:-$(date -u +%Y%m%dT%H%M%SZ)}"; '
        + f'{LOAD} --landing --label "$LABEL" >&2; echo "$LABEL"',
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=PRE
        + "LOG=$BUILD_OUTPUT_DIR/{{ ti.xcom_pull(task_ids='load_landing') }}.log; "
        + f"[ -d dbt_packages/dbt_utils ] || {DBT} deps; "
        + f"{{ {DBT} build --exclude tag:equivalence --exclude-resource-type unit_test; "
        + f'{DBT} test --resource-type unit_test; }} 2>&1 | tee "$LOG"',
    )

    check_landing >> load_landing >> dbt_build
