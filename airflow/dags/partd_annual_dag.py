"""Medicare Part D annual ingestion, bronze and silver.

Separate from the FAERS DAG entirely, because Part D is annual and FAERS is
quarterly. Expressing two cadences in a single schedule interval means one of
them is being misrepresented - you either run the annual job four times a year
for no reason, or you run the quarterly job once a year and lose three quarters.
Two DAGs and an explicit trigger into gold is the honest shape.

Same idempotency mechanism as the FAERS DAG: the data year comes from
`logical_date`, and every write is partition-scoped with replaceWhere on
`_data_year`.

One quirk worth knowing: `Medicare Part D Spending by Drug` publishes a single
multi-year file rather than one file per year, so the download resolver finds
nothing for a given year and skips it rather than failing. That is expected
behaviour, not a broken task.
"""
from __future__ import annotations

from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

# Derived from this file's own location rather than hardcoded, so the DAGs
# work from any checkout: airflow/dags/<file> -> parents[2] is the repo root.
REPO = str(Path(__file__).resolve().parents[2])
RUN = f"cd {REPO} && source scripts/env.sh &&"

DEFAULT_ARGS = {
    "owner": "nirav",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=10),
}


@dag(
    dag_id="partd_annual",
    description="CMS Part D annual extracts -> bronze -> silver",
    schedule="@yearly",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["pharma", "partd", "bronze", "silver"],
)
def partd_annual():

    @task
    def data_year(logical_date=None) -> str:
        """CMS publishes a data year roughly 18 months in arrears, but the
        partition is still named for the year the run covers - the lag is a
        property of the source, not of the partition key."""
        y = str(logical_date.year)
        print(f"logical_date {logical_date} -> data_year {y}")
        return y

    y = data_year()
    year_ref = "{{ ti.xcom_pull(task_ids='data_year') }}"

    download = BashOperator(
        task_id="download_partd",
        bash_command=f"{RUN} python ingest/download_partd.py --year {year_ref}",
    )

    land_bronze = BashOperator(
        task_id="land_bronze_partd",
        bash_command=f"{RUN} python src/bronze/land_partd.py --year {year_ref}",
    )

    dq_bronze = BashOperator(
        task_id="dq_bronze",
        bash_command=f"{RUN} python dq/run_checks.py --layer bronze "
                     f"--scope {year_ref} --logical-date {{{{ ds }}}}",
    )

    clean_silver = BashOperator(
        task_id="clean_silver_partd",
        bash_command=f"{RUN} python src/silver/clean_partd.py --year {year_ref}",
    )

    dq_silver = BashOperator(
        task_id="dq_silver",
        bash_command=f"{RUN} python dq/run_checks.py --layer silver "
                     f"--logical-date {{{{ ds }}}}",
    )

    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold_rebuild",
        trigger_dag_id="gold_rebuild",
        wait_for_completion=False,
    )

    exception_report = BashOperator(
        task_id="publish_exception_report",
        bash_command=f"{RUN} python dq/exception_report.py --logical-date {{{{ ds }}}}",
        trigger_rule="all_done",
    )

    y >> download >> land_bronze >> dq_bronze >> clean_silver >> dq_silver
    dq_silver >> trigger_gold
    [dq_bronze, dq_silver] >> exception_report


partd_annual()
