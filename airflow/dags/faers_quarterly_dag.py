"""FAERS quarterly ingestion, bronze and silver.

Schedule: quarterly, with catchup enabled, so a backfill across the eight
quarters is just a range of scheduled runs rather than a special mode.

## Idempotency, concretely

"Idempotent" is a word anyone can type, so here is the actual mechanism.

Every task derives the quarter it processes from `logical_date`, never from
`now()`. `to_quarter(logical_date)` is a pure function of the run's interval, so
the same run always targets the same partition however many times it executes.

Every write is `mode("overwrite")` plus `option("replaceWhere", "_ingest_quarter
= '<quarter>'")`. Delta rewrites only the files matching that predicate, so
re-running 2024Q2 rewrites 2024Q2 and leaves the other seven quarters untouched.

The silver task is different and worth calling out: `silver.faers_demo` is
maintained by a MERGE keyed on caseid that updates only when the incoming
caseversion is strictly higher. That is idempotent by a different route -
replaying a quarter cannot change anything, because no version is strictly
greater than itself.

The deletion step next to it was NOT replay-safe, and the first backfill of this
DAG is what found that. It applied only the withdrawal list belonging to the
quarter being processed, so replaying an old quarter re-inserted cases that
later quarters had retracted - 3,560 of them, caught by DQ13. Withdrawal is
monotonic, so it now applies every delete list ever landed.

The lesson worth keeping: idempotency is a property of each operation, not of a
job. Two operations sat in the same function and only one of them had it.

`tests/smoke_spark_delta.py` asserts the replaceWhere behaviour rather than
assuming it, and the DQ gates catch the rest.

## Why FAERS has its own DAG

FAERS is quarterly, Part D is annual. Expressing two cadences in one schedule
interval means one of them is wrong, so Part D gets `partd_annual_dag.py` and
gold gets its own DAG triggered by either.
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
    "retry_delay": pendulum.duration(minutes=5),
}


def to_quarter(logical_date) -> str:
    """Map a run's logical date to the FAERS quarter it covers.

    Derived from logical_date, never from the wall clock. This is the single
    line that makes the whole DAG backfillable: a backfill is just a rerun with
    an old date, and a task that asks what time it is now cannot be backfilled.
    """
    return f"{logical_date.year}Q{(logical_date.month - 1) // 3 + 1}"


@dag(
    dag_id="faers_quarterly",
    description="FAERS quarterly extract -> bronze -> silver",
    schedule="@quarterly",
    start_date=pendulum.datetime(2024, 4, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,          # one Spark driver at a time on a single machine
    default_args=DEFAULT_ARGS,
    tags=["pharma", "faers", "bronze", "silver"],
)
def faers_quarterly():

    @task
    def quarter(logical_date=None) -> str:
        q = to_quarter(logical_date)
        print(f"logical_date {logical_date} -> quarter {q}")
        return q

    q = quarter()

    download = BashOperator(
        task_id="download_faers",
        bash_command=f"{RUN} python ingest/download_faers.py --quarters {{{{ ti.xcom_pull(task_ids='quarter') }}}}",
    )

    land_bronze = BashOperator(
        task_id="land_bronze_faers",
        bash_command=f"{RUN} python src/bronze/land_faers.py --quarter {{{{ ti.xcom_pull(task_ids='quarter') }}}}",
    )

    # Gate: a bronze failure must stop silver, or bad data propagates.
    dq_bronze = BashOperator(
        task_id="dq_bronze",
        bash_command=f"{RUN} python dq/run_checks.py --layer bronze "
                     f"--scope {{{{ ti.xcom_pull(task_ids='quarter') }}}} "
                     f"--logical-date {{{{ ds }}}}",
    )

    clean_silver = BashOperator(
        task_id="clean_silver_faers",
        bash_command=f"{RUN} python src/silver/clean_faers.py --quarter {{{{ ti.xcom_pull(task_ids='quarter') }}}}",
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

    # Runs whatever happened upstream. A failed run is exactly the run whose
    # evidence I want written down, and a report that only exists for successful
    # runs documents nothing worth documenting.
    exception_report = BashOperator(
        task_id="publish_exception_report",
        bash_command=f"{RUN} python dq/exception_report.py --logical-date {{{{ ds }}}}",
        trigger_rule="all_done",
    )

    q >> download >> land_bronze >> dq_bronze >> clean_silver >> dq_silver
    dq_silver >> trigger_gold
    [dq_bronze, dq_silver] >> exception_report


faers_quarterly()
