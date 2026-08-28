"""Rebuild the gold star schema, then test and document it.

Triggered by either upstream DAG rather than scheduled on its own clock. Gold
depends on both FAERS (quarterly) and Part D (annual), and inventing a third
cadence for it would just mean rebuilding on a timetable unrelated to when its
inputs actually changed.

The order matters and is not arbitrary:

    dims -> scd2_dim_drug -> facts -> aggregates

Dimensions must exist before facts, because a fact resolves its foreign keys
against them. dim_drug specifically must be built before the adverse event fact,
because that fact joins on the SCD2 validity window to pick the drug version
current at the event date - not the version current now.

Aggregates come last because they are derived from the fact and reconcile
against it. DQ10 asserts that reconciliation with no tolerance.

dbt runs after the Spark builds, not instead of them: PySpark owns the heavy
distributed work, dbt owns the SQL modelling, testing and lineage on top.
"""
from __future__ import annotations

from pathlib import Path

import pendulum
from airflow.decorators import dag
from airflow.operators.bash import BashOperator

# Derived from this file's own location rather than hardcoded, so the DAGs
# work from any checkout: airflow/dags/<file> -> parents[2] is the repo root.
REPO = str(Path(__file__).resolve().parents[2])
RUN = f"cd {REPO} && source scripts/env.sh &&"

DEFAULT_ARGS = {
    "owner": "nirav",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=5),
}


@dag(
    dag_id="gold_rebuild",
    description="gold dimensions, SCD2, facts, aggregates, dbt and gold DQ",
    schedule=None,              # triggered by faers_quarterly / partd_annual
    start_date=pendulum.datetime(2024, 4, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["pharma", "gold", "dbt", "dq"],
)
def gold_rebuild():

    drug_reference = BashOperator(
        task_id="build_drug_reference",
        bash_command=f"{RUN} python src/silver/drug_reference.py",
    )

    # The RxNav lookup is cached on disk, so this is cheap on a rerun and only
    # hits the API for names it has never seen.
    rxnav = BashOperator(
        task_id="rxnav_lookup",
        bash_command=f"{RUN} python ingest/rxnav_lookup.py "
                     f"--input $LAKEHOUSE_DATA/rxnav/unmatched_terms.txt || true",
    )

    normalise = BashOperator(
        task_id="normalise_drug_names",
        bash_command=f"{RUN} python src/silver/normalise_drugs.py --rxnav",
    )

    dims = BashOperator(
        task_id="build_dims",
        bash_command=f"{RUN} python src/gold/build_dims.py",
    )

    scd2 = BashOperator(
        task_id="scd2_dim_drug",
        bash_command=f"{RUN} python src/gold/scd2_dim_drug.py",
    )

    facts = BashOperator(
        task_id="build_facts",
        bash_command=f"{RUN} python src/gold/build_facts.py",
    )

    aggregates = BashOperator(
        task_id="build_aggregates",
        bash_command=f"{RUN} python src/gold/build_aggregates.py",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {REPO}/dbt && source ../scripts/env.sh && dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {REPO}/dbt && source ../scripts/env.sh && dbt test",
    )

    dq_gold = BashOperator(
        task_id="dq_gold",
        bash_command=f"{RUN} python dq/run_checks.py --layer gold "
                     f"--logical-date {{{{ ds }}}}",
    )

    exception_report = BashOperator(
        task_id="publish_exception_report",
        bash_command=f"{RUN} python dq/exception_report.py --logical-date {{{{ ds }}}}",
        trigger_rule="all_done",
    )

    drug_reference >> normalise >> dims >> scd2 >> facts >> aggregates
    normalise >> rxnav          # residual terms feed the next run's cache
    aggregates >> dbt_run >> dbt_test >> dq_gold >> exception_report


gold_rebuild()
