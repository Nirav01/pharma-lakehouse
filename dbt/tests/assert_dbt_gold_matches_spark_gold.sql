/*
  Cross-engine reconciliation.

  The same star schema is built twice: incrementally by PySpark with a Delta
  MERGE, and declaratively by dbt in DuckDB from all snapshots at once. They
  read the same silver tables and should produce the same fact grain.

  Comparing on the natural key rather than the surrogate is deliberate - Spark's
  xxhash64 and DuckDB's hashing differ, so the surrogates legitimately differ
  while the rows they identify must not.

  Two independent implementations agreeing is a far stronger statement than one
  implementation passing its own tests. If this fails, one of them has a bug and
  I want to know which before either number reaches a report.
*/

with dbt_side as (
    select caseid, drug_seq from {{ ref('fact_adverse_event_drug') }}
),

spark_side as (
    select caseid, drug_seq from {{ source('gold_spark', 'fact_adverse_event_drug') }}
),

only_in_dbt as (
    select caseid, drug_seq, 'only_in_dbt' as side
    from (select * from dbt_side except select * from spark_side)
),

only_in_spark as (
    select caseid, drug_seq, 'only_in_spark' as side
    from (select * from spark_side except select * from dbt_side)
)

select * from only_in_dbt
union all
select * from only_in_spark
