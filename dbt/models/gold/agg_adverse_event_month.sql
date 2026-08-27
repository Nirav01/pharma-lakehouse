{{ config(materialized='table') }}

/*
  Grain: event month, drug, seriousness flag, reporter country.

  Every measure is a plain count or sum, which is the entire contract. Because
  they are additive, a quarterly or annual figure is SUM() over these rows and
  never has to go back to the fact table. The singular test
  assert_aggregate_reconciles_to_fact asserts that with no tolerance.

  Deliberately absent: a distinct case count. It would be the most useful column
  here and it would quietly poison the table, because distinct counts do not add
  - a case reported in January and amended in February appears in both months,
  so summing a monthly distinct count over a quarter double counts it. Anyone
  rolling this up to a year would get a plausible, wrong number.

  Rows whose event date resolves only to a year, or not at all, cannot be placed
  in a month and are excluded here. The excluded share is measured and reported
  rather than silently dropped.
*/

select
    event_month,
    drug_key,
    is_serious,
    reporter_country,
    count(*)                                      as event_count,
    sum(case when is_death then 1 else 0 end)     as death_count,
    sum(coalesce(reaction_count, 0))              as reaction_count_total
from {{ ref('fact_adverse_event_drug') }}
where event_date_precision in ('day', 'month')
group by 1, 2, 3, 4
