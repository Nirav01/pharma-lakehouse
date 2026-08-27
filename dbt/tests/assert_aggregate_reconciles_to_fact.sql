/*
  The additivity contract, stated as a test.

  agg_adverse_event_month is built from counts and sums only, so SUM(event_count)
  must equal the number of dateable fact rows exactly. Not approximately - a
  percentage tolerance here would just be a way of not finding out.

  If this fails, the aggregate is a lie and nothing in the numbers themselves
  would reveal it: totals would look completely plausible and be wrong.
*/

with agg as (
    select sum(event_count) as n from {{ ref('agg_adverse_event_month') }}
),

fct as (
    select count(*) as n
    from {{ ref('fact_adverse_event_drug') }}
    where event_date_precision in ('day', 'month')
)

select
    agg.n as aggregate_sum,
    fct.n as fact_rows,
    agg.n - fct.n as difference
from agg
cross join fct
where agg.n is distinct from fct.n
