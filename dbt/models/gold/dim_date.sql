{{ config(materialized='table') }}

/*
  Generated calendar. No source system, so nothing to conform - but it still
  gets an unknown member, because a fact whose event date could not be resolved
  still needs a valid foreign key to point at.

  The range covers the data rather than a round number. Observed FAERS event
  dates run 1968-01-01 (the floor enforced in src/silver/dates.py) to 2029-10-01
  (a reporter typo that is still a valid date). Starting this at 2010 orphaned
  52,463 fact rows, which the relationships test in schema.yml caught.
*/

with days as (
    select unnest(generate_series(date '1968-01-01', date '2035-12-31',
                                  interval 1 day))::date as full_date
)

select
    cast(strftime(full_date, '%Y%m%d') as integer) as date_key,
    full_date,
    year(full_date)                                as year,
    quarter(full_date)                             as quarter,
    month(full_date)                               as month,
    strftime(full_date, '%B')                      as month_name,
    day(full_date)                                 as day_of_month,
    dayofweek(full_date)                           as day_of_week,
    strftime(full_date, '%A')                      as day_name,
    week(full_date)                                as week_of_year,
    strftime(full_date, '%Y-%m')                   as year_month,
    concat(year(full_date), 'Q', quarter(full_date)) as year_quarter,
    dayofweek(full_date) in (0, 6)                 as is_weekend
from days

union all

select -1, null, null, null, null, null, null, null, null, null,
       'UNKNOWN', null, null
