{{ config(materialized='table') }}

/*
  Grain: one row per prescriber NPI. Type 1 - the latest data year wins.

  Type 1 rather than type 2 because nothing downstream asks what a prescriber's
  city or specialty was at the time of a claim. Tracking that history would be
  cost with no consumer. dim_drug is type 2 precisely because it does have one:
  an adverse event must attribute to the manufacturer as it was at the time.

  Written with arg_max rather than row_number() over a window. Both express
  "latest row per NPI", but the window has to sort 54 million rows and holds the
  whole partition in memory - it exhausted DuckDB's allocator here. arg_max is a
  plain grouped aggregate, so it spills, and it says what it means more directly.
*/

with source_rows as (

    select
        prscrbr_npi,
        cast(_data_year as integer) as data_year,
        prscrbr_last_org_name,
        prscrbr_first_name,
        prscrbr_city,
        prscrbr_state_abrvtn,
        prscrbr_state_fips,
        prscrbr_type
    from {{ source('silver', 'partd_prescriber_drug') }}
    where prscrbr_npi is not null

)

select
    cast(prscrbr_npi as varchar)                        as prescriber_key,
    prscrbr_npi                                         as npi,
    arg_max(prscrbr_last_org_name, data_year)           as last_or_org_name,
    arg_max(prscrbr_first_name,   data_year)            as first_name,
    arg_max(prscrbr_city,         data_year)            as city,
    arg_max(prscrbr_state_abrvtn, data_year)            as state,
    arg_max(prscrbr_state_fips,   data_year)            as state_fips,
    arg_max(prscrbr_type,         data_year)            as prescriber_type,
    min(data_year)                                      as first_seen_year,
    max(data_year)                                      as last_seen_year
from source_rows
group by prscrbr_npi

union all

select '-1', null, 'UNKNOWN', null, null, null, null, null, null, null
