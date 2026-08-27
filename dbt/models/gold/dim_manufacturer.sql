{{ config(materialized='table') }}

/*
  Grain: one row per normalised manufacturer name. Type 1 - latest wins.

  Two sources feed this. NDC labeler_name is the labeler, which is usually but
  not always the manufacturer; Part D spending carries Mftr_Name. Neither covers
  the space alone, and the normalised key is what merges them.

  raw_name_variants is kept rather than discarded. It is the evidence for how
  aggressive the normalisation was, and the first thing I would look at if two
  companies turned out to have been wrongly merged into one.
*/

with ndc as (

    select
        labeler_key   as manufacturer_key_nat,
        labeler_name  as raw_name,
        'ndc_labeler' as source
    from {{ source('silver', 'drug_reference') }}
    where labeler_key is not null and trim(labeler_key) <> ''

),

partd as (

    select
        manufacturer_match_key as manufacturer_key_nat,
        mftr_name         as raw_name,
        'partd_spending'  as source
    from {{ source('silver', 'partd_spending') }}
    where manufacturer_key is not null and trim(manufacturer_key) <> ''

),

combined as (
    select * from ndc
    union all
    select * from partd
)

select
    manufacturer_key_nat                                  as manufacturer_key,
    manufacturer_key_nat,
    min(raw_name)                                         as manufacturer_name,
    list_sort(list_distinct(list(raw_name)))              as raw_name_variants,
    list_sort(list_distinct(list(source)))                as sources,
    count(distinct raw_name)                              as raw_variant_count
from combined
group by manufacturer_key_nat

union all

select '-1', 'UNKNOWN', 'UNKNOWN', null, null, 0
