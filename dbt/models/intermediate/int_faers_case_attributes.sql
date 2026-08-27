{{ config(materialized='table', schema='intermediate') }}

/*
  Per case-version attributes: seriousness, outcome codes, reaction count.

  Materialised separately so the fact model joins two small pre-aggregated
  tables rather than aggregating OUTC and REAC inline while also doing
  everything else.
*/

with outcomes as (

    select
        primaryid,
        list_sort(list_distinct(list(upper(trim(outc_cod))))) as outcome_codes,
        -- OT excluded on purpose: FAERS's catch-all "other serious" bucket.
        -- Counting it would inflate the serious share substantially.
        bool_or(upper(trim(outc_cod)) in ('DE','LT','HO','DS','CA','RI')) as is_serious,
        bool_or(upper(trim(outc_cod)) = 'DE') as is_death
    from {{ source('silver', 'faers_outc') }}
    group by primaryid

),

reactions as (

    select primaryid, count(*) as reaction_count
    from {{ source('silver', 'faers_reac') }}
    group by primaryid

)

select
    d.primaryid,
    d.caseid,
    d.caseversion,
    d.event_date,
    d.event_date_precision,
    d.event_month,
    d.reporter_country,
    d.occr_country,
    d.sex,
    d.age,
    d.age_cod,
    d.rept_cod,
    coalesce(o.is_serious, false) as is_serious,
    coalesce(o.is_death, false)   as is_death,
    o.outcome_codes,
    r.reaction_count
from {{ source('silver', 'faers_demo') }} d
left join outcomes  o on d.primaryid = o.primaryid
left join reactions r on d.primaryid = r.primaryid
