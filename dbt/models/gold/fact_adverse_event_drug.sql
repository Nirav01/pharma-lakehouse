{{ config(materialized='table') }}

/*
  Grain: one row per case (latest surviving version) per reported drug.
  NOT per DRUG file row - see int_faers_drug_regimens for why.

  Superseded case versions never appear. The join to the case attributes is on
  primaryid, and only the winning version of a case survives in
  silver.faers_demo, so a superseded version's drug rows simply do not join.
  Withdrawn cases were removed upstream in silver. Neither filter is repeated
  here - doing the same thing in two places gives it two chances to disagree.

  The drug join uses the SCD2 validity window, so an event resolves to the drug
  version current when the event happened, not the version current now. Events
  with no usable date fall back to the current version and say so in
  drug_key_resolution rather than pretending.

  The heavy aggregations live in intermediate models rather than in CTEs here.
  As a single pipeline this model exhausted DuckDB's allocator on 15M drug rows;
  staging the aggregations keeps peak memory bounded.
*/

with events as (

    select
        d.primaryid,
        d.caseid,
        d.drug_seq,
        d.role_cod,
        d.drugname,
        d.prod_ai,
        d.primary_route,
        d.route_variant_count,
        d.primary_dose_form,
        d.dose_form_variant_count,
        d.source_regimen_rows,
        c.caseversion,
        c.event_date,
        c.event_date_precision,
        c.event_month,
        c.reporter_country,
        c.occr_country,
        c.sex,
        c.age,
        c.age_cod,
        c.rept_cod,
        c.is_serious,
        c.is_death,
        c.outcome_codes,
        c.reaction_count,
        nm.product_ndc,
        coalesce(nm.match_method, 'unmatched') as match_method
    from {{ ref('int_faers_drug_regimens') }} d
    inner join {{ ref('int_faers_case_attributes') }} c
        on  d.primaryid = c.primaryid
        and d.caseid    = c.caseid
    left join {{ source('silver', 'drug_name_map') }} nm
        on d.drugname = nm.drugname

),

-- The version of the drug current when the event happened, then a fallback to
-- the currently-current version for events with no usable date.
--
-- Joined directly rather than through a narrowed key CTE: narrowing avoids
-- carrying wide rows through the join, but paying for a self-join back onto
-- events costs far more than it saves at this size.
resolved as (

    select
        e.*,
        dd.drug_key  as drug_key_asof,
        cur.drug_key as drug_key_current
    from events e
    left join {{ ref('dim_drug') }} dd
        on  e.product_ndc  = dd.product_ndc
        and e.event_date is not null
        and e.event_date >= dd.valid_from
        and e.event_date <  dd.valid_to
        and dd.drug_key   <> '-1'
    left join {{ ref('dim_drug') }} cur
        on  e.product_ndc = cur.product_ndc
        and cur.is_current
        and cur.drug_key <> '-1'

)

select
    {{ natural_key(['caseid', 'drug_seq']) }} as adverse_event_key,
    caseid,
    primaryid,
    caseversion,
    drug_seq,
    coalesce(drug_key_asof, drug_key_current, '-1') as drug_key,
    case
        when drug_key_asof    is not null then 'as_of_event_date'
        when drug_key_current is not null then 'current_version_fallback'
        else 'unmatched'
    end as drug_key_resolution,
    coalesce(cast(strftime(event_date, '%Y%m%d') as integer), -1) as date_key,
    match_method,
    product_ndc,
    drugname,
    prod_ai,
    role_cod,
    primary_route,
    route_variant_count,
    primary_dose_form,
    dose_form_variant_count,
    source_regimen_rows,
    event_date,
    event_date_precision,
    event_month,
    reporter_country,
    occr_country,
    sex,
    age,
    age_cod,
    rept_cod,
    is_serious,
    is_death,
    outcome_codes,
    reaction_count
from resolved
