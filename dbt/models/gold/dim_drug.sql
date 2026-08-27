{{
  config(
    materialized = 'table',
    unique_key = 'drug_key',
  )
}}

/*
  dim_drug, SCD type 2, built in SQL from the stack of NDC snapshots.

  The Spark implementation (src/gold/scd2_dim_drug.py) maintains this
  incrementally with a Delta MERGE, because that is what a real pipeline does
  when a new snapshot lands. This model rebuilds the same dimension declaratively
  from all snapshots at once, which is what dbt is good at - and having both
  means the singular test in tests/ can reconcile them against each other. Two
  independent implementations agreeing is a much stronger statement than one
  implementation passing its own tests.

  Validity intervals are half-open, [valid_from, valid_to), matching the Spark
  build: a version superseded on date D ends at D and its replacement starts at
  D. The containment test is uniformly `valid_from <= d AND d < valid_to`.
*/

with snapshots as (

    select
        product_ndc,
        _snapshot_date::date                        as snapshot_date,
        brand_name,
        generic_name,
        labeler_name,
        dosage_form,
        route,
        marketing_category,
        marketing_end_date,
        product_type,
        application_number,
        marketing_start_date,
        rxcui,
        spl_id,
        product_id
    from {{ source('silver', 'drug_reference') }}

),

-- product_ndc is not unique within a snapshot: a product can carry several SPL
-- labelling versions. Pick one deterministically, exactly as the Spark build
-- does, or the two implementations cannot be compared.
deduped as (

    select * exclude (rn)
    from (
        select
            *,
            row_number() over (
                partition by product_ndc, snapshot_date
                order by spl_id desc nulls last, product_id desc nulls last
            ) as rn
        from snapshots
    )
    where rn = 1

),

hashed as (

    select
        *,
        md5({{ natural_key([
            'brand_name', 'generic_name', 'labeler_name', 'dosage_form',
            'route', 'marketing_category', 'marketing_end_date'
        ]) }}) as attr_hash
    from deduped

),

-- A snapshot only starts a new version if the tracked attributes actually
-- changed. Snapshots where nothing changed are dropped, so an unchanged product
-- keeps one row spanning many snapshots rather than accumulating a row per
-- snapshot that says the same thing.
changes as (

    select
        *,
        lag(attr_hash) over (
            partition by product_ndc order by snapshot_date
        ) as prev_attr_hash
    from hashed

),

versions as (

    select * exclude (prev_attr_hash)
    from changes
    where prev_attr_hash is null            -- first time this product appears
       or attr_hash <> prev_attr_hash       -- tracked attributes changed

),

intervals as (

    select
        *,
        snapshot_date as valid_from,
        coalesce(
            lead(snapshot_date) over (
                partition by product_ndc order by snapshot_date
            ),
            date '9999-12-31'
        ) as valid_to
    from versions

)

select
    -- Natural composite key. Deliberately NOT the Spark surrogate: DuckDB's
    -- hash functions differ from Spark's xxhash64, so reproducing that value
    -- here would be fragile. The reconciliation tests join on
    -- (product_ndc, valid_from) instead, which both sides agree on exactly.
    {{ natural_key(['product_ndc', 'valid_from']) }} as drug_key,
    product_ndc,
    brand_name,
    generic_name,
    labeler_name,
    dosage_form,
    route,
    marketing_category,
    marketing_end_date,
    product_type,
    application_number,
    marketing_start_date,
    rxcui,
    attr_hash,
    valid_from,
    valid_to,
    valid_to = date '9999-12-31' as is_current
from intervals

union all

-- The unknown member. Without it, referential integrity cannot be a hard rule:
-- a fact whose drug name never matched would have nowhere valid to point, and
-- would have to be dropped or left null. Both are worse.
select
    '-1'                as drug_key,
    'UNKNOWN'           as product_ndc,
    null, null, null, null, null, null, null, null, null, null, null, null,
    date '1900-01-01'   as valid_from,
    date '9999-12-31'   as valid_to,
    true                as is_current
