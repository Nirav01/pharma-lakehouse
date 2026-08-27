{{ config(materialized='table', schema='intermediate') }}

/*
  Collapse FAERS DRUG from one row per dose regimen to one row per reported drug.

  FAERS carries a separate DRUG row for each route or dosing variant, so the
  same drug on the same case appears more than once:

    251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Oral$1 dosage form, bid
    251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Topical$1 dosage form, bid

  Counting both would count one reported drug twice in any "events involving
  drug X" question.

  ## Why scalars here and arrays in the Spark build

  src/gold/build_facts.py keeps the route and dose variants as arrays. This model
  keeps counts and a representative value instead, and the difference is a real
  engine constraint rather than an oversight.

  DuckDB's list() family of aggregates cannot spill to disk. Building three list
  columns over 14.7 million groups exhausted the allocator outright - not a slow
  query, an outright "could not allocate" failure - while count(distinct) and
  min() spill happily. Spark has no such limitation, so it keeps the richer
  representation.

  Nothing needed for reconciliation is lost: the cross-engine test compares
  (caseid, drug_seq), which both sides agree on exactly.
*/

select
    primaryid,
    caseid,
    drug_seq,
    any_value(role_cod)          as role_cod,
    any_value(drugname)          as drugname,
    any_value(prod_ai)           as prod_ai,
    any_value(nda_num)           as nda_num,
    min(route)                   as primary_route,
    count(distinct route)        as route_variant_count,
    min(dose_form)               as primary_dose_form,
    count(distinct dose_form)    as dose_form_variant_count,
    count(*)                     as source_regimen_rows
from {{ source('silver', 'faers_drug') }}
group by primaryid, caseid, drug_seq
