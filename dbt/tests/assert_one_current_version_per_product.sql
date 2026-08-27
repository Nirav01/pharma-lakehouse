/*
  The other half of the SCD2 contract: exactly one live version per product.

  Overlap detection and current-flag correctness are different failures. A merge
  can produce two rows flagged current whose intervals do not overlap (a bad
  flag), or overlapping intervals where only one is flagged current (a bad
  merge). Both are wrong and only one test catches each.
*/

select
    product_ndc,
    count(*) as current_versions
from {{ ref('dim_drug') }}
where is_current
  and drug_key <> '-1'
group by product_ndc
having count(*) > 1
