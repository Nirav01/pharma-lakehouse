/*
  The SCD2 contract, stated as a test.

  Two versions of the same product must never be valid at the same instant.
  Intervals are half-open, [valid_from, valid_to), so an overlap is exactly
  "each starts before the other ends".

  Note what this must NOT flag: a version ending 2026-06-01 and its replacement
  starting 2026-06-01 abut, they do not overlap. That is the whole reason for
  choosing half-open intervals, and getting it wrong produces either a
  one-day gap or a one-day overlap on every single change.

  An SCD2 implementation without this assertion is not finished.
*/

select
    a.product_ndc,
    a.drug_key   as key_a,
    a.valid_from as from_a,
    a.valid_to   as to_a,
    b.drug_key   as key_b,
    b.valid_from as from_b,
    b.valid_to   as to_b
from {{ ref('dim_drug') }} a
join {{ ref('dim_drug') }} b
    on  a.product_ndc = b.product_ndc
    and a.drug_key   <> b.drug_key
where a.valid_from < b.valid_to
  and b.valid_from < a.valid_to
  and a.drug_key <> '-1'
