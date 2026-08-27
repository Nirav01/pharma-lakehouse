"""Text normalisation for drug and manufacturer names.

FAERS `drugname` is free text typed by whoever filed the report. The same
product shows up as "STELARA", "Stelara 90mg", "stelara (ustekinumab)",
"USTEKINUMAB 90 MG/ML SOLUTION FOR INJECTION" and worse. None of those join to a
reference table as they stand.

The approach is a fixed, ordered sequence of deterministic rules, each of which
I can point at and justify, rather than one large regex or a fuzzy matcher doing
all the work at once. Two reasons:

  * every step is measurable on its own, so I can report what each one bought
    rather than claiming a single end-to-end number
  * a deterministic rule that is wrong is debuggable; a fuzzy score that is
    wrong is an argument

Fuzzy matching still happens, but only on what deterministic cleaning could not
resolve, and it is the last step rather than the first.

Nothing here ever discards a row. A name that survives every step unmatched
keeps its original text and gets the unknown member downstream.
"""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

# ---------------------------------------------------------------- drugs -----

# Dose and strength patterns, e.g. "10MG", "0.5 MG/ML", "90 MCG", "5 %".
# Anchored to a word boundary so "MGUS" or a product genuinely containing these
# letters is not mangled.
_DOSE = (
    r"\b\d+([.,]\d+)?\s*"
    r"(MG|MCG|UG|G|KG|ML|L|IU|U|MEQ|MMOL|%|MG/ML|MG/G|MCG/ML|MG/KG)"
    r"(/\s*\d*\s*(ML|L|G|KG|HR|H|DAY|D))?\b"
)

# Dosage form and route words that describe packaging rather than substance.
_FORM = (
    r"\b(TABLET|TABLETS|TAB|TABS|CAPSULE|CAPSULES|CAP|CAPS|INJECTION|INJ|"
    r"SOLUTION|SOLN|SUSPENSION|SYRUP|CREAM|OINTMENT|GEL|PATCH|SPRAY|DROPS|"
    r"POWDER|GRANULES|SUPPOSITORY|INHALER|INHALATION|AEROSOL|LOTION|"
    r"ORAL|INTRAVENOUS|IV|SUBCUTANEOUS|SC|INTRAMUSCULAR|IM|TOPICAL|"
    r"EXTENDED[ -]RELEASE|DELAYED[ -]RELEASE|MODIFIED[ -]RELEASE|"
    r"FILM[ -]COATED|COATED|PROLONGED[ -]RELEASE|PREFILLED|SYRINGE|VIAL|"
    r"VACCINE|CONCENTRATE|EMULSION|PELLETS|EFFERVESCENT)\b"
)

# Salt and hydrate forms. Stripping these merges "METOPROLOL TARTRATE" and
# "METOPROLOL SUCCINATE", which are genuinely different products - so this is
# applied only as a last-resort fallback key, never as the primary match.
_SALT = (
    r"\b(HYDROCHLORIDE|HCL|SODIUM|POTASSIUM|CALCIUM|MAGNESIUM|SULFATE|"
    r"SULPHATE|TARTRATE|SUCCINATE|MALEATE|MESYLATE|CITRATE|ACETATE|"
    r"PHOSPHATE|FUMARATE|BESYLATE|DIHYDRATE|MONOHYDRATE|ANHYDROUS)\b"
)


def basic_clean(col: Column) -> Column:
    """Case, punctuation and whitespace only. Deliberately conservative.

    This is the step that should never be controversial: upper-case, drop
    parenthetical asides, replace punctuation with spaces, collapse runs of
    whitespace. It changes no words.
    """
    out = F.upper(F.trim(col))
    # Parenthetical content is nearly always a gloss - "(ustekinumab)" - or a
    # dose. Either way it is not the name.
    out = F.regexp_replace(out, r"\([^)]*\)", " ")
    out = F.regexp_replace(out, r"\[[^\]]*\]", " ")
    # Punctuation to space rather than to nothing, so "A/B" becomes two tokens
    # instead of one fused word.
    out = F.regexp_replace(out, r"[^A-Z0-9%/\.\s-]", " ")
    out = F.regexp_replace(out, r"\s+", " ")
    return F.trim(out)


def strip_dose_and_form(col: Column) -> Column:
    """Remove strength and presentation, keeping the substance."""
    out = F.regexp_replace(col, _DOSE, " ")
    out = F.regexp_replace(out, _FORM, " ")
    # Trailing bare numbers left behind by a stripped unit.
    out = F.regexp_replace(out, r"\b\d+([.,]\d+)?\s*$", " ")
    out = F.regexp_replace(out, r"[/.-]+\s*$", " ")
    out = F.regexp_replace(out, r"\s+", " ")
    return F.trim(out)


def drug_match_key(col: Column) -> Column:
    """The key used for exact matching against the NDC reference."""
    return strip_dose_and_form(basic_clean(col))


def drug_fallback_key(col: Column) -> Column:
    """A looser key, salts removed, tried only after the strict key fails.

    Kept separate and used second on purpose: collapsing salt forms can merge
    products that are clinically distinct, so it must never pre-empt an exact
    match on the strict key.
    """
    out = F.regexp_replace(drug_match_key(col), _SALT, " ")
    out = F.regexp_replace(out, r"\s+", " ")
    return F.trim(out)


# --------------------------------------------------------- manufacturers ----

# Corporate suffixes and legal-entity noise. On the manufacturer side this is
# essentially the whole problem: "PFIZER INC", "Pfizer, Inc.", "PFIZER
# LABORATORIES DIV PFIZER INC" and "Pfizer Ireland Pharmaceuticals" all want to
# collapse toward one name.
_CORP = (
    r"\b(INC|INCORPORATED|LLC|L\.L\.C|LTD|LIMITED|CORP|CORPORATION|CO|COMPANY|"
    r"PLC|GMBH|AG|SA|S\.A|NV|N\.V|BV|B\.V|AB|AS|OY|SPA|S\.P\.A|SRL|PTY|"
    r"PHARMACEUTICAL|PHARMACEUTICALS|PHARMA|PHARM|LABORATORIES|LABORATORY|"
    r"LABS|LAB|HEALTHCARE|HEALTH|THERAPEUTICS|BIOSCIENCES|BIOSCIENCE|"
    r"BIOPHARMACEUTICALS|BIOPHARMA|SCIENCES|SCIENCE|INDUSTRIES|GROUP|HOLDINGS|"
    r"HOLDING|INTERNATIONAL|WORLDWIDE|GLOBAL|USA|US|AMERICA|AMERICAN|"
    r"DIVISION|DIV|SUBSIDIARY|PRODUCTS|BRANDS|CONSUMER)\b"
)


def manufacturer_match_key(col: Column) -> Column:
    """Normalised manufacturer name.

    Note the deliberate asymmetry with drugs: here the aggressive version *is*
    the primary key. Two entries differing only by "INC" are the same company,
    whereas two drugs differing only by a salt may not be the same product. The
    cost of over-merging is much lower on this side.
    """
    out = basic_clean(col)
    out = F.regexp_replace(out, r"[^A-Z0-9\s]", " ")
    out = F.regexp_replace(out, _CORP, " ")
    out = F.regexp_replace(out, r"\s+", " ")
    return F.trim(out)
