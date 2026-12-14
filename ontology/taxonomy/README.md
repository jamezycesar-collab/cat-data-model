# P2 Taxonomy

The code lists of the model as SKOS concept schemes.

| File | Written by | Content |
|---|---|---|
| `reference_schemes.csv` | hand | for each reference entity, where its values come from |
| `../ontology/cat-taxonomy.ttl` | `scripts/build_taxonomy.py` | the SKOS module: schemes, concepts and collections |
| `schemes.csv` | `scripts/build_taxonomy.py` | one row per scheme: status, number of concepts, source |
| `P2_TAXONOMY_REPORT.md` | `scripts/build_taxonomy.py` | the same, for reading |

```bash
python3 scripts/build_taxonomy.py           # regenerate
python3 scripts/build_taxonomy.py --check   # verify, as CI does
python3 scripts/test_build_taxonomy.py
```

## The rule: no pinned source, no values

A code list has its values written into the ontology only where a source for those values is
pinned in this repository. Reference data is extracted, not authored.

| Status | Meaning | Which lists |
|---|---|---|
| `primary_source` | every value is a concept, read from a pinned CSV under `primary-sources/` | CAT event types; the CAIS enumerated fields |
| `check_constraint` | every value is a concept, read from a `CHECK (column IN (...))` the DDL declares | columns the guardrail validator does not map to a primary source |
| `vendored_ontology` | no concept is written; the scheme names the vendored ontology that already holds the values as individuals | country, currency, MIC |
| `not_pinned` | no concept is written; the scheme is declared and empty | every other reference entity |

To move a list out of `not_pinned`, commit its source under `primary-sources/` with a checksum, then
change its row in `reference_schemes.csv`.

## Names

- Scheme: `https://w3id.org/cat-tlc/code/<scheme>`.
- Concept: `https://w3id.org/cat-tlc/code/<scheme>/<code>`. The code keeps its original case
  (`MENO`, never `meno`); a character outside the unreserved set is percent-encoded, so the CAIS
  account type `DVP/RVP` is `.../cais_accountType/DVP%2FRVP`. `skos:notation` holds the code unchanged.
- Collection: `https://w3id.org/cat-tlc/collection/<kind>/<name>`.

## Collections

- **CAT event types by category and by phase.** Each event type is in exactly one of each. The
  groupings come from the `category` and `phase` columns of `primary-sources/cat_im_event_types.csv`.
  On 2026-12-14 all 99 codes and event names were found verbatim in the text of the pinned
  specification; the category and phase labels were not (apart from the ordinary word ORDER). They
  are this repository's groupings and are labelled `[INFERRED]`.
- **Values one column allows.** One collection for each column with an enforced `CHECK` list. A
  column usually allows only part of a scheme: the seven `cat_event_code` columns each allow a
  different subset of the 99 event types.

## How the module stays inside OWL 2 DL

Concepts, schemes and collections are named individuals. The module imports W3C's OWL 1 DL sub-set of
SKOS, which is vendored; the full SKOS schema is outside the OWL 2 DL profile. Country, currency and
MIC are linked by an annotation (`cat:valuesHeldIn`) to the vendored ontology that holds them, not by
`owl:imports`, so their tens of thousands of facts are not loaded when the ontology is reasoned over.

## P2 gate: for review before P3

Written by hand on 2026-12-14 from the report generated that day.

1. **Twelve schemes are empty.** Each needs a pinned source before its values can be modelled:
   the FIX enumerations for tags 21, 40 and 59; ISO 10962 (CFI); ISO 20275 (entity legal forms);
   the ISDA day-count conventions; and owner-approved lists for rating scales, regulators, settlement
   venues, tax jurisdictions, instrument types and party roles. Until then P3 can type a column as
   "a value from scheme X" but cannot check the value.
2. **The vendored country, currency and MIC lists are snapshots.** They hold 249 country codes, 163
   currency identifiers and 2,883 market identifiers as published in LCC (2021) and FIBO 2026Q3. The
   pipelines load the current ISO lists at run time, so a table row may carry a code the vendored
   file does not have.
3. **CAIS enumerations have no reference entity.** The eleven CAIS schemes exist, but the DDL has no
   table for them, so nothing in the model is yet declared to hold a CAIS value except through the
   columns with `CHECK` lists.
4. **A correction to P0.** P0 counted 33 columns with `CHECK` lists. One, `risk_framework`, was a
   constraint described in a column comment, not declared. The extractor now ignores such text: there
   are 32, and none is on a transactional entity.
