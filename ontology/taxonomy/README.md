# P2 Taxonomy

The code lists of the model as SKOS concept schemes.

| File | Written by | Content |
|---|---|---|
| `reference_schemes.csv` | hand | for each reference entity, where its values come from |
| `comment_values.csv` | hand | the DDL comments that name codes of a list whose own file is not in the repository, each quoted word for word |
| `../ontology/cat-taxonomy.ttl` | `scripts/build_taxonomy.py` | the SKOS module: schemes, concepts and collections |
| `schemes.csv` | `scripts/build_taxonomy.py` | one row per scheme: status, number of concepts, source |
| `check_columns.csv` | `scripts/build_taxonomy.py` | one row per `CHECK`-constrained column: its scheme and the collection of values it allows |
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
| `primary_source` | every value is a concept, read from a pinned CSV under `primary-sources/` | CAT event types; the CAIS enumerated fields; ISO 20275 entity legal forms |
| `pipeline_seed` | every row the reference pipeline loads is a concept, read from the pipeline's code | instrument type and party role (the firm's own lists); order type, time in force, handling instruction and day count (the firm's codes for outside standards) |
| `check_constraint` | every value is a concept, read from a `CHECK (column IN (...))` the DDL declares | columns the guardrail validator does not map to a primary source |
| `vendored_ontology` | no concept is written; the scheme names the vendored ontology that already holds the values as individuals | country, currency, MIC |
| `ddl_comment` | each code a DDL comment names is a concept; the list is known to be incomplete | regulator (21 codes), settlement venue (16) |
| `not_pinned` | no concept is written; the scheme is declared and empty | CFI category, credit rating scale, tax jurisdiction |

To move a list out of `not_pinned` or `ddl_comment`, commit its source under `primary-sources/` with
a checksum, then change its row in `reference_schemes.csv`.

A `ddl_comment` list is a stopgap. The pipeline loads `ref_regulator` and `ref_settlement_venue` from
seed files held outside the repository, and the entity catalog gives each about 30 rows. Until those
files are committed, the list holds the codes the DDL itself names: the generator checks that every
quote in `comment_values.csv` is in the comment it is said to be in. The values are `[VERIFIED]` as
named in the DDL and `[INFERRED]` as codes of the list, and P4 checks them as a warning.

## Pipeline rows and outside standards

For the firm's own taxonomies the pipeline's rows are the source: there is no outside authority.
For order type, time in force, handling instruction and day count, each row pairs the firm's code
with a value of an outside standard (a FIX tag value, an FpML code). The concept is the firm's code,
because that is what the reference table holds. The standard value is written on the concept as
`cat:standardValue` and checked against the pinned copy of the standard
(`primary-sources/fix44_code_sets.csv`, `primary-sources/fpml_day_count_fraction.csv`). A value that
is in the standard is marked `[VERIFIED]`; one that is not is said to be not in it. A row may carry
no standard value, where the standard has no equivalent: four of the 15 day counts have no FpML
code. Every day-count code the rows carry is in the pinned FpML scheme.

A FIX value that FIX 4.4 does not have is looked up in two more pinned versions, FIX 4.2 and FIX
Latest (`fix42_code_sets.csv`, `fixlatest_code_sets.csv`). Of the 25 order types, 17 carry a FIX
4.4 value; six carry a value that FIX 4.2 has and FIX 4.4 dropped (`5`, `A`, `B`, `C`, `F`, `H`,
all marked deprecated since FIX 4.3 in FIX Latest); one, `Q`, is only in FIX Latest; and one,
`ALGO`, is the firm's own order type and carries no FIX value. Each order-type row in the pipeline says which version has
its value, and the generator fails if the pinned files say otherwise.

The published files themselves are not in the repository. `primary-sources/code_list_pins.json`
pins each by URL and SHA-256, and `scripts/extract_code_lists.py` repeats the extraction from a
downloaded copy and refuses a file whose checksum differs.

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

## P2 gate

Written by hand on 2026-12-14. The items raised at the gate, and how each stands.

1. **Empty schemes. Closed as far as sources exist.** Seven of the twelve have their full values.
   Regulator and settlement venue hold the codes the DDL comments name (21 and 16 of about 30 each),
   as a stopgap. Three remain empty and are recorded as such: CFI category (ISO 10962 is a priced
   standard with no free code list), and credit rating scale and tax jurisdiction, whose pipelines
   read files that are in no repository. Each fills when an owner commits its list.
2. **The vendored country, currency and MIC lists are snapshots. Closed by decision.** They are the
   lists as published in LCC and FIBO 2026Q3. The pipelines load current ISO lists at run time, so a
   row may carry a code the snapshot lacks. P4 therefore reports such a code as a warning and does
   not reject it; refreshing the vendored files is described in `ontology/imports/README.md`.
3. **CAIS enumerations have no reference table. Closed in the ontology.** The CAIS values reach the
   model through `CHECK` constraints on the hub, satellite and link columns that hold them, and those
   properties now name their scheme and the values they allow. Adding a reference table is a change
   to the data model itself and stays in the repository's list of known open issues.
4. **Correction to P0. Closed.** The extractor no longer reads a constraint described in a comment.
