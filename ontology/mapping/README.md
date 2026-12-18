# P5 Mapping

OWL says what things are and SHACL what a valid record looks like. This phase says where each thing
is stored, and ties the ontology to three things outside it: CAT `orderType`, CAT event types and FIX
tags. Everything is generated from source files of the repository and checked against them.

## Files

| File | Written by | What it holds |
|---|---|---|
| `cat-core-r2rml.ttl` | `scripts/build_mappings.py` | the physical mapping in W3C R2RML: 121 triples maps for 103 classes and 1,599 properties on 117 tables |
| `physical_map.csv` | `scripts/build_mappings.py` | one row per property: table, column, how it is mapped, and why |
| `identifiers.csv` | `scripts/build_mappings.py` | one row per class: the columns that identify a record |
| `order_type_translation.csv` | `scripts/build_mappings.py` | the firm's 25 order types as CAT `orderType` values, each with its basis |
| `class_cat_events.csv` | `scripts/build_mappings.py` | the CAT event types the entity catalog names for each entity, checked against the list of 99 |
| `fix_tags.csv` | `scripts/build_mappings.py` | each row of `docs/fix_tag_mappings.csv`, checked against the model and the pinned FIX field names |
| `P5_MAPPING_REPORT.md` | `scripts/build_mappings.py` | the same, for reading |
| `cat_spec_quotes.csv` | hand | passages of the pinned CAT specification, each with its PDF page |
| `order_type_to_cat.csv` | hand | what those passages say about an order type |

```bash
python3 scripts/build_mappings.py            # regenerate
python3 scripts/build_mappings.py --check    # what CI runs: fail if anything is stale
python3 scripts/test_build_mappings.py       # 20 tests
```

Do not edit a generated file. The tables and columns come from `ontology/core/properties.csv`, the
identifiers from `ontology/constraints/keys.csv`. To change the mapping, change the DDL and re-run
the earlier generators.

## The physical mapping

R2RML is the W3C standard for saying how rows become triples. Any R2RML processor can run the file
against the tables; table names are the same in all four dialects.

**How a record is identified.** Identifiers are relative IRIs. The processor is given a base IRI, so
a firm's records live in the firm's namespace and not in the ontology's.

| Kind of class | Identifier | Example |
|---|---|---|
| Entity (77) | its primary key | `Account/{account_id}` |
| Subtype entity (6) | its parent's identifier | `legal_entity` rows are `Party/{party_id}` |
| Hub concept (7) | the hub's hash key | `MultilegLeg/{multileg_leg_hk}` |
| Link (9) | the link's hash key | `LinkOptionEvent/{option_event_hk}` |

A subtype row and its parent row get the same identifier, so a legal entity is one record carrying
the columns of both `party` and `legal_entity`. A hub, its satellites and the links that name it all
carry the same hash key, so no join is needed to put a satellite's columns on the hub's record.

**How a property is mapped.**

| Mapping | Properties | When |
|---|---:|---|
| Column | 1,313 | the column holds the value. The type is stated for everything but text. |
| Template | 170 | the column holds the key, or the hash key, of the record referred to |
| Join to a reference table | 8 | the column holds a code. A reference table has one row per version of a code, so the reference is to every version. |
| Join through a core hub | 8 | a link names an instrument, venue or party by the hash key of a hub of the core Data Vault |

The four array columns of `sat_cais_fdid_state` give one triple per element. Their maps use a Spark
SQL query (`explode`), which runs on Databricks and the Fabric Lakehouse and not on the Fabric
Warehouse.

## How the mapping is proven

- **Round trip.** The two valid fixtures of P4 hold one record of every class. A test turns each
  record into the table rows that would store it, runs the rows through the mapping, and compares
  the triples that come out with the fixture. They must be the same, for all 1,499 properties. The
  rows are built from the property list and the keys, never from the mapping.
- **Teeth.** The same test then breaks the mapping four ways (a wrong column, a wrong identifier, a
  reference to the wrong class, a join on the wrong column) and requires each to show up as lost or
  invented triples.
- **Shapes.** What the mapping produces from the fixture rows must satisfy the SHACL shapes with no
  result of any severity.
- **Names.** Every table and column the mapping names must be in the DDL extract, in the case the
  DDL writes it. Eight hub columns are in mixed case.

`scripts/r2rml_lite.py` is the evaluator the tests use. It runs only the subset of R2RML that the
generator writes and refuses anything else. It is a test tool, not a processor.

## The crosswalks

**Order types to CAT `orderType`.** The CAT field allows `CAB`, `LMT` and `MKT`. The firm's
reference table has 25 order types. A row's CAT value has one of three bases, in this order:

1. The specification states it: 4 rows (`MARKET`, `LIMIT`, `STOP`, `STOP_LIMIT`). `[VERIFIED]`.
2. It is read from the specification's wording, which describes the order but does not give the
   value: 3 rows (`MARKET_ON_CLOSE`, `LIMIT_ON_CLOSE`, `MARKET_WITH_LEFTOVER_LIMIT`). `[INFERRED]`.
3. The price rule alone: 18 rows. The specification says a price is required when `orderType` is
   `LMT` and must be blank when it is `MKT`, and each pipeline row says whether the order type
   requires a price. `[INFERRED]`.

Every passage is in `cat_spec_quotes.csv` with its PDF page, and the generator fails if the quote is
not on that page of the pinned PDF. Six rows also carry the CAT `handlingInstructions` code the
specification defines for that kind of order (`STOP`, `MOC`, `LOC`, `MTL`, `PEG`, `ALG`).

**CAT event types per entity.** Read from the entity catalog. 47 statements for nine entities name
42 of the 99 event types.

**FIX tags per property.** Read from `docs/fix_tag_mappings.csv`. 45 of its 73 rows name a column of
the model.

## P5 gate: for review before P6

Written by hand on 2026-12-14.

1. **Eighteen order types rest on the price rule alone.** The rule is sound for a plain market or
   limit order. For the others it is a default, and for two it is doubtful: `PEGGED` comes out as
   `MKT` although the specification speaks of a pegged order's limit price, and `ALGO` comes out as
   `LMT` only because its pipeline row says it requires a price. An owner should confirm the 18, or
   correct `requires_price` where it is wrong. `MARKET_WITH_LEFTOVER_LIMIT` already shows the flag
   can be wrong: the pipeline says it requires a price and the specification says it is sent in as
   a market order.
2. **The translation is not applied anywhere yet.** `dlt_fact_cat_order_events.py` still copies the
   firm's order type into the column mapped to CAT `orderType`. Applying the translation means a
   CAT order type on `ref_order_type` (four dialects) and a join in that pipeline. The pipeline also
   reads two Silver tables the DDL does not define (item 4), so that change alone would not make it
   run.
3. **Instruments, venues and parties have two identities.** Eight references from the multi-leg and
   option links go through `hub_instrument`, `hub_venue` and `hub_party`. `ddl/dv2/dv2_mapping.md`
   gives each hub's business key as the entity's own key (`instrument_id`, `venue_id`, `party_id`),
   and the mapping follows that. The hub DDL comments say otherwise: ISIN, CUSIP or FIGI for an
   instrument, the MIC for a venue, the LEI for a party. If the hubs really hold those, the eight
   references do not reach the entity's record, and the mapping needs the rule that ties an ISIN, a
   MIC or an LEI to the entity. One of the two sources should be corrected.
4. **CAT fields are not tied to the ontology.** The CAT field map ends at Gold. The lineage from
   Gold back to Silver is stated only in the Gold pipelines' code, and 13 of the 40 Silver tables
   they read are not defined by any DDL file. The report lists them. Until the pipelines and the DDL
   agree, a CAT field cannot be followed to a property.
5. **A code refers to every version of itself.** Eight columns hold a code of a reference table
   whose key is the code and a start date. The mapping links the row to every version of the code.
   Choosing the version in force on the row's date needs a rule nobody has stated.
6. **The FIX tag map needs correcting.** 25 of its 73 rows name a column the model does not have,
   and three have the wrong tag number: `OpenInterest` is not tag 704, `PosReqID` is tag 710 and
   not 728, `TradeReportID` is tag 571 and not 751.
7. **The entity catalog names three codes that are not CAT IM event types**: `EOA`, `EOC` and `EOM`.
   It names events for nine entities only, so most classes have no event statement.
8. **`collateral_agreement.haircut_schedule_ref`** is mapped as a reference to a haircut record. Its
   comment says "external or FK", so some values may not be haircut keys.
