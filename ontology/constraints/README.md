# P4 Constraints: the SHACL shapes

OWL says what things are. SHACL says what a valid record looks like. The shapes in
`ontology/shapes/cat-core-shapes.ttl` are generated, and every constraint in them restates something
the DDL declares. Nothing is invented and nothing is read from a column name.

## Files

| File | Written by | What it holds |
|---|---|---|
| `../shapes/cat-core-shapes.ttl` | `scripts/build_shapes.py` | 99 node shapes, 1,499 property shapes, 84 key shapes, 23 value lists |
| `property_shapes.csv` | `scripts/build_shapes.py` | one row per property shape: type, counts, bounds, value list, source line |
| `keys.csv` | `scripts/build_shapes.py` | one row per class: its key and the evidence, or why it has none |
| `value_lists.csv` | `scripts/build_shapes.py` | one row per list of allowed values: size, severity, source |
| `fixtures.csv` | `scripts/build_shapes.py` | one row per fixture: what it shows and the result expected |
| `P4_CONSTRAINTS_REPORT.md` | `scripts/build_shapes.py` | counts, lists, keys, what is not expressed |
| `../validation/sample_data/*.ttl` | `scripts/build_shapes.py` | 11 generated fixtures |
| `format_constraints.csv` | hand | lengths that a DDL comment states, each with the words quoted |
| `hub_keys.csv` | hand | business keys that a hub's DDL states, in the table's comment or in the `--` comment on one of its columns, each with the words quoted |

```bash
python3 scripts/build_shapes.py            # regenerate the shapes, reports and fixtures
python3 scripts/build_shapes.py --check    # what CI runs: fail if anything is stale
python3 scripts/test_build_shapes.py       # 23 tests
python3 scripts/validate_ontology.py       # runs every fixture against the shapes
```

Do not edit a generated file. To change a constraint, change its source: the DDL (then re-run
`extract_model.py`, `build_taxonomy.py` and `build_ontology.py`) or one of the two hand-written tables.

## What becomes a constraint

The severity follows the strength of the evidence.

**Violation: the DDL declares it.**

| Constraint | From | SHACL |
|---|---|---|
| Type | the column's SQL type | `sh:datatype`. DATE is `xsd:date`, which OWL 2 DL does not have and P3 therefore left out. |
| Number range | `INT`, `BIGINT`, `DECIMAL(p,s)` | `sh:minInclusive` and `sh:maxInclusive`, or exclusive bounds of 10^(p-s) for a decimal |
| Required | `NOT NULL` | `sh:minCount 1` |
| One value | a column holds one value per row | `sh:maxCount 1`, except on an ARRAY column |
| Reference | a stated foreign key, or a link's key column | `sh:class` |
| Allowed values | a `CHECK` constraint | `sh:in` |
| Unique key | a primary key stated in the DDL column comments or in the entity catalog | a SPARQL constraint |

**Warning: a DDL comment says it, so the constraint is an inference.**

| Constraint | From | SHACL |
|---|---|---|
| Code of a list | a comment naming the list, reviewed in `ontology/core/code_column_links.csv` | `sh:in`, through `sh:node` |
| Length | a comment stating it, quoted in `format_constraints.csv` | `sh:minLength`, `sh:maxLength` |
| Unique business key | a hub comment stating it, quoted in `hub_keys.csv` | a SPARQL constraint |

A hub's key may include a reference. A leg of a multi-leg order is identified by its order and its
sequence number, and the order is an object property (`MultilegLeg.multilegOrderHk`), built from the
foreign key the hub declares.

A code outside its list is a warning for a second reason. The country, currency and market lists are
snapshots held in the vendored ontologies, while the pipelines load the current lists at run time, so
a new code is expected to appear before the snapshot has it.

## What a record is

A record is one node. For an entity it is one row of its table. For a Data Vault hub concept it is
the hub row together with the rows of its satellites. A hub may have no row in a satellite, or
several over time, so a column that comes from a satellite gets its type and its value list, but
neither "required" nor "one value", even when the satellite declares it `NOT NULL`. 88 property
shapes are of this kind.

A record of a subclass is held to its parent's shape as well: a `LegalEntity` must have everything a
`Party` must have.

## How the shapes are proven

- **Fixtures.** Two valid data sets hold one record of every class: one with only the required
  columns, one with every column. Seven invalid fixtures each break one kind of constraint, and two
  warning fixtures each trip one kind of warning. The validator requires a valid fixture to raise
  nothing at all, an invalid one to raise a violation, and a warning fixture to raise a warning and
  no violation. The tests then check the exact constraint, record and property of each result.
- **Bulk tests.** Four tests break every constraint of one kind at once and compare the violations
  with the list of shapes: every required column removed (752 shapes), every value given a wrong
  type (1,313), every single-valued column given a second value (1,411), every reference pointed at
  a stranger (186). A shape that enforced nothing would be found.
- **No RDFS inference.** The validator does not apply it. With RDFS inference an `rdfs:range` would
  make whatever a property points at a member of the expected class, and no reference to the wrong
  class could ever fail. SHACL's own handling of subclasses is all the shapes need.

## What is not expressed

- The scale of a DECIMAL. `DECIMAL(18,4)` allows 14 digits before the point, which is checked, and 4
  after, which SHACL Core cannot state.
- A foreign key to a reference table is checked as a reference to a record of that class, not
  against the list's values.
- Completeness of the `regulator` and `settlement_venue` lists. Their values are the codes that DDL
  comments name (21 and 16), not the full lists, which the pipelines read from files outside the
  repository. A code outside them is a warning, as for every list read from a comment.
- Formats other than the three lengths in `format_constraints.csv`. A format is added only where a
  DDL comment states it in words that can be quoted.

## P4 gate: for review before P5

Written by hand on 2026-12-14.

1. **Severity follows the evidence.** What the DDL declares is a violation; what a comment says is a
   warning. If a comment-based rule should be enforced, the cleanest way is to declare it in the DDL
   (a `CHECK`, or a foreign key to the reference table), after which the generator promotes it.
2. **Keys. Closed on 2026-12-14.** Fifteen classes have no key of their own, by design: six are
   subtypes covered by their parent's key, and nine are link classes, whose key is a hash the
   ontology leaves out. The four that needed an owner now have one:
   - `venue_asset_class`: `(venue_id, asset_class, effective_date)`, decided by the owner and
     written into the entity catalog and the table's DDL comment. A violation, like every catalog key.
   - `cais_large_trader`: `large_trader_id`, decided by the owner and written into the hub's DDL
     comment.
   - `cais_customer`: the record ID and the CAT Reporter CRD. The `--` comment on the record ID
     column already said "unique per CAT Reporter CRD"; the extractor now keeps such comments.
   - `multileg_leg`: the parent order and `leg_seq`. The `--` comment on the hash key already said
     what it is built from.
3. **Known mismatches. Corrected on 2026-12-14 where the sources decide; three need an owner.**
   Where a column's comment and the list its reference table holds disagreed, the comment was
   changed to the list's codes: `order_event.order_type` and `order_leg.leg_order_type` (`MKT`,
   `LMT` became `MARKET`, `LIMIT`), `settlement_instruction.settlement_venue` (`FED` became
   `FED_RESERVE`) and `fixed_income_attributes.day_count_convention` (`ACT_365L` became
   `ACT_365_L`). Three mismatches remain, because nothing in the repository says which side is right:
   - `instrument.instrument_type`: the comment lists eight asset classes (`EQUITY`, `FIXED_INCOME`
     and others); the list the pipeline loads has 31 instrument types (`COMMON_STOCK` and others).
     Six of the eight are not in the list, so data that follows the comment is warned about.
   - `party_role.role_type`: the comment names nine roles the pipeline's list does not have
     (`ACCOUNT_HOLDER`, `COUNTERPARTY`, `BENEFICIAL_OWNER` and others).
   - The Gold `order_type` columns are mapped to the CAT field `orderType`, whose allowed values are
     `CAB`, `LMT` and `MKT` (CAT IM v4.1.0r15, data dictionary). The Gold pipeline copies the Silver
     value, which is the firm's code (`MARKET`, `LIMIT`), with no translation. This belongs to P5
     Mapping.

   One more is recorded in `ontology/taxonomy/README.md`: the order type `ALGO` carries the FIX tag
   40 value `Z`, which no pinned FIX version has.
4. **The country list is the alpha-2 list.** Ten of the eleven country columns say "ISO 3166-1
   alpha-2" in their comment; `party_address.country_code` only says it is checked against
   `ref_country`, and is held to the same list.
5. **The validator takes about 50 seconds** on a laptop, up from about 25, because it now runs 11
   fixtures against 1,499 property shapes. The push gate allows 300 seconds.
