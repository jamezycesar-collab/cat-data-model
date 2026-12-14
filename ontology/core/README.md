# P3 Ontology

The core module of the CAT ontology: one class per concept in scope, and a property for every
business column.

| File | Written by | Content |
|---|---|---|
| `../ontology/cat-core.ttl` | `scripts/build_ontology.py` | the OWL module |
| `classes.csv` | `scripts/build_ontology.py` | one row per class: parents, close match, code list, source |
| `properties.csv` | `scripts/build_ontology.py` | one row per property: kind, domain, range, SQL type, source |
| `code_columns.csv` | `scripts/build_ontology.py` | every property tied to a code list, and the evidence for it |
| `code_column_links.csv` | hand | columns tied to a code list on the strength of a DDL comment, each with the words quoted |
| `name_overrides.csv` | hand | class names an owner has chosen in place of the mechanical ones (empty today) |
| `P3_ONTOLOGY_REPORT.md` | `scripts/build_ontology.py` | counts and what was left out |

```bash
python3 scripts/build_ontology.py           # regenerate
python3 scripts/build_ontology.py --check   # verify, as CI does
python3 scripts/build_ontology.py --probe   # validate together with the full FIBO and Commons imports
python3 scripts/test_build_ontology.py
```

Nothing here is edited by hand. To change the ontology, change what it is built from: the DDL (then
re-run `extract_model.py`), `ontology/alignment/concept_alignment.csv`,
`ontology/alignment/second_pass/standards_alignment.csv` (then re-run `align_standards.py`),
`ontology/taxonomy/reference_schemes.csv`, or the two hand-written tables in this folder.

## The rules

- **Classes.** One per concept in `ontology/extract/scope.csv` (90), and one per Data Vault link
  between the hub concepts (9). The name is the DDL name in PascalCase, so `equity_attributes` is
  `EquityAttributes`. A row in `name_overrides.csv` replaces a name; it needs a reason.
- **Links are relationship classes.** A Data Vault link connects hubs and usually carries columns of
  its own, such as a customer's role and its dates. Each link is a class: its key columns that name a
  hub become object properties to that concept, and its own columns become datatype properties.
  `LinkOptionChildOrder` keeps the parent and the child order apart as two properties.
- **A hub may refer to another hub.** Where a hub declares a foreign key to another hub, that key
  column becomes an object property of the concept. There is one: a leg of a multi-leg order names
  its order (`MultilegLeg.multilegOrderHk`). The other hash-key columns of a hub are left out.
- **Parents.** A P1 subclass match becomes `rdfs:subClassOf`. A close match is recorded with the
  annotation `cat:closeMatchClass` and creates no parent. A foreign key that is an entity's whole
  primary key (a subtype table) becomes `rdfs:subClassOf` between two CAT classes.
- **FIBO is named, not imported.** Each FIBO or Commons parent is declared by IRI in this module. The
  module imports only the CAT taxonomy module. The local push gate therefore reasons over a small
  ontology in a few seconds, and CI runs `--probe`, which validates the same module together with all
  21 parent ontologies imported in full (95 vendored ontologies in the closure).
- **Columns.** Audit columns (names starting with `_`) are left out. A foreign key that the DDL states
  and that resolves becomes an object property. Every other column becomes a datatype property of its
  own table: `legal_entity.entity_name` is `cat:LegalEntity.entityName`.
- **Ranges.** A datatype property has an `rdfs:range` only where the SQL type has an OWL 2 datatype.
  `xsd:date` is not in the OWL 2 datatype map, so DATE columns have no range here; every property
  carries its SQL type in `cat:sqlType`, and P4 types DATE columns in SHACL.
- **Shared parents.** Eight validity and lineage column names (`record_source`, `effective_date` and
  so on) have a shared parent property. A column is attached only if its DDL comment is word for word
  the common one, so an `effective_date` that means "date the agreement becomes effective" is not
  treated as the row-validity date.
- **Other standards.** A close or broader match of the second alignment pass is an annotation on
  the class: `cat:cdmCloseMatch`, `cat:cdmBroadMatch`, `cat:iso20022CloseMatch` or
  `cat:iso20022BroadMatch`, holding the name of the CDM type or ISO 20022 dictionary entry. These
  standards have no IRIs, so nothing is asserted as a parent. See `ontology/alignment/second_pass/`.
- **Code lists.** A property carries `cat:codeList`, naming the P2 concept scheme its values come
  from, only with recorded evidence. Two kinds are `[VERIFIED]`: a stated foreign key to a reference
  entity, and a `CHECK` constraint on the column (which also gets `cat:allowedValues`, the collection
  of values that column allows). Two are read from comments and reviewed by hand in
  `code_column_links.csv`: the column's own comment names the standard ("ISO 4217"), or the reference
  table's comment names the column. For these the generator checks that the quoted words are in the
  DDL comment, and the link itself is labelled `[INFERRED]`. A column whose comment mentions a
  standard cannot be skipped: the build fails until the table has a decision for it.

`NOT NULL`, keys and allowed values are not in this module. They are SHACL, in P4.

## P3 gate

Written by hand on 2026-12-14. All five items raised at the gate are settled.

1. **The nine Data Vault links. Closed.** Each is now a relationship class with object properties to
   the concepts it connects and datatype properties for its own columns. `link_cais_submission`
   names no hub, so it has a class and attributes but no relationships.
2. **Columns that look coded. Closed.** 44 columns are tied to a code list on the strength of a DDL
   comment, each with the words quoted, and three are recorded as deliberately not tied (they hold
   several codes in one value). With the 8 stated foreign keys and 12 `CHECK`-constrained columns,
   64 properties name a code list. Ten statements in reference-table comments named a column that
   does not exist. They were corrected in the DDL on 2026-12-14: eight now name the column that
   holds the value, and two were removed because the model has no such column
   (`order_request.requested_order_type`, `party.tax_jurisdiction_code`). The report lists none.
3. **`desk.legal_entity_id`. Closed.** The DDL comment states the foreign key, to `party.party_id`,
   and the property existed all along. The relationship matrix had a second row for the same column
   pointing at `legal_entity`; that row is removed, so no relationship is stated only in the matrix.
4. **Names. Closed by decision.** Names stay mechanical. `name_overrides.csv` lets an owner rename a
   class without touching the generator; it is empty.
5. **Properties with no OWL range. Closed in P4.** The 212 DATE columns and 4 ARRAY columns have no
   OWL range, because `xsd:date` is outside OWL 2 DL. Each now has an `sh:datatype` in
   `ontology/shapes/cat-core-shapes.ttl`.
