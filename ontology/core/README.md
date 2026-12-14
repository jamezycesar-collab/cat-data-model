# P3 Ontology

The core module of the CAT ontology: one class per concept in scope, and a property for every
business column.

| File | Written by | Content |
|---|---|---|
| `../ontology/cat-core.ttl` | `scripts/build_ontology.py` | the OWL module |
| `classes.csv` | `scripts/build_ontology.py` | one row per class: parents, close match, code list, source |
| `properties.csv` | `scripts/build_ontology.py` | one row per property: kind, domain, range, SQL type, source |
| `code_column_candidates.csv` | `scripts/build_ontology.py` | columns that look coded but state no reference table |
| `P3_ONTOLOGY_REPORT.md` | `scripts/build_ontology.py` | counts and what was left out |

```bash
python3 scripts/build_ontology.py           # regenerate
python3 scripts/build_ontology.py --check   # verify, as CI does
python3 scripts/build_ontology.py --probe   # validate together with the full FIBO and Commons imports
python3 scripts/test_build_ontology.py
```

Nothing here is edited by hand. To change the ontology, change what it is built from: the DDL (then
re-run `extract_model.py`), `ontology/alignment/concept_alignment.csv`, or
`ontology/taxonomy/reference_schemes.csv`.

## The rules

- **Classes.** One per concept in `ontology/extract/scope.csv`. The name is the DDL name in PascalCase.
  Nothing is renamed, so `equity_attributes` is `EquityAttributes`.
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
- **Code lists.** A foreign key to a reference entity carries `cat:codeList`, naming that entity's P2
  concept scheme. So does each reference entity's class.

`NOT NULL`, keys and allowed values are not in this module. They are SHACL, in P4.

## P3 gate: for review before P4

Written by hand on 2026-12-14 from the report generated that day.

1. **The nine Data Vault links are not modelled.** They connect the seven hub concepts to each other
   and to the core hubs (for example a CAIS FDID to its customers). Seven of the nine carry columns of
   their own, such as a customer's role and its start and end dates, which a plain relationship
   cannot hold. Until this is decided, the hub concepts have attributes but no relationships.
2. **62 columns look coded but name no reference table.** Their comments mention ISO 3166, ISO 4217
   and similar, but the DDL states no foreign key, so they are plain values. An owner needs to
   confirm each before it can be tied to a code list; the fix belongs in the DDL comment.
3. **One relationship is stated only in the relationship matrix.** `desk.legal_entity_id` to
   `legal_entity.party_id` has no "FK to" comment in the DDL, so it is a plain value here.
4. **Names are mechanical.** `EquityAttributes` and `CorporateActionLinkage` are faithful to the DDL
   and read oddly as class names. Renaming is an owner's decision, made in the DDL or by an explicit
   override table, not by the generator.
5. **211 properties have no OWL range** (207 DATE, 4 ARRAY). P4 must type them.
