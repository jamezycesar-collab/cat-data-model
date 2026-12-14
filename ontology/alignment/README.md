# P1 Align

How each of the 90 concepts in scope relates to a class in FIBO or the OMG Commons ontologies.

| File | Written by | Content |
|---|---|---|
| `concept_alignment.csv` | hand | one row per concept: the kind of match, the target class IRI, and the reason |
| `alignment_resolved.csv` | `scripts/align_concepts.py` | the same rows, with each target's label, definition, ontology, version and file read from the vendored copy |
| `P1_ALIGN_REPORT.md` | `scripts/align_concepts.py` | counts, the table by subject area, and what the subclass targets would import |

```bash
python3 scripts/align_concepts.py                   # check the table and regenerate
python3 scripts/align_concepts.py --check           # verify, as CI does
python3 scripts/align_concepts.py --probe           # test the subclass matches with the reasoner
python3 scripts/test_align_concepts.py
```

To change an alignment, edit `concept_alignment.csv` and re-run the script. It refuses a target that is
not a class defined in a vendored file, so an IRI cannot be typed from memory and get through.

## The three kinds of match

- **subclass**: every instance of the concept is an instance of the target. In P3 this becomes an
  `rdfs:subClassOf` axiom, so it is used only where the DDL's description of the entity and the target's
  definition describe the same kind of thing for every row.
- **close**: the target is the nearest class, but it is not safe as a parent. The usual reasons are that
  the row is an assignment of something rather than the thing itself (a classification of an instrument,
  not the classifier), that the row is a snapshot or a definition rather than the thing (a position on a
  date, a kind of trading session), or that the target covers only some rows (venues include CCPs).
- **none**: no suitable class was found in the vendored ontologies.

The 16 reference entities are code lists. Each is given a close match to the kind of thing its codes
stand for, and P2 Taxonomy decides how the lists themselves are modelled.

## What is checked by machine and what is judgement

Checked: every target IRI is a class defined in a vendored file, and the subclass matches are
consistent when asserted together. The probe builds a throwaway ontology with one class per subclass
match, adds the subtype links the DDL states, and runs the same validator the push gate uses. On
2026-12-14 ELK, HermiT (on the schema axioms) and Konclude all found it consistent with no
unsatisfiable class.

Judgement: which class is the target, and whether the match is subclass or close. The rationale column
gives the reason for each row. These are labelled `[INFERRED]`.

## P1 gate: for review before P2

Written by hand on 2026-12-14 from the report generated that day.

1. **The 35 subclass matches.** These are the ones with consequences, because each becomes an axiom.
   The less obvious ones: the three order event entities as `Occurrence`; `audit_trail_event`,
   `clock_sync_audit` and `clearing_record` as `Record`; `party_relationship` as `Situation`;
   `settlement_obligation` as `LegalObligation`; `agreement` as `Contract` rather than the narrower
   `MasterAgreement`; and `corporate_action_linkage` as `CorporateAction`.
2. **The 20 concepts with no match.** FIBO has no class for an order, so orders, their legs, their
   FIX code lists, and allocations have no parent. Most of the rest are operational records. They get
   classes of their own in P3. The second alignment pass, against FINOS CDM and ISO 20022, is where
   orders are most likely to find a match.
3. **The cost of the imports.** The subclass targets sit in 21 ontologies, which import 94 of the 186
   vendored ontologies. On that closure HermiT does not finish within the local budget, so a push would
   wait out the budget before falling back to the schema-only run. Options for P3: accept that; lower
   the local budget; or import fewer modules by declaring some FIBO parents without importing them.
4. **Standards not yet covered.** FINOS CDM and ISO 20022 are not vendored, so nothing here is
   aligned to them.
