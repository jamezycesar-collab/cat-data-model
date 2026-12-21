# P1 Align

How each of the 92 concepts in scope relates to a class in FIBO or the OMG Commons ontologies.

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

## P1 gate

Written by hand on 2026-12-14. The items raised at the gate, and how each stands.

1. **The 35 subclass matches. Accepted** as parents on 2026-12-14. They are asserted in the core
   module and tested with the full FIBO import on every pull request.
2. **The 20 concepts with no match. Accepted** as classes with no FIBO or Commons parent. A 21st, `multileg_quote`, was added on 2026-12-18 with the multi-leg quote hub; `rfq`, added the same day, is a close match to `Request`. Neither adds a subclass match.
3. **The cost of the imports. Closed.** The core module names its parents by IRI and does not import
   them, so local validation is fast; CI validates with everything imported.
4. **Standards not yet covered. Closed.** FINOS CDM and ISO 20022 are aligned in `second_pass/`: a
   crosswalk of all the concepts in scope (92 since 2026-12-18) to CDM 7.13.0 and to the ISO 20022 e-Repository of 2026-09-04, with
   each target checked against an index of the pinned release.
