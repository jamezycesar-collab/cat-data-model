# CAT Pre-Trade Data Model — Claude Code project memory

## What this repo is
The CAT (SEC Rule 613 / FINRA CAT) pre-trade data model, being extended to the 93-entity
enterprise trade-lifecycle platform and given a formal taxonomy + ontology
(OWL 2 DL / SKOS / SHACL) under `ontology/`.

## How to work here
- For ontology work, drive with the `cat-ontology-builder` skill and honor its phase gates
  (P0 Extract → P1 Align → P2 Taxonomy → P3 Ontology → P4 Constraints → P5 Mapping →
  P6 Generators → P7 Validate+Ship). Load specialist skills per phase:
  `fin-standards-alignment`, `relational-to-ontology`, `shacl-dq-generator`, `ontology-validate`.
- If the repo isn't yet at 93 entities, run `cat-pretrade-refactor` FIRST — the ontology
  extracts from the expanded DDL / DV2 / enumerations it produces.

## Standing rules (verification protocol)
- Extract entities, attributes, enum values, and CAT event codes from the repo's source
  files — never from memory. Reconcile counts to source before modeling.
- Verify every external IRI (FIBO, FINOS CDM, ISO 20022) against the live spec before
  writing it. No guessed IRIs.
- Label external-standard claims [VERIFIED] (source URL) / [INFERRED] / [SPECULATION].
- Do not treat your own earlier output as evidence for later claims.
- Never overwrite source files; all generated artifacts go under `ontology/`.
- CAT event codes are case-sensitive (MENO, not meno).
- Position is Gold-layer only — never in Silver DV2.

## Decisions log (fill in during P0, then keep)
- Ontology base IRI: https://w3id.org/cat-tlc/ (decided 2026-11-28). The w3id redirect is not
  registered yet: w3id requires the redirect target to be live first, so register it once the
  ontology is on `main` and published (see `ontology/w3id/README.md`).
- Scope: <74 | 93>
- Target platform: <Databricks | Fabric | both>

## Standards anchors (re-verify at build time — specs evolve)
- FIBO: https://spec.edmcouncil.org/fibo  (OWL 2 DL; align Party/Instrument/Agreement)
- FINOS CDM: https://cdm.finos.org  (Rosetta DSL, NOT OWL — map, never owl:imports)
- CAT IM Tech Specs: https://www.catnmsplan.com/specifications

## Quality gate (enforced)
A PreToolUse hook blocks `git push` when `scripts/validate_ontology.py` fails (reasoner
inconsistency / unsatisfiable classes / SHACL non-conformance). CI re-runs the same check and
verifies generated DQ/lineage/glossary aren't stale. Push to a feature branch and open a PR —
never push to `main`.
