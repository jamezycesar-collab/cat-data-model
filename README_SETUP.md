# Claude Code setup for the CAT ontology build

Drop these files into the **root of `cat-data-model`** so the layout becomes:

```
cat-data-model/
├── CLAUDE.md                              # standing project memory (auto-loaded each session)
├── .claude/
│   ├── settings.json                      # registers the push gate hook
│   └── hooks/gate_push.py                 # PreToolUse: blocks `git push` on failed validation
├── scripts/validate_ontology.py           # shared imports + OWL 2 DL + reasoner + SHACL check (hook AND CI call it)
├── scripts/OwlProfileCheck.java           # OWL 2 DL profile check, run by the validator
├── scripts/vendor_imports.py              # indexes / verifies / fetches the vendored ontologies
├── scripts/test_*.py                      # self-tests for the two scripts above
├── ontology/imports/                      # vendored FIBO 2026Q3 + the OMG ontologies it imports
└── .github/workflows/ontology-ci.yml      # CI: re-validate + prove generated artifacts aren't stale
```

## One-time install
```bash
# from the repo root
pip install owlready2 pyshacl rdflib          # local validation deps
# The OWL 2 DL profile check and the HermiT reasoner need a Java JDK (11+; CI uses Temurin 17).
git add CLAUDE.md .claude scripts .github
```
No chmod needed — the hook is invoked as `python3 .../gate_push.py`.

## What each piece does
- **CLAUDE.md** — loads every Claude Code session in this repo: the verification protocol, the
  decisions log (fill base IRI / scope / platform in P0), and the standards anchors. This replaces
  the Cowork "Project" recommendation — same context, but versioned in git.
- **The push gate** — before any `git push`, the hook runs `validate_ontology.py`. The push is
  **denied**, with the reason, if any of these fail: the Turtle does not parse; an `owl:imports` is
  not vendored under `ontology/imports/` or a vendored file was edited; the ontology plus its full
  import closure is outside the OWL 2 DL profile, is inconsistent, or has unsatisfiable classes; the
  SHACL shapes are malformed; a valid fixture does not conform; an invalid fixture is not rejected.
  Non-push commands pass through untouched. Before the build exists (no `ontology/` TTL yet), the
  gate is a no-op so it never blocks unrelated pushes. Without Java or the Python packages the
  affected checks are skipped locally with a warning; CI treats the same gap as a failure.
- **Vendored imports** — imports are never fetched at validation time. All of FIBO 2026Q3 and the
  OMG ontologies it imports are committed under `ontology/imports/` with a checksum manifest. See
  `ontology/imports/README.md` for provenance and how to refresh.
- **CI** — verifies the vendored set against its manifest, runs the self-tests, re-runs the same
  validator in strict mode on every PR / feature-branch push, then regenerates the DQ / lineage /
  glossary and fails if the committed copies are stale. This is what makes "generate, don't
  hand-author" a hard rule rather than a guideline.

## Notes
- The gate validates against `ontology/ontology/*.ttl`, `ontology/shapes/*.ttl`, and
  `ontology/validation/sample_data/*valid*.ttl` — the exact paths the `cat-ontology-builder`
  skill writes to. No path edits needed. A fixture whose name contains `invalid` must fail SHACL
  validation; any other fixture must conform.
- The OWL checks use the HermiT and OWL API builds bundled with owlready2, which date from 2013.
  Three adjustments keep them usable on current FIBO, each made on a temporary merged copy and
  logged when it applies: `rdf:langString` is read as `rdf:PlainLiteral`; trailing zeros beyond
  milliseconds are dropped from `xsd:dateTime` literals; OWL 2 DL profile violations already present
  in the vendored files are counted and tolerated, while any violation the CAT ontology adds fails.
- Reasoning time grows with the import closure. A closure of about 20 FIBO ontologies takes a few
  seconds; importing all of FIBO (`AboutFIBOProd`) runs well past the hook's 5-minute limit. Import
  the specific FIBO ontologies the CAT ontology aligns to, not the whole release.
- Push to a **feature branch** and open a PR; CI runs there. The hook never pushes to `main`.
- To temporarily bypass during heavy WIP: comment out the PreToolUse block in `.claude/settings.json`
  (CI still backstops on the PR).
