# Claude Code setup for the CAT ontology build

Drop these files into the **root of `cat-data-model`** so the layout becomes:

```
cat-data-model/
├── CLAUDE.md                              # standing project memory (auto-loaded each session)
├── .claude/
│   ├── settings.json                      # registers the push gate hook
│   └── hooks/gate_push.py                 # PreToolUse: blocks `git push` on failed validation
├── scripts/validate_ontology.py           # shared imports + OWL 2 DL + reasoner + SHACL check (hook AND CI call it)
├── scripts/fetch_tools.py                 # downloads the pinned ROBOT jar (and optionally Konclude) into .tools/, checksum verified
├── scripts/vendor_imports.py              # indexes / verifies / fetches the vendored ontologies
├── scripts/benchmark_reasoners.py         # times the reasoners on the whole vendored set
├── scripts/test_*.py                      # self-tests for the validator and the vendoring tool
├── requirements-ontology.txt              # pinned Python dependencies for the scripts above
├── ontology/ontology/                     # the CAT ontology (base IRI https://w3id.org/cat-tlc/)
├── ontology/shapes/                       # SHACL shapes
├── ontology/validation/sample_data/       # valid_* and invalid_* fixtures
├── ontology/imports/                      # vendored FIBO 2026Q3 + the OMG ontologies it imports, and known_issues.json
├── .github/workflows/ontology-ci.yml      # CI: re-validate + prove generated artifacts aren't stale
└── .github/workflows/reasoner-benchmark.yml  # CI: times ELK, HermiT and Konclude on all of FIBO
```

## One-time install
```bash
# from the repo root
pip install -r requirements-ontology.txt      # rdflib + pyshacl, pinned
python3 scripts/fetch_tools.py                # ROBOT jar into .tools/ (needs Java 11+; CI uses Temurin 17)
python3 scripts/test_validate_ontology.py     # confirm the gate works on this machine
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
  gate is a no-op so it never blocks unrelated pushes. Without Java, ROBOT or the Python packages
  the affected checks are skipped locally with a warning; CI treats the same gap as a failure.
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
- The OWL checks run ROBOT 1.9.11 (OWL API 5), pinned by checksum in `scripts/fetch_tools.py`.
  Current FIBO needs no adjustments under it. OWL 2 DL profile violations that already exist in the
  vendored third-party files are counted and tolerated; any violation the CAT ontology adds fails.
- Two reasoners run, so the size of the import closure never blocks a push:
  - **ELK** always runs. It classifies the CAT ontology plus all of FIBO in about 4 seconds and
    catches problems that follow from the class hierarchy, existential restrictions and disjointness.
  - **HermiT** is complete for OWL 2 DL and runs within a time budget (`--dl-budget`, 100 s locally,
    30 minutes in CI). For the closures the CAT ontology uses today it finishes in about a second.
  - **If HermiT outruns its budget** (it does on all of FIBO, because of FIBO's 61,000 facts about
    individuals), two more runs replace it:
    - HermiT on the schema axioms alone, which is complete for the classes and takes under a minute
      on all of FIBO. It runs on every machine.
    - **Konclude**, a parallel OWL 2 DL reasoner, on everything: about 17 s for all of FIBO. It is
      published for Linux x86-64 only, so CI installs it (`fetch_tools.py --with-konclude`) and a
      Mac does not have it by default. To use it on a Mac, set `$KONCLUDE` to a wrapper script
      that runs the Linux binary in a container.
    In CI the check then passes only if Konclude finished clean. Locally, without Konclude, the
    push goes through with a warning once ELK and the schema run have passed.
  - **Known defects of the vendored files** are listed in `ontology/imports/known_issues.json`.
    A class listed there is reported but does not fail the gate; any other unsatisfiable class
    does, including a CAT class placed under a listed one. The validator warns when a listed
    class has become satisfiable, so the list does not go stale.
  - `scripts/benchmark_reasoners.py` and the `reasoner-benchmark` workflow time both, plus Konclude
    (a parallel OWL 2 DL reasoner), on the whole vendored set: the CAT ontology plus all 186
    vendored ontologies, 154,691 triples. Measured so far:

    | Run | Time | Result |
    |---|---|---|
    | ELK, everything | 8 s on a GitHub runner, 4 s on an M-series Mac | consistent; cannot see the 4 classes below |
    | HermiT, everything | did not finish in 3 hours (GitHub runner) | none |
    | HermiT, schema axioms only | 42 s on a GitHub runner | 4 unsatisfiable FIBO classes |
    | Konclude, everything | 7 s consistency + 9 s classification on a GitHub runner | consistent; the same 4 unsatisfiable FIBO classes |

    The 4 classes are a defect in FIBO 2026Q3 itself, outside the CAT ontology's current import
    closure; see "Known issues" in `ontology/imports/README.md`. Konclude 0.7.0 needs its input
    prepared (`prepare_for_konclude` in the validator): declarations of annotation properties are
    dropped, and `xsd:dateTimeStamp` is replaced by `xsd:dateTime`, on which it would otherwise
    crash. The replacement means Konclude cannot see a conflict that depends on a time zone being
    required; HermiT on the schema axioms reads the datatype unchanged.
- Push to a **feature branch** and open a PR; CI runs there. The hook never pushes to `main`.
- To temporarily bypass during heavy WIP: comment out the PreToolUse block in `.claude/settings.json`
  (CI still backstops on the PR).
