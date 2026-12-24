# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What this is

A data model for the U.S. broker-dealer trade lifecycle, aligned to SEC Rule 613 and FINRA CAT reporting (the Industry Member and CAIS technical specifications). It ships DDL in four dialects, Delta Live Tables pipelines, reference-data ingestion, diagrams, and a validator suite that checks everything against the pinned spec PDFs.

A formal ontology of the model (OWL 2 DL, SKOS, SHACL) is being built under `ontology/`; see "Ontology build" below.

Pinned spec versions, hashes and expected counts live in `guardrails/spec_pins.json`. Read versions and counts from there or from validator output; do not copy them from this file or from memory.

## Read before changing reference data, DDL or regulatory claims

1. `guardrails/VERIFICATION_PROTOCOL.md` — the four rules. Mandatory.
2. `guardrails/README.md` — what each validator checks and how the allowlists work.
3. `docs/ROOT_CAUSE_AUDIT.md` — why the rules exist: an earlier version of this repo contained fabricated CAT event codes.

## Stack

- SQL DDL in four dialects: Databricks Delta Lake, Apache Hive, Microsoft Fabric Lakehouse, Microsoft Fabric Warehouse (T-SQL)
- Layers, in the order data moves through them:
  - Transactional model: `ddl/CAT_PreTrade_DDL_*.sql`, split by subject area in `ddl/expanded-model/` and `ddl/expanded-model-hive/`. It includes the reference tables.
  - Silver, Data Vault 2.0: `ddl/dv2/`, plus the Silver files of each product under `ddl/equity/`, `ddl/option/`, `ddl/multileg/` and `ddl/cais/`.
  - Gold, star schema: `ddl/gold/`, plus the Gold files of each product in the same four directories.
  - There is no Bronze DDL and no Bronze-to-Silver pipeline in the repository. The DLT notebooks go from Silver to Gold.
- Python 3.11 in CI: validators in `guardrails/` (only dependency: `pypdf`), PySpark / Delta Live Tables notebooks in `dlt-pipelines/` and `ref-data-pipelines/`
- Mermaid and draw.io diagrams

## Commands

Run from the repo root.

```bash
pip install -r requirements.txt

# All nine validators (the same set CI runs)
for v in event_taxonomy no_fabrications python_syntax field_specifications \
         diagrams check_constraints cross_dialect_parity event_coverage \
         field_requirements; do
  python3 "guardrails/validate_$v.py" || break
done

python3 guardrails/validate_event_taxonomy.py --strict   # as CI runs it
python3 guardrails/test__ddl_parser.py                   # parser regression tests
python3 guardrails/test_validate_field_requirements.py   # tests of the event-table reader
python3 guardrails/validate_field_requirements.py --write  # regenerate the equity and multi-leg field requirements after a spec upgrade

ln -sf ../../guardrails/pre-commit .git/hooks/pre-commit # install the pre-commit hook

# Ontology (needs Java 11 or later; see README_SETUP.md)
pip install -r requirements-ontology.txt
python3 scripts/fetch_tools.py                # pinned ROBOT jar into .tools/
python3 scripts/vendor_imports.py check       # vendored ontologies match their manifest
python3 scripts/test_validate_ontology.py     # validator self-tests
python3 scripts/validate_ontology.py --strict # as CI runs it
python3 scripts/extract_model.py              # regenerate ontology/extract/ after a DDL or docs change
python3 scripts/extract_model.py --check      # as CI runs it
python3 scripts/align_concepts.py             # check ontology/alignment/concept_alignment.csv and regenerate
python3 scripts/align_concepts.py --probe     # test the subclass matches with the reasoner
python3 scripts/build_taxonomy.py             # regenerate ontology/ontology/cat-taxonomy.ttl and ontology/taxonomy/
python3 scripts/build_ontology.py             # regenerate ontology/ontology/cat-core.ttl and ontology/core/
python3 scripts/build_ontology.py --probe     # validate it with the full FIBO and Commons imports
python3 scripts/extract_code_lists.py --check # extracted code lists match their recorded checksums
python3 scripts/align_standards.py --check    # the FINOS CDM and ISO 20022 crosswalk is current
python3 scripts/build_shapes.py               # regenerate the SHACL shapes, ontology/constraints/ and the fixtures
python3 scripts/test_build_shapes.py          # shape tests, including the bulk tests that every shape has teeth
python3 scripts/build_mappings.py             # regenerate the R2RML mapping and the crosswalks in ontology/mapping/
python3 scripts/test_build_mappings.py        # mapping tests: the round trip from table rows to the fixtures
```

Each generator (`align_concepts.py`, `build_taxonomy.py`, `build_ontology.py`, `build_shapes.py`, `build_mappings.py`) also takes `--check`, which fails if its committed output is stale; that is the form CI runs. The other test files CI runs are `scripts/test_extract_model.py`, `test_align_concepts.py`, `test_align_standards.py`, `test_build_ontology.py`, `test_build_taxonomy.py` and `test_vendor_imports.py`. CI uses Java 17.

Each validator exits 0 on PASS. PASS-with-warning lines are intended: they list allowlisted gaps still open.

`dlt-pipelines/tests/` needs PySpark, pytest and a local Spark session (Java). Neither package is in a requirements file, and CI does not run these tests. They are of two kinds:

- Tests that need nothing deployed. They load a notebook, or one block of it, on local Spark with a stand-in for `dlt`, or check the notebook's source: for example `test_dim_snapshots.py`, `test_dim_columns.py`, `test_multileg_pipeline.py`, and most of `test_surrogate_keys.py` and `test_repair_matching.py`.
- Tests that read `gold.*` tables, so they need a Gold database to run against: `test_dim_scd2_invariants.py`, `test_fact_quality_gates.py`, `test_referential_integrity.py`, and the "in Gold" tests of the others.

The DLT pipelines deploy to Databricks (`databricks bundle deploy`). Nothing in this repository has run them there: every pipeline result recorded here comes from local Spark with a stand-in for `dlt`. There is no DDL execution step in CI, so parse or run changed DDL on the target dialect where you can, and say so when you could not.

CI has three workflows:

- `.github/workflows/validate-taxonomy.yml`: the nine validators, on every pull request and on push to `main`. Its job is named `validate`.
- `.github/workflows/ontology-ci.yml`: the ontology checks, on pull requests and on pushes to any branch but `main`, when the change touches `ontology/`, `ddl/`, `docs/`, `primary-sources/`, `guardrails/`, `scripts/`, `ref-data-pipelines/`, `dlt-pipelines/`, `README.md`, either requirements file or the workflow itself. It runs each generator in `--check` mode, the generator tests, the full-import probe and `validate_ontology.py --strict`. Its last two steps, which regenerate DQ, lineage and glossary files and fail if they are stale, run only when `ontology/generators/gen_*.py` exists. It does not exist yet (P6), so those steps do nothing today. Its job is also named `validate`.
- `.github/workflows/reasoner-benchmark.yml`: times the reasoners. Not a gate. It runs by hand, or when the benchmark script, `scripts/fetch_tools.py` or the workflow changes.

## Layout

| Path | Role |
|---|---|
| `primary-sources/` | Pinned spec PDFs and the CSVs extracted from them: event types, action types, CAIS enumerations, equity and multi-leg field requirements, and the published code lists pinned in `code_list_pins.json`. The source of truth. |
| `guardrails/` | Validators, `_ddl_parser.py`, `spec_pins.json`, allowlist CSVs (`known_*.csv`), pre-commit hook |
| `ddl/CAT_PreTrade_DDL_*.sql` | Full transactional model, one file per dialect |
| `ddl/expanded-model/`, `ddl/expanded-model-hive/` | The same model split by subject area (Delta and Hive) |
| `ddl/dv2/` | Data Vault 2.0 Silver: hubs, links, satellites, PIT, bridge, business vault |
| `ddl/gold/` | Dimensions, facts, views, `06_cat_field_mapping.csv` (Gold column to CAT field), submission generator |
| `ddl/equity/`, `ddl/option/`, `ddl/multileg/`, `ddl/cais/` | Per-product Silver and Gold, in each dialect |
| `dlt-pipelines/` | Silver-to-Gold DLT notebooks (`dim_pipelines/`, `fact_pipelines/`), their config, and tests (`tests/`, with `dim_notebook_harness.py`, which runs a dimension notebook locally with a stand-in for `dlt`) |
| `ref-data-pipelines/` | Ingestion for ISO, FIX, ISDA and CAT/CAIS taxonomies; manual refresh procedures |
| `diagrams/` | Mermaid (`full_model_er.mmd` is the entry point) and draw.io |
| `docs/` | Entity catalog, state machines, event coverage status, audit, branch-protection runbook |
| `audit/`, `reference/` | Reconciliation CSVs; business dictionary and schema summary |
| `ontology/` | The CAT ontology (`ontology/`), SHACL shapes (`shapes/`), fixtures (`validation/sample_data/`), vendored FIBO and OMG ontologies (`imports/`), generated P0 inventory (`extract/`), P1 alignment to FIBO and Commons (`alignment/`), P2 code lists (`taxonomy/`), P3 class and property lists (`core/`), P5 mapping and crosswalks (`mapping/`), P4 shape reports and evidence tables (`constraints/`) |
| `scripts/` | Ontology validator, vendoring and tool-fetch scripts, reasoner benchmark, and their tests |
| `MANIFEST.md`, `CHANGELOG.md` | File inventory; per-change history |
| `README_SETUP.md`, `requirements.txt`, `requirements-ontology.txt` | Setup for the ontology tooling; Python dependencies of the validators (`pypdf`) and of the ontology scripts (`rdflib`, `pyshacl`) |
| `.claude/` | `settings.json` and `hooks/gate_push.py`: the Claude Code hook that checks the ontology before a `git push` |
| `.github/` | The three workflows, `CODEOWNERS`, the pull request template |

## Rules to keep

Verification (from `guardrails/VERIFICATION_PROTOCOL.md`):

- **Primary source or no claim.** Every statement about CAT, CAIS, Rule 613 or FINRA rules cites the pinned document version and section. Search snippets, blog posts, model recall and earlier versions of this repo are not sources.
- **Reference data is extracted, not authored.** Never invent or guess an event code, enum value, message type or field name. If it cannot be traced to a table or section in a pinned PDF, it does not go in.
- **Validators must pass** before a commit that touches `primary-sources/`, `ref-data-pipelines/`, `ddl/`, `diagrams/` or `guardrails/`. Those are the paths the pre-commit hook watches; CI runs the validators on every pull request whatever it touches.
- **Counts come from the validator or the CSV**, never typed by hand.
- Tag claims in deliverables as `[VERIFIED]`, `[INFERRED]` or `[SPECULATION]`. Use `[VERIFIED]` only when the citation is in the same change.
- Do not edit a validator or an allowlist to make a failure go away. Allowlist entries need a finding ID and a reason, and a CHANGELOG mention. If a validator is wrong, fix the validator and say so.
- A spec upgrade follows the protocol's workflow: new PDF, new hash and count in `spec_pins.json`, re-extract the CSV section by section, update `CHANGELOG.md` and all version references.

DDL:

- A table's column set must match across every dialect it appears in (`validate_cross_dialect_parity.py`). Change all dialect files together; intended divergences go in `guardrails/known_parity_gaps.csv`.
- `CHECK (col IN (...))` values must resolve to a primary-source CSV.
- Every row in `ddl/gold/06_cat_field_mapping.csv` must point to a real table and column; every entity in a Mermaid diagram must have a `CREATE TABLE`.
- Gold rows carry `firm_roe_id` and `dv2_source_hk` (lineage back to Silver). Dimensions are SCD2.
- Follow the existing file header block (File, Purpose, Grain, ...) and numbered file names within each directory.

Housekeeping:

- Python and Markdown files under the pipelines carry the Apache-2.0 SPDX header. Five do not yet: `dlt_dim_event_type.py`, `dlt_fact_cat_customer_records.py`, `dlt_ref_cat_taxonomy.py`, `dlt_ref_cais_taxonomy.py` and `ref-data-pipelines/manual-procedures/02_cat_taxonomy_version_upgrade.md`. Give a new file the header.
- Update `CHANGELOG.md` (Keep a Changelog format) for any model, DDL, pipeline or guardrail change, and `MANIFEST.md` when files are added or removed.
- Commit messages use a `type(scope): summary` prefix, for example `docs(changelog): ...`.

Branches and pull requests:

- Never push to `main`. It is protected, for administrators too, and a direct push is rejected. Work on a branch and open a pull request.
- A pull request can merge when the `validate` check has passed, the branch is up to date with `main`, and every review conversation is resolved. No approving review is required. The required check is the name `validate`, and both `validate-taxonomy.yml` and `ontology-ci.yml` report a job under that name, so when `ontology-ci` runs for a change it has to pass as well: a pull request has been seen to stay blocked while it was still running.
- "Up to date" is enforced. If `main` moves after the checks pass, the pull request cannot merge until `main` is merged into the branch and the checks have run again. Check the state immediately before merging.
- Every change adds an entry at the top of `CHANGELOG.md`, so two open pull requests conflict there as soon as one of them merges. Resolve it by keeping both entries, newest first.
- Pull requests are squash-merged. The repository allows the other merge methods, but every merged pull request has used squash. The commit on `main` is the pull request title followed by its number, so write the title as `type(scope): summary`.
- The branch is deleted on GitHub when its pull request merges.
- Use `.github/PULL_REQUEST_TEMPLATE.md`, including its Verification and Self-audit checklists. It is a layout to fill in: tick only what was done, and say what was not run.
- `.github/CODEOWNERS` names the owner for everything, and lists the source-of-truth paths one by one: `primary-sources/`, `guardrails/spec_pins.json`, `guardrails/validate_*.py`, `docs/ROOT_CAUSE_AUDIT.md`, `CHANGELOG.md`, `.github/workflows/` and the deprecated `dlt_fact_cat_customer_records.py`. Code-owner review is not enforced by the branch protection.

## Ontology build (`ontology/`)

How to work:

- Work through the phase gates in order, and stop at each gate for the decisions it raises: P0 Extract → P1 Align → P2 Taxonomy → P3 Ontology → P4 Constraints → P5 Mapping → P6 Generators → P7 Validate+Ship. P0 is done; its output is `ontology/extract/`. P1's output is `ontology/alignment/`, and its gate is in `ontology/alignment/README.md`. P2's output is `ontology/ontology/cat-taxonomy.ttl` and `ontology/taxonomy/`, and its gate is in `ontology/taxonomy/README.md`. P3's output is `ontology/ontology/cat-core.ttl` and `ontology/core/`, and its gate is in `ontology/core/README.md`. P4's output is `ontology/shapes/cat-core-shapes.ttl`, `ontology/constraints/` and the fixtures in `ontology/validation/sample_data/`, and its gate is in `ontology/constraints/README.md`. P5's output is `ontology/mapping/` (the R2RML mapping and three crosswalks), and its gate is in `ontology/mapping/README.md`. Both `.ttl` modules, the shapes, the fixtures and the mapping are generated: never edit them by hand.
- Each phase is run with a script under `scripts/` that writes under `ontology/`, with tests and a CI check. Earlier versions of this file named skills to drive the phases (`cat-ontology-builder`, `fin-standards-alignment`, `relational-to-ontology`, `shacl-dq-generator`, `ontology-validate`); they are not installed, and the work does not depend on them.
- The model is read from the DDL by `scripts/extract_model.py`. Re-run it after any change to the DDL, the entity catalog or the relationship matrix.

Rules, in addition to the verification rules above:

- Extract entities, attributes, enum values and CAT event codes from the repo's source files, never from memory. Reconcile counts to source before modeling.
- Verify every external IRI (FIBO, FINOS CDM, ISO 20022) against the live spec before writing it. No guessed IRIs.
- Label external-standard claims `[VERIFIED]` (source URL), `[INFERRED]` or `[SPECULATION]`.
- Do not treat your own earlier output as evidence for later claims.
- Never overwrite source files; all generated artifacts go under `ontology/`.
- CAT event codes are case-sensitive (MENO, not meno).
- Position is Gold-layer only, never in Silver DV2.
- Vendored ontologies under `ontology/imports/` are never edited; refresh them as `ontology/imports/README.md` describes.

Decisions log (fill in during P0, then keep):

- Ontology base IRI: `https://w3id.org/cat-tlc/` (decided 2026-11-28). The w3id redirect is not registered yet: w3id requires the redirect target to be live first, so register it once the ontology is on `main` and published (see `ontology/w3id/README.md`).
- Scope: 90 concepts (decided 2026-12-14): the 83 transactional entities in the DDL plus the seven multi-leg, option and CAIS business concepts that exist only as Data Vault hubs. This replaces the earlier "93 entities", which no source file lists. `ontology/extract/scope.csv` is the list.
- Scope extended to 92 concepts (decided 2026-12-18): `multileg_quote` and `rfq`, the two hubs added to Silver when multi-leg orders and quotes were separated. The owner approved the quote hub; the RFQ hub follows from the decision to key the RFQ on `RFQID` as reported, since a Data Vault link needs a hub at each end. `multileg_quote` has no FIBO or Commons match and `rfq` is a close match to `Request`, so the 35 subclass matches are unchanged.
- Multi-leg orders and quotes (decided 2026-12-18): they are separate processes with separate keys. The 19 order events hang off `hub_multileg_order` (the Order Key) through `link_multileg_event`; the 6 quote events hang off `hub_multileg_quote` (the Quote Key) through `link_multileg_quote_event`. `RFQID` is the only field the specification gives both, so the link between them is the request for quote: `hub_rfq`, keyed on `RFQID` as reported, with `link_multileg_order_rfq` and `link_multileg_quote_rfq`. No table ties a quote to an order directly, because the specification gives no such key. Both event links carry `firm_roe_id`. The CAT fields of each event are on `sat_multileg_event_state` and `sat_multileg_quote_event_state`, all nullable; which are required for which event is in `primary-sources/cat_im_multileg_field_requirements.csv`.
- Multi-leg Gold (decided 2026-12-18, built 2026-12-21): one fact per process. `fact_multileg_order_events` holds the 19 order events and is keyed in CAT by the Order Key (`cat_reporter_imid`, `order_key_date`, `cat_order_id`); `fact_multileg_quote_events` holds the 6 quote events and is keyed by the Quote Key (`cat_reporter_imid`, `quote_key_date`, `quote_id`, `rfq_id`). Each has its own legs table, so a leg has one parent. `dim_rfq` links them: required on the quote fact, set on the order fact where the event carries an `RFQID`; `vw_multileg_rfq_activity` carries the RFQ to the order's other events through the Order Key. A column is `NOT NULL` only where every event of the fact must carry the field. A field that some events must carry has a `CHECK` naming those events. Both are generated from the requirements CSV and are not to be edited by hand. Both facts carry `firm_roe_id`, `action_type` and `error_roe_id`, with the rules of the other CAT facts, and `cat_reporter_imid`. `date_sk` and `event_type_sk` are `INT`, as on the dimensions.
- Target platform: both Databricks and Microsoft Fabric (decided 2026-12-14).
- Standards for P1 Align (decided 2026-12-14): FIBO and the OMG Commons ontologies first, because they are vendored under `ontology/imports/` and every IRI can be checked against those files. FINOS CDM and ISO 20022 follow in a second pass, once a pinned copy of each is in the repo.
- P1 result format (decided 2026-12-14): one row per concept in scope, giving the FIBO or Commons class, the kind of match (subclass, close match or no match), the evidence, and a `[VERIFIED]` or `[INFERRED]` label. The 16 reference entities are code lists: P1 aligns them to FIBO's code-list patterns, and P2 Taxonomy models them in detail.
- Code lists for P2 Taxonomy (decided 2026-12-14): a code list gets its values modelled only where a source for them is pinned in the repository. CAT event types and CAIS enumerations are modelled in full from `primary-sources/`. Country, currency and MIC point at the FIBO and LCC individuals already vendored, by IRI and without importing those files. Every other reference entity gets a scheme with no values until a source is pinned. Value lists enforced by a `CHECK` constraint are included; lists that appear only in column comments are not.
- Concept IRIs (decided 2026-12-14): `https://w3id.org/cat-tlc/code/<scheme>/<code>`, with the code in its original case and anything outside the unreserved characters percent-encoded. Collections are under `https://w3id.org/cat-tlc/collection/`. CAT event types are grouped into collections by the category and phase columns of the CSV; those groupings are the repository's own, not the specification's.
- P1 gate (decided 2026-12-14): the 35 subclass matches are accepted as parents, and the 20 unmatched concepts get classes with no FIBO or Commons parent.
- FIBO in the core module (decided 2026-12-14): parents are named by IRI and declared, not imported, so the local push gate stays fast. CI validates the module with every parent ontology imported in full (`build_ontology.py --probe`).
- Columns (decided 2026-12-14): audit columns (names starting with `_`) are left out; a foreign key the DDL states becomes an object property; every other column becomes a datatype property of its own table, named `<Class>.<column in camelCase>`. Names are converted mechanically from the DDL and nothing is renamed.
- Shared properties (decided 2026-12-14): properties are per table. Eight validity and lineage column names get a shared parent property, and a column is attached only when its DDL comment is word for word the common one.
- OWL and SHACL (decided 2026-12-14): OWL states what things are. `NOT NULL`, keys, allowed values, and the type of DATE columns (`xsd:date` is outside OWL 2 DL) are SHACL, in P4.
- Shape severity (decided 2026-12-14): a constraint the DDL declares (type, `NOT NULL`, one value per column, foreign key, `CHECK`, primary key) is a SHACL violation. A constraint read from a DDL comment (a code list, a length, a hub's business key) is a warning, and needs a quoted row in `ontology/core/code_column_links.csv`, `ontology/constraints/format_constraints.csv` or `ontology/constraints/hub_keys.csv`.
- Records and satellites (decided 2026-12-14): a record is one node. For a hub concept it is the hub row with its satellite rows, so a satellite column gets a type and a value list but no `sh:minCount` or `sh:maxCount`, even when the satellite says `NOT NULL`.
- SHACL validation (decided 2026-12-14): no RDFS inference is applied, because an `rdfs:range` would make any referenced node a member of the expected class and `sh:class` could never fail. Fixture names carry the expected result: `valid*` raises nothing, `invalid*` raises a violation, `warning*` raises a warning and no violation.
- Data Vault links (decided 2026-12-14): each link between hub concepts is a relationship class, with object properties to the concepts it connects and datatype properties for its own columns.
- Code lists on columns (decided 2026-12-14): a property names its code list only with recorded evidence: a stated foreign key, a `CHECK` constraint, or a row of `ontology/core/code_column_links.csv` quoting the DDL comment that supports it. Links read from comments are labelled `[INFERRED]`.
- Class names (decided 2026-12-14): names stay mechanical. An owner can rename a class through `ontology/core/name_overrides.csv`, with a reason.
- Pinned code lists (decided 2026-12-14): published lists are extracted into `primary-sources/` by `scripts/extract_code_lists.py` and pinned by URL and SHA-256 in `primary-sources/code_list_pins.json`; the published files are not redistributed. The firm's own lists are read from the reference pipeline's code. A pipeline row's FIX or FpML value is checked against the pinned standard and marked verified or not. A FIX value that FIX 4.4 lacks is looked up in the pinned FIX 4.2 and FIX Latest code sets, and each order-type row in the pipeline names the version that has its value; the generator checks it.
- FINOS CDM and ISO 20022 (decided 2026-12-14): aligned in a second pass, `ontology/alignment/second_pass/`, as a crosswalk. Neither has IRIs, so a close or broader match is an annotation on the class holding the target's name, never a subclass axiom. The releases are pinned by checksum in `sources.json` and not redistributed; the committed indexes hold names and structure only.
- Snapshot lists (decided 2026-12-14): country, currency and MIC are checked against the vendored snapshot as a warning, never a rejection, because the pipelines load current lists at run time.
- w3id registration (decided 2026-12-14): deferred to P7 Ship.
- Relationships (decided 2026-12-14): object properties are built from the foreign keys that the DDL states and that resolve to an existing entity and attribute. A foreign key stated only in `docs/relationship_matrix.csv` is carried as unverified.
- Primary keys (decided 2026-12-14): where neither the DDL nor the entity catalog states a key that exists, the catalog shows `-` and the ontology declares no key for that entity until an owner supplies one. The owner supplied the last one on 2026-12-14: `venue_asset_class` is keyed on `(venue_id, asset_class, effective_date)`, written in the catalog and in the table's DDL comment. No entity is without a key now.
- Hub keys (decided 2026-12-14): every hub concept has a business key, each a warning with its words quoted in `ontology/constraints/hub_keys.csv`. The quote is from the hub's table comment or from the `--` comment on one of its columns, which `scripts/extract_model.py` keeps. `cais_large_trader` is keyed on `large_trader_id` by the owner's decision, written into the hub's DDL comment. A foreign key one hub declares to another becomes an object property, so a leg's key is its order and `leg_seq`.
- Lists named in DDL comments (decided 2026-12-14): where a list's own file is not in the repository but DDL comments name its codes, those codes are modelled with the status `ddl_comment`, each quote checked against `ontology/taxonomy/comment_values.csv`. The list is known to be incomplete and is checked as a warning. Today: regulator and settlement venue. It is a stopgap until the seed files are committed.
- Comments follow the list (decided 2026-12-14): where a column's comment and the list its reference table holds disagree, the list wins and the comment is corrected, in every dialect file. The reference table is the one that enforces the column, and its rows are what the pipeline loads. A mismatch is left for the owner where the sources do not say which side is right; `ontology/constraints/README.md` lists those.
- Physical mapping (decided 2026-12-14): P5 writes it in W3C R2RML, generated from the property list and the keys. Identifiers are relative IRIs, so records live under the base IRI the deployer gives the processor, not in the ontology's namespace. An entity is identified by its primary key, a subtype by its parent's identifier, a hub concept or link by its hash key. The mapping is proven by a round trip: the valid fixtures become table rows, the rows go through the mapping, and the result must be the fixtures again.
- References in the mapping (decided 2026-12-14): a column holding a code of a reference table refers to every version of that code, because no rule states which version applies. A link reaches an instrument, venue or party through its core hub on the rule `ddl/dv2/dv2_mapping.md` states (the hub's business key is the entity's key), although the hub DDL comments say otherwise; the P5 gate records the conflict.
- Order types to CAT (decided 2026-12-14): the firm's order type is not the CAT field `orderType`, which allows `CAB`, `LMT` and `MKT`. `ontology/mapping/order_type_translation.csv` gives each of the 25 order types a CAT value: stated by the specification, read from its wording, or from the price rule alone. Every passage is quoted in `ontology/mapping/cat_spec_quotes.csv` with its PDF page, and the generator checks the quote is on that page. The translation is not yet applied in the Gold pipeline.
- Crosswalks (decided 2026-12-14): CAT events per entity and FIX tags per property are read from `docs/entity_catalog_expanded.md` and `docs/fix_tag_mappings.csv` and checked, never typed in. CAT fields are not tied to properties: the field map ends at Gold, and the Gold pipelines read Silver tables the DDL does not define.

Standards anchors (re-verify at build time; specs evolve):

- FIBO: https://spec.edmcouncil.org/fibo (OWL 2 DL; align Party, Instrument, Agreement)
- FINOS CDM: https://cdm.finos.org (Rosetta DSL, not OWL: map, never `owl:imports`). Pinned release: 7.13.0.
- ISO 20022 e-Repository: https://www.iso20022.org/iso20022-repository/e-repository (data dictionary, not OWL). Pinned release: 2026-09-04.
- CAT IM Tech Specs: https://www.catnmsplan.com/specifications

Quality gate (enforced): a PreToolUse hook (`.claude/hooks/gate_push.py`) blocks `git push` when `scripts/validate_ontology.py` fails (syntax, unvendored imports, OWL 2 DL profile, inconsistency, unsatisfiable classes, SHACL non-conformance). The hook runs it without `--strict`, so a check whose tooling is missing locally (Java, ROBOT, `rdflib`, `pyshacl`) is skipped with a warning and does not block the push. CI re-runs the same check with `--strict`, where a missing tool is a failure. The CI steps that would check generated DQ, lineage and glossary files do nothing until the P6 generators exist. Push to a feature branch and open a PR; never push to `main`.

## Known open issues

The pipeline and reference-data configs were brought in line with the pinned specs, but nothing under `dlt-pipelines/` or `ref-data-pipelines/` has been deployed or run on Databricks from this repo. One JSON config is read by code: `dlt_ref_cat_taxonomy.py` takes its quality rules from `ref-data-pipelines/configs/validation_rules.json`. No code reads the other configs. Known gaps:

- The three core Gold event facts carry the CAT Reporter IMID (2026-12-23): `cat_reporter_imid` and `cat_reporter_sk`, the key of `dim_cat_reporter`. Their load key, their row key and the uniqueness test in `test_referential_integrity.py` use `(event_date, cat_reporter_imid, firm_roe_id)`, the scope in which the specification makes a `firmROEID` unique, so a firm's several IMIDs are separate reporters. The pipelines read the IMID from the Silver detail satellites (`sat_order_event_details`, `sat_allocation_details`, `sat_quote_details`), which no DDL defines; Silver has to give it on every row, from the record or else from the file name, deletes included. `dim_party_sk` is still read from the party Silver names on the event and not through the reporter; `test_reporting_firm_is_the_firm_of_the_reporter_imid` reports a disagreement. Row keys written before this change were hashed from the party's business key, so a table loaded under the old rule needs a full refresh. Emulated locally, never run on Databricks.
- `fact_cat_customer_records.firm_roe_id` is described in the DDL as a CAIS submission identifier. The pinned CAIS specification does not use the term `firmROEID`; the column's source is not established.
- `dim_party` has no name column, so no Gold view shows a firm's name. Silver holds one (`sat_party_details.party_name`); bringing it to Gold is a DDL and pipeline change, and the dimension also holds natural persons.
- The taxonomy files under `ontology/` record the SHA-256 of the reference pipeline files they read their seed lists from. After any edit to `dlt_ref_fix_enums.py`, `dlt_ref_firm_taxonomy.py` or `dlt_ref_isda_conventions.py`, re-run `python3 scripts/build_taxonomy.py` and commit the result.
- `dlt_ref_cat_taxonomy.py` keeps SCD2 history in `ref_cat_event_type_history` through `dlt.apply_changes_from_snapshot`. That step has only been emulated locally, never run on Databricks. A full refresh would lose earlier spec versions, since the repo holds only the current spec's CSV. The pipeline sets `lifecycle_stage` to NULL because the primary source has no such attribute, and does not carry the spec section number, for which the DDL has no column.
- Surrogate keys (decided 2026-12-18): the six SCD2 dimensions get a deterministic key, the 64-bit xxHash of the business key and the version start, set in each dimension notebook after `apply_changes` (`dim_*_scd2` holds the history, `dim_*` is published from it with the key). `ddl/gold/05_etl_silver_to_gold.md`, Section 2.2, states the rule. The key code is the same block in six notebooks; `dlt-pipelines/tests/test_surrogate_keys.py` fails if they differ. `dim_date` and `dim_event_type` keep their keys. The three CAT event facts follow the same rule for their row keys; see below.
- Dimension validity (decided 2026-12-21): the six SCD2 dimensions are published at the grain of a day. `effective_start_date`, `effective_end_date` and `is_current` are set when `dim_*` is published from `dim_*_scd2`, from `__START_AT` and `__END_AT`. The version in force on a day is the one in force at the end of that day, so of several versions that start on one day only the last is published; a version ends the day before the next one starts, so `event_date BETWEEN effective_start_date AND effective_end_date` finds at most one version; a current version ends on 9999-12-31. `ddl/gold/05_etl_silver_to_gold.md`, Section 2.2, states the rule, and `dlt-pipelines/tests/test_dim_validity.py` fails if the six notebooks differ. The effective dates are the dates of the sequence in the session time zone.
- Dimension columns (2026-12-21, sources 2026-12-22): each of the six SCD2 dimension notebooks publishes exactly the columns of `ddl/gold/01_dim_tables.sql`, in its order and with its types, through a `DIM_<NAME>_SCHEMA` list. `dlt-pipelines/tests/test_dim_columns.py` compares it with the DDL and lists the Silver column behind every Gold column. Seven columns are written empty because Silver has no source: `dim_party.cat_imid` (see the IMID decision below); `dim_venue.venue_type` and `market_category`; `dim_account.account_holder_party_id_bk` (an account can have several owners in `link_party_account`, the DDL has room for one, and no rule says which); `dim_desk.desk_type`, `parent_desk_id_bk` and `lei`. The test fails if any other column is empty.
- Dimension change feed (decided 2026-12-22): the dimension notebooks read Silver's daily point-in-time snapshots and keep SCD2 history with `dlt.apply_changes_from_snapshot`, the snapshot day as the version. They read only tables and columns the Silver DDL defines; `dlt-pipelines/tests/test_dim_snapshots.py` checks that without running them, and runs each on Silver tables built from the DDL. A key missing from a later snapshot is closed. Two changes in one day are seen as one, and a snapshot that aged out of Silver's 7-day retention before the pipeline ran cannot be replayed. This has run only on local Spark with a stand-in for `dlt` that imitates the snapshot comparison; it has never run on Databricks.
- Silver was extended for the dimensions (2026-12-22), in `ddl/dv2/` and both Fabric files: `hub_trader`, `sat_trader_details`, `sat_trader_registration`, `sat_party_cat_ids` (CRD, FDID), `sat_party_regulatory`, `sat_instrument_identifiers`, `sat_account_custodian`, `pit_desk`, `pit_trader`; eight columns on existing satellites (`sat_party_details.lei`, `party_status`, `domicile_country`, `mifid_ii_category`; `sat_instrument_details.primary_listing_mic`; `sat_account_details.cat_large_trader_flag`; `sat_desk_details.desk_hierarchy_path`) and four load-date columns on `pit_party`, `pit_instrument` and `pit_account`. They carry only what Gold needs. Nothing loads them: no Bronze-to-Silver pipeline exists for any of these tables.
- CAT IMID (decided 2026-12-22, option A): a firm reports under several IMIDs (CAT IM 2.4.1, PDF p.43: "Most Industry Members have multiple IMIDs"), so the IMID is its own dimension, `dim_cat_reporter`, one row per IMID and version, naming the party it belongs to. Silver: `hub_cat_reporter`, `link_party_cat_reporter`, `sat_link_party_cat_reporter_validity`, `pit_cat_reporter`. Built so far: the dimension and its notebook, and the two multi-leg event facts, which carry `cat_reporter_sk` and find their firm through the reporter. The three core event facts (`fact_cat_order_events`, `fact_cat_allocations`, `fact_cat_quotes`) carry `cat_reporter_imid` and `cat_reporter_sk` since 2026-12-23 and are keyed on the IMID; they keep resolving the party directly. `dim_party.cat_imid` is no longer read by any fact, view or test, and stays in the DDL, empty; removing the column is a separate change.
- CAT IMID, assumptions that are not in the specification: an IMID belongs to one party at a time, and the IMID alone identifies the reporter. Section 2.4.1 says an Industry Member Identifier is assigned by an SRO to one of its members; it does not say two SROs cannot assign the same code. `hub_cat_reporter` is keyed on the IMID as reported.
- `ddl/gold/08_fabric_warehouse_variant.sql` does not match `ddl/gold/01_dim_tables.sql` for the dimensions: `dim_desk` there still has `desk_hierarchy`, `region` and `asset_class_coverage`, for one. The cross-dialect validator does not cover `ddl/gold/`. `dim_cat_reporter` was added to both.
- Dimension sources that rest on a reading of the Silver DDL, not on a statement in it: `incorporation_country` from `sat_party_details.jurisdiction_country`; `tax_residency` from `sat_party_classification.tax_jurisdiction`; `dim_venue.venue_category` from `sat_venue_details.venue_type`, whose listed values are the category's; `dim_venue.mic` as the segment MIC where there is one, else the operating MIC. `fdid` is kept on the party because the Gold DDL has it there; in CAIS a Firm Designated ID identifies an account or customer relationship, and whether it belongs on a party has not been examined.
- `ddl/gold/01_dim_tables.sql` declares a primary key on each dimension. `ddl/gold/08_fabric_warehouse_variant.sql` does not: Fabric Warehouse adds one with `ALTER TABLE`, not in `CREATE TABLE`.
- The foreign keys the Gold facts under `ddl/option/` and `ddl/cais/` declare to the dimensions name the dimensions' key columns, but they still cannot be created on Databricks as written. Those facts type `date_sk` and `event_type_sk` as `BIGINT` where `dim_date.date_sk` and `dim_event_type.dim_event_type_sk` are `INT`; the types must match. The multi-leg and equity facts were rebuilt with `INT`.
- `link_option_event` and `link_multileg_event` declare a foreign key to `silver.hub_event_type (event_type_hk)`. No DDL file defines that hub.
- Multi-leg pipeline (`dlt_fact_multileg_events.py`, 2026-12-21), what it does not do. It has run only on local Spark with a stand-in for `dlt`, never on Databricks. `instrument_sk` on the order fact, `trader_sk`, `desk_sk`, `account_sk` and `multileg_strategy_sk` are NULL, and so is `instrument_sk` on the quote legs: Silver has nothing to read them from. `source_batch_id` is the Silver link's `dv2_source_hk`, as before, because Silver has no batch identifier. `order_key_date` and `quote_key_date` are the hubs' key dates cast to timestamps, so they carry no time of day. The reporting firm is found by `dim_party.cat_imid`, one IMID per party, in the version effective on the event date. Order legs are the order's current legs attached to each of its events whose field table has `legDetails`, not the legs as each event reported them. The tables are rebuilt on each run, not loaded incrementally.
- Multi-leg Gold, open points. The row keys of the two facts and their legs are deterministic 64-bit hashes of `event_date`, `cat_reporter_imid` and `firm_roe_id` (and `leg_seq` for a leg); at a billion rows in one fact the chance of some two rows sharing a key is about 3%. The per-event `CHECK` constraints are enforced on Delta; Fabric Warehouse does not enforce them and Hive has none, so there the pipeline's rules are the only enforcement. `leg_side` has no `CHECK`: the old one allowed `BUY` and `SELL`, which is not checked against the specification's values for `side`. `ddl/gold/07_submission_generator.py` reads the order fact for `OptionEvents` and does not read the quote fact.
- Silver multi-leg, left as found: `hub_multileg_order` and the new `hub_multileg_quote` hold the key date as `DATE` where the specification's `orderKeyDate` and `quoteKeyDate` are timestamps; `sat_multileg_event_state` keeps its earlier summary columns (`event_qty`, `event_price`, `route_dest_imid`, `rejected_flag`, `cancel_reason`) beside the CAT fields; `sat_multileg_order_state.representative_ind` is `BOOLEAN` where the CAT field is a code; and order legs hang off the order while quote legs hang off the quote event. The specification does not say how widely an `RFQID` is unique, and whether it equals the FIX quote-request ID of `hub_quote_request` is not established.
- `ddl/gold/06_cat_field_mapping.csv`, multi-leg rows: `cat_event_codes` lists every multi-leg event whose table carries the field, and `required` is `Y` only when the Include Key is `R` on all of them. `validate_field_requirements.py` enforces both. The rows of the other facts have no such check, and their `required` and event lists have not been compared with the specification.
- Equity model of record (decided 2026-12-22): the equity facts under `ddl/equity/` (`fact_equity_order_events`, `fact_equity_quote_events`, `fact_equity_trade_events`, `fact_equity_fulfillment_events`, `fact_equity_allocation_events`; until 2026-12-23 `fact_order_events`, `fact_execution_events`, `fact_allocations`, `fact_quotes`) are the model of record for equity events, and carry the reporter. The three generic facts in `ddl/gold/02_fact_tables.sql` (`fact_cat_order_events`, `fact_cat_allocations`, `fact_cat_quotes`) are to be retired once the equity facts have a Silver source and a pipeline and the corrections and repair logic has been ported. Staged as multi-leg was: (1) the spec extract, done; (2) equity Silver, done as DDL; (3) the Gold facts, done as DDL; (4) the pipeline. Until step 4 the generic facts and their pipelines stay, and they read Silver tables no DDL defines (`link_order_event`, `sat_order_event_details`, `link_allocation`, `link_quote`, and 20 and 18 columns that `sat_allocation_details` and `sat_quote_details` do not have).
- Equity Silver (2026-12-22), in `ddl/equity/` in four dialects (`01_equity_silver_delta.sql`, `03_..._hive.sql`, `07_..._fabric_lakehouse.sql`, `08_..._fabric_warehouse.sql`), 19 tables. The 39 equity events fall into five families by the key their table carries: order (24 events, Order Key), quote (8, Quote Key), trade (2, Trade Key), fulfillment (3, Fulfillment Key), allocation (2, Allocation Key). Each has a hub, an event link whose `CHECK` admits its events only, and an event satellite with the fields of its events' tables. Key dates are `TIMESTAMP`, as the specification has them (the multi-leg hubs hold them as `DATE`). The event links carry `cat_reporter_imid` and `cat_reporter_hk`, `NOT NULL`: the IMID the record was reported under, from the event when given, else from the file. Trade and fulfillment side details are multi-active satellites. `dlt-pipelines/tests/test_equity_silver.py` holds the DDL to `cat_im_equity_field_requirements.csv`. The column types are from the specification's data types, read from the PDF by a script that is not in the repository; the names follow the equity Gold facts where the field mapping names one.
- Equity Silver, what it does not have. Nothing loads it. RFQID is not part of the quote hub key, as it is for multi-leg, because three of the eight equity quote events do not carry it; the quote reaches its request through `link_equity_quote_rfq`. Parent and prior order keys are satellite columns; no link relates an order to its parent or to the order it replaces. Route linkage (routedOrderID, routedQuoteID, session, sender and receiver IMIDs) is satellite columns only. The five hubs are not in the ontology's concept scope: `scripts/extract_model.py` takes concept hubs from `ddl/cais/`, `ddl/multileg/` and `ddl/option/`, and lists the equity hubs without making them concepts. Adding them takes five alignment decisions and is the owner's call.
- Equity Gold (2026-12-23), in `ddl/equity/` in four dialects, generated from the extract and the Silver model: one fact per family (`fact_equity_<family>_events`, with 86, 57, 42, 32 and 37 columns for order, quote, trade, fulfillment and allocation) and `fact_equity_trade_sides` and `fact_equity_fulfillment_sides` for the side details. Every field of the family's event tables is a column. `NOT NULL` is what every event of the fact requires; a field only some events require has a `CHECK` naming them (56 such rules on the five facts, 4 on the two side tables). Row keys are hashes set by the pipeline. Every fact carries `cat_reporter_imid` and `cat_reporter_sk`, and `party_sk` is found through the reporter. `dlt-pipelines/tests/test_equity_gold.py` holds all of this to `cat_im_equity_field_requirements.csv` and to the Silver satellites.
- Equity Gold, what it does not have. Nothing loads it: there is no equity pipeline, and the three generic facts and their pipelines are still there. The facts have no venue, trader, desk or account key: Silver has no source for them. `instrument_sk` is nullable: nothing says how a CAT symbol reaches `dim_instrument`. Aggregated orders are JSON columns. The per-event rules are enforced by the engine on Delta only. `ddl/gold/07_submission_generator.py` reads one table per file type, so for `OrderEvents` it reads the equity order fact and not the quote, trade or fulfillment facts.
- `ddl/gold/06_cat_field_mapping.csv`, equity rows: the 212 rows of the `fact_equity_*` tables are generated, and `validate_field_requirements.py` holds them to the extract by family (events listed, `required`) and fails if any field of any equity event table has no row. The four fields that are themselves a sub-table (`buyDetails`, `sellDetails`, `clientDetails`, `firmDetails`) have no row of their own: their fields are mapped on the side tables. The rows of the simple-option and CAIS facts have no such check.
- `CATReporterIMID` has Include Key `O` on all 39 equity and all 25 multi-leg events: the specification has it "populated in file names and optionally on CAT Events" (2.4.1.1). A Gold reporter IMID that is `NOT NULL`, as on the multi-leg facts, is therefore the reporter resolved from the event or else from the file it arrived in; Silver must carry the file's IMID for that, and nothing yet says it does.
- There is no DLT pipeline for `fact_cais_inconsistency` and no DDL for `ref_cais_enumeration`.
- CAT corrections are modelled in Gold as current state (decided 2026-12-17): `fact_cat_order_events`, `fact_cat_allocations` and `fact_cat_quotes` hold one row per record, with `action_type` (`NEW`, `COR`, `RPR`) and `error_roe_id`; a correction or repair replaces the row and a `DEL` removes it, through `dlt.apply_changes` on `(event_date, cat_reporter_imid, firm_roe_id)`. This has been emulated locally, never run on Databricks. It depends on the Silver detail satellites supplying `action_type`, `error_roe_id`, `load_date` and `cat_reporter_imid` per submitted version, and `ddl/dv2/` does not define those tables. A repair that changes the firmROEID or the event date is matched to its original through `cat_feedback_error.error_roe_id`, and the pipelines add a delete for the original; this needs the feedback loaded before the repair is processed, and no job in this repository populates `cat_feedback_error`. A delete that gives only an `errorROEID` gets its key from the same table; if the `errorROEID` is not there yet, the update of that fact stops until it is. The limits are listed in `ddl/gold/05_etl_silver_to_gold.md` Section 3.1.
- `actionType` values come from `primary-sources/cat_im_action_types.csv` (NEW, RPR, COR, DEL). There is no `FRC` in the specification; an earlier version of the equity Gold DDL had it.
- The three CAT event facts' row keys (`order_event_fact_sk`, `allocation_fact_sk`, `quote_fact_sk`) are deterministic, following the dimension rule: the 64-bit xxHash of `event_date`, `cat_reporter_imid` and `firm_roe_id`. The key code is the same block in the three fact notebooks; `dlt-pipelines/tests/test_surrogate_keys.py` fails if they differ. A 64-bit hash is expected to collide somewhere past a billion rows per fact (`ddl/gold/05_etl_silver_to_gold.md`, Section 3.1). The option, multi-leg and CAIS facts declare identity keys in their DDL and are unchanged.
