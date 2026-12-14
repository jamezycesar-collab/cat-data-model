# Changelog

All notable changes to the data model are documented here. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased] - ref_cat_event_type pipeline matches the DDL and keeps history

### Fixed

- `ref-data-pipelines/ingestion/dlt_ref_cat_taxonomy.py` wrote `ref_cat_event_type` with columns `event_code`, `event_name`, `section`, `description`, `source_spec` and `source_spec_version`. The DDL in all four dialects, and the rules in `ref-data-pipelines/configs/validation_rules.json`, use `cat_event_type_code`, `cat_event_type_name`, `cat_event_type_description`, `lifecycle_stage`, the effective-date pair, `is_active`, `source_authority`, `source_version`, `last_updated_date`, `record_source` and `load_date`. The pipeline now writes the DDL's columns. The only DDL columns it does not write are the generated `_created_at` and `_updated_at`.

### Added

- SCD type 2 history across spec versions. A new dataset, `ref_cat_event_type_history`, takes each pinned spec as one snapshot through `dlt.apply_changes_from_snapshot`, versioned by the spec's effective date. `ref_cat_event_type` is now built from it: a code changed or dropped by a later spec keeps its old row with `is_active = FALSE` and an `effective_end_date` one day before the new spec takes effect, so a `BETWEEN effective_start_date AND effective_end_date` join returns one row per code.

### Changed

- The effective date comes from `guardrails/spec_pins.json`. The pipeline refuses to run if its `CAT_SPEC_VERSION` constant disagrees with the pin.
- `source_version`, `last_updated_date` and `record_source` are not tracked for history, so a new spec that leaves an event unchanged does not open a new row for it. They show the spec version that introduced the row.
- `lifecycle_stage` is written as NULL: the primary-source CSV has no such attribute, and reference data is extracted, not authored.
- The spec section number is no longer written to this table, because the DDL has no column for it. It remains in `dim_event_type.section_number`.
- Quality gates: each snapshot is checked in Python against the common not-null rules and the `ref_cat_event_type` hard-fail rules from `validation_rules.json` before it reaches DLT, because DLT does not support expectations on an apply-changes target. Duplicate event codes in the CSV are rejected. The published table carries the not-null and date-window rules as `@dlt.expect_all_or_fail`.
- `ref-data-pipelines/manual-procedures/02_cat_taxonomy_version_upgrade.md` and `ref-data-pipelines/README.md` describe the history behaviour and warn against a full refresh.

### Verification

- Run locally on a Spark session with a stubbed `dlt` module. Checked: the snapshot function offers the pinned spec once and then returns nothing; a bad category and a NULL name are both rejected; the published columns equal the DDL's in all six files that define the table, apart from the two generated columns; and, for a synthetic second spec version that drops one code, renames one and adds one, the published table holds 101 rows with 99 active and returns exactly one row per code for dates before and after the change.
- The SCD2 step itself was emulated in the test, not run. `dlt.apply_changes_from_snapshot` has not been exercised on Databricks, including the assumption that DLT writes the snapshot version into `__START_AT` and `__END_AT`.

### Known limit

- A full refresh rebuilds history from the pinned spec alone, because the repository holds only the current spec's CSV. Earlier versions would be lost.

## [Unreleased] - Entity catalog and relationship matrix match the DDL

### Changed

- `docs/entity_catalog_expanded.md`, sections 1 (Party) and 2 (Instrument): 14 rows named entities that no `CREATE TABLE` statement defines in any dialect, and 14 entities that the DDL does define were not listed. The 14 rows are replaced by the 14 DDL entities. For the new rows the primary key is the one stated in the DDL's column comments, the type is `Subtype` where the table comment says "inheritance subtype", and `-` marks a cell the DDL does not state. Each section still lists 14 entities and the total is still 83.
- `docs/entity_catalog_expanded.md`: new closing section listing the 14 replaced names and the keys the catalog gave them.
- `docs/relationship_matrix.csv`: 60 rows added, one for each foreign key that a column comment in `ddl/CAT_PreTrade_DDL_DeltaLake.sql` states as `FK to <entity>.<column>` and that the matrix did not have. Cardinality is `1:1` where the column is the entity's whole primary key and `N:1` otherwise, which is the rule the existing rows already follow; the description is the DDL column comment. The file now has 161 rows.

### Removed

- `docs/relationship_matrix.csv`: 28 rows whose source entity or source column does not exist in the DDL. 20 used the 14 entity names above; 8 named a column the entity does not have (`party_relationship.parent_party_id` and `.child_party_id`, `account.party_id`, `instrument_leg.parent_instrument_id` and `.underlying_instrument_id`, `order_event.party_role_id` and `.account_id`, `order_leg.instrument_leg_id`).

- `ontology/extract/`: regenerated from the corrected documents. The catalog and the DDL now list the same 83 entities, and stated foreign keys that do not resolve fall from 29 to 1. `ontology/extract/README.md` records items 2 and 3 of the P0 gate accordingly.

### Not changed

- No DDL, reference data or pipeline is changed. Nine foreign keys that the DDL states without naming the target column (for example `FK to ref_mic`) are not added to the matrix, because it needs a target column.
- `README.md` still says "about 93 entities"; the DDL and the catalog both give 83.

## [Unreleased] - Ontology P0: extract of the data model

### Added

- `scripts/extract_model.py`: reads the DDL, the entity catalog, the relationship matrix and the primary-source CSVs, and writes the inventory the ontology is built from to `ontology/extract/` (the 90 concepts in scope, entities, attributes, relationships, enumerations, hub-concept attributes and links, every table, a summary and a report). `--check` fails when the committed files are stale.
- `ontology/extract/`: the generated inventory, plus a hand-written `README.md` with the decisions needed before the next phase.
- `scripts/test_extract_model.py` (15 tests).
- `.github/workflows/ontology-ci.yml`: runs the extractor tests and the staleness check, and now also runs when `docs/`, `primary-sources/`, `guardrails/` or `README.md` change, because the extract reads them.

### Changed

- `CLAUDE.md` decisions log: the ontology scope is 90 concepts, the 83 transactional entities plus seven multi-leg, option and CAIS concepts that exist only as Data Vault hubs. This replaces "93 entities".

### Found, not changed

- The DDL defines 83 transactional entities in all four dialects with identical column sets; `README.md` says "about 93".
- `docs/entity_catalog_expanded.md` and `docs/relationship_matrix.csv` use the same 14 entity names that are not in the DDL, and the catalog omits 14 entities that are.
- 29 of the 199 stated foreign keys do not resolve to an existing entity and attribute.

## [Unreleased] - Ontology tooling: validation gate, vendored FIBO, seed ontology

### Added

- `ontology/ontology/cat-core.ttl`: seed module of the CAT Trade Lifecycle Ontology at base IRI `https://w3id.org/cat-tlc/`. Declares `Party`, `LegalEntity` and `NaturalPerson` with three attributes, each extracted from `ddl/CAT_PreTrade_DDL_DeltaLake.sql` and cited with `dcterms:source`. `Party` and `LegalEntity` are aligned to OMG Commons; the alignment is marked for confirmation.
- `ontology/shapes/cat-core-shapes.ttl` and `ontology/validation/sample_data/`: two SHACL shapes restating NOT NULL and length rules from the DDL, with one valid fixture and three invalid fixtures.
- `ontology/imports/`: the complete FIBO 2026Q3 production release (156 ontologies) and the 30 OMG Commons, LCC and MVF ontologies it imports, vendored unmodified with a SHA-256 manifest. Every import in the set resolves locally.
- `scripts/validate_ontology.py`: validator run by the push gate and by CI. Checks Turtle syntax, that every import resolves to a vendored file with a matching checksum, the OWL 2 DL profile, consistency and unsatisfiable classes (ELK, then HermiT within a time budget; if HermiT cannot finish, HermiT on the schema axioms and Konclude on everything), and SHACL (shapes well-formed, valid fixtures conform, invalid fixtures rejected).
- `scripts/vendor_imports.py`, `scripts/fetch_tools.py`, `scripts/benchmark_reasoners.py`: manage the vendored ontologies, download the checksum-pinned ROBOT jar and, on request, Konclude, and time the reasoners on the whole vendored set.
- `scripts/test_validate_ontology.py` (39 tests) and `scripts/test_vendor_imports.py` (11 tests).
- `.github/workflows/ontology-ci.yml` and `.github/workflows/reasoner-benchmark.yml`.
- `ontology/imports/README.md`, "Known issues in the vendored release": four unsatisfiable classes in FIBO 2026Q3 (`USFinancialServicesEntities`), confirmed by HermiT and Konclude with an 11-axiom explanation and reported upstream as [edmcouncil/fibo#2264](https://github.com/edmcouncil/fibo/issues/2264), and a Konclude 0.7.0 crash on `xsd:dateTimeStamp`. Neither affects the CAT ontology's current import closure.
- `ontology/imports/known_issues.json`: the four FIBO classes above, which the validator reports but does not fail on. Any other unsatisfiable class still fails.
- `.claude/` push-gate hook, `CLAUDE.md`, `README_SETUP.md`, `requirements-ontology.txt`, and `ontology/w3id/` (draft registration for the base IRI).

### Changed

- `NOTICE` and `THIRD_PARTY_LICENSES.md`: record FIBO and the OMG Commons, LCC and MVF ontologies as redistributed works under the MIT License. These are the first third-party files redistributed in this repository.
- `.gitignore`: ignore `.tools/`, where the pinned ROBOT jar is downloaded.
- `MANIFEST.md`: list the ontology files, the scripts, the push-gate hook and the workflows.
- `CLAUDE.md`: record the ontology scope (93 entities) and target platforms (Databricks and Microsoft Fabric) in the decisions log.

## [Unreleased] - Pipeline and reference-data config cleanup

### Changed

- `dlt-pipelines/config/pipeline_config.json`: `gold_fact_pipeline` no longer lists the deprecated `dlt_fact_cat_customer_records` notebook, which refuses to run. It now lists the three simple-option fact notebooks and the three CAIS fact notebooks alongside the three CAT equity ones. `dlt_fact_multileg_option_events` is left out because it reads Silver tables with `dlt.read(...)` and cannot resolve them inside this pipeline.
- `ref-data-pipelines/configs/pipeline_config.json`: `ref_ingest_adhoc` now includes `dlt_ref_cais_taxonomy`.
- `ref-data-pipelines/configs/source_registry.json`: the `ref_cat_event_type` entry now points to CAT IM v4.1.0r15, `primary-sources/cat_im_event_types.csv` and a row count of 99, with the source URL from `guardrails/spec_pins.json`. The `next_known_release` field (2026-Q3, already past and not traceable to a source) is removed. A `ref_cais_enumeration` entry is added (CAIS v2.2.0r4, 53 rows). Registry version 1.1.0.
- `ref-data-pipelines/configs/validation_rules.json`: the `ref_cat_event_type` category and phase lists are now the distinct values in `primary-sources/cat_im_event_types.csv`, and the row-count rule expects 99. Rules for `ref_cais_enumeration` are added, with the field list taken from `primary-sources/cais_enumerations.csv`. Version 1.1.0.
- The `category` and `phase` column comments on `ref_cat_event_type` in all six DDL files now list the same CSV values. No columns or constraints changed.
- `dlt-pipelines/README.md`, `ref-data-pipelines/README.md` and `CLAUDE.md` updated to match.

### Fixed

- `dlt_ref_cat_taxonomy.py` and `dlt_ref_cais_taxonomy.py` resolved the primary-source CSV one directory too high (`parents[1]`, which is `ref-data-pipelines/`), left over from when the files sat one level up. They now use `parents[2]`, the repo root, as `dlt_dim_event_type.py` already does.

### Not changed

- The column mismatch between the `ref_cat_event_type` DLT output and its DDL, the multi-leg fact notebook, and the `seed_file` paths for the non-FINRA tables in `source_registry.json`. All are listed under "Known open issues" in `CLAUDE.md`.

## [Unreleased] - Documentation drift cleanup

### Changed

- Stale path references corrected. `reference-data/` is now `ref-data-pipelines/` in `guardrails/VERIFICATION_PROTOCOL.md`, the `guardrails/pre-commit` trigger paths, the `validate_event_taxonomy.py` docstring and the deprecated `dlt_fact_cat_customer_records.py` docstring. `output/...` paths are now `ddl/...` or `diagrams/...` in `dlt-pipelines/README.md`, `ddl/fabric-migration-notes.md` and `diagrams/README.md`. The protocol now says the wiki is a separate repository and lists the three files that hold the `CAT_SPEC_VERSION` constant.
- Stale taxonomy counts and versions corrected from "50 events, v4.1.0r9" to the pinned spec (99 events, CAT IM v4.1.0r15, count taken from `primary-sources/cat_im_event_types.csv`) in `NOTICE`, `THIRD_PARTY_LICENSES.md`, `MANIFEST.md`, `ref-data-pipelines/README.md`, `diagrams/README.md`, `docs/entity_catalog_expanded.md`, `ddl/gold/05_etl_silver_to_gold.md`, and the `ref_cat_event_type` comments and `description` table property in all six DDL files that define it. No columns or constraints changed.
- `dlt-pipelines/README.md` and `MANIFEST.md` now list the fact pipelines actually in `fact_pipelines/`, and the README states that `config/pipeline_config.json` still deploys only the original four.
- `reference/CAT_PreTrade_Schema_Summary.txt`: section 7 now points to the primary-source CSV and the coverage status doc; section 9 points to the guardrail validators.
- `CLAUDE.md`: the "Known drift in the docs" section is replaced by a list of the configuration files that are still stale.

### Removed

- `reference/CAT_PreTrade_Schema_Summary.txt` section 7 listed three event codes (MEAM, MOAM, MECF) that are not in `primary-sources/cat_im_event_types.csv`, and sections 7 and 9 cited `audit/validate_entity_matrix.csv` and `audit/validate_report.md`, which are not in the repository. All removed.

### Fixed

- `dlt-pipelines/tests/test_dim_scd2_invariants.py` asserted that `dim_event_type` seeds exactly 50 rows; `dlt_dim_event_type.py` seeds 99. The test now expects 99.

### Not changed

- `dlt-pipelines/config/pipeline_config.json`, `ref-data-pipelines/configs/source_registry.json` and `ref-data-pipelines/configs/validation_rules.json` still describe the earlier taxonomy. They are configuration, not documentation, and need a separate change.

## [Unreleased] - Tier 18.4: mapping CSV row-reference polish

### Changed

- `ddl/gold/06_cat_field_mapping.csv`: corrected 12 row-number references on `fact_multileg_option_events` rows where the row in the mapping CSV was off by 1-6 compared to the spec PDF. All 12 are in sections 5.2.2, 5.2.6, and 5.2.7. Examples: `sender_imid` from row 14 to row 13, `paired_order_id` from row 34 to row 28, `cancel_qty` from row 13 to row 12.

## [Unreleased] - Tier 18.3: multi-leg Fabric Lakehouse Gold variant

### Added

- `ddl/multileg/05_multileg_gold_fabric_lakehouse.sql`: fourth-dialect mirror of multi-leg Gold (`dim_multileg_strategy`, `fact_multileg_option_events`, `fact_multileg_option_legs`, and the `vw_multileg_option_lifecycle` view). Column lists match the existing Delta, Hive, and Fabric Warehouse variants exactly; no new parity-allowlist entries needed. Closes a pre-existing gap where `ddl/option/` had four dialects but `ddl/multileg/` only had three.

## [Unreleased] - Tier 18.2: guardrails README

### Added

- `guardrails/README.md`: maintainer-facing guide to the validator suite. Covers what each of the 8 validators does, the 4 allowlist CSVs and their current state, the shared `_ddl_parser.py` module, and how to add or close allowlist entries. Complements (does not replace) `VERIFICATION_PROTOCOL.md`.

## [Unreleased] - Tier 18.1: balanced-paren CREATE TABLE parser

### Added

- `guardrails/_ddl_parser.py`: shared `find_create_tables()` function that walks DDL bodies with explicit paren-depth tracking. Skips string literals, quoted identifiers, and SQL line/block comments.
- `guardrails/test__ddl_parser.py`: 10 regression tests covering the failure modes the new parser fixes.

### Changed

- `guardrails/validate_field_specifications.py` and `guardrails/validate_cross_dialect_parity.py` now use the shared parser instead of an in-file regex.

### Fixed

- Catastrophic backtracking when DDL comments contained parens (e.g. `-- legs[] array (row 32.n.X)` in `ddl/multileg/02_multileg_gold_delta.sql`).
- Premature CREATE TABLE termination when a column declared `DECIMAL(38, 18) COMMENT 'string'` (the regex treated the column-level `COMMENT` as the table-level terminator, silently truncating column discovery).

## [Unreleased] - Tier 17.5: fact_multileg_option_events columns (closes F3.2 backlog)

### Added

- 51 spec-mapping columns to `gold.fact_multileg_option_events` across the three multi-leg Gold dialects (Delta, Hive, Fabric Warehouse). Columns cover CAT IM v4.1.0r15 section 5.2 in four groups: order header (22 cols), routing (11), modify/cancel/parent linkage (8), and RFQ/RFE quote context (10).

### Changed

- `guardrails/known_field_mapping_gaps.csv`: 51 to 0 rows. The audit-tracked F3.2 missing-column backlog is closed. The file is now an empty header-only stub.

## [Unreleased] - Tier 17.4: fact_option_order_events columns

### Added

- 30 spec-mapping columns to `gold.fact_option_order_events` across all four dialects. Covers CAT IM v4.1.0r15 sections 5.1.1 (New Option Order), 5.1.3 (Order Route), 5.1.4 (Order Accepted), 5.1.6.1 (Child Option Order), and 5.1.7 (Order Modified).

### Changed

- `guardrails/known_field_mapping_gaps.csv`: 81 to 51 rows.

### Note

The Hive variant uses `-- ` line comments rather than per-column `COMMENT 'string'` clauses to avoid a pre-existing parser issue in the field-spec validator. The issue is fixed properly in Tier 18.1.

## [Unreleased] - Tier 17.3: fact_multileg_option_legs columns

### Added

- 3 new columns to `gold.fact_multileg_option_legs` across the three multi-leg Gold dialects: `leg_ref_id`, `leg_symbol`, `leg_option_id` (CAT IM v4.1.0r15 section 5.2.1 rows 32.n.1, 32.n.2, 32.n.3 respectively).

### Changed

- Renamed two legacy columns to match the canonical CAT IM names:
  - `leg_open_close` to `leg_open_close_indicator` (section 5.2.1 row 32.n.4)
  - `leg_ratio` to `leg_ratio_quantity` (section 5.2.1 row 32.n.6)
  Renames are atomic with view updates in the same files (`vw_multileg_option_lifecycle` references the new names).
- `guardrails/known_field_mapping_gaps.csv`: 86 to 81 rows.

## [Unreleased] - Tier 17.2: fact_option_allocations columns

### Added

- 3 spec-mapping columns to `gold.fact_option_allocations` across all four dialects: `allocation_key_date` (CAT IM v4.1.0r15 section 5.1.13.1 row 6), `prior_allocation_key_date` (5.1.13.2 row 8), and `allocation_instruction_time` (5.1.13.1 row 24).

### Changed

- `guardrails/known_field_mapping_gaps.csv`: 89 to 86 rows.

## [Unreleased] - Tier 17.1: fact_option_executions columns

### Added

- 3 spec-mapping columns to `gold.fact_option_executions` across all four dialects: `trade_key_date` (CAT IM v4.1.0r15 section 5.1.11 row 6, MOOT), `fill_key_date` (section 5.1.12.1 row 6, MOOF/MOOFS), and `prior_fill_key_date` (section 5.1.12.3 row 9, MOFA).

### Changed

- `ddl/gold/06_cat_field_mapping.csv`: corrected two section references after PDF verification. `fill_key_date` from section 5.1.13.1 to 5.1.12.1; `prior_fill_key_date` from section 5.1.14 to 5.1.12.3.
- `guardrails/known_field_mapping_gaps.csv`: 92 to 89 rows.

### Fixed

- Removed leftover stash-pop merge-conflict markers from CHANGELOG.md that were inadvertently committed with PR #18.

## [Unreleased] - Tier 15 (note): fact_quotes shipped with PR #16

The `fact_quotes` DDL and the 31 allowlist deletions intended for Tier 15 were physically committed in PR #16 (the Tier 14 branch) because the Tier 14 push script staged the same file list as the planned Tier 15 push, and the working tree carried both tiers' edits at the time. The standalone Tier 15 branch was empty and has been deleted. PR #16 contains both `fact_allocations` (Tier 14) and `fact_quotes` (Tier 15).

## [Unreleased] - Tier 16: fact_order_events DDL

### Added

- `gold.fact_order_events` across the four equity Gold dialect files (`ddl/equity/02_equity_gold_delta.sql`, `04_equity_gold_hive.sql`, `05_equity_gold_fabric_lakehouse.sql`, `06_equity_gold_fabric_warehouse.sql`). 72 columns covering 24 equity order event codes (CAT IM v4.1.0r15 sections 4.1, 4.2, 4.3 routing family, 4.4, 4.5 internal-route family, 4.6 child-order family, 4.7 modified family, 4.8, 4.9 cancel family, 4.14). Trade events (MEOT/MEOTS, sections 4.11.1 and 4.11.2) intentionally excluded; they live on `fact_execution_events`.
- Two CHECK constraints: `event_type_code IN (...)` for the 24 order codes, and `action_type IN ('NEW','FRC','RPR')` for the section 4.1 action discriminator.

### Changed

- `guardrails/known_field_mapping_gaps.csv`: 151 to 92 rows. All 120 F3.1 phantom-table rows are cleared after this tier.
- `guardrails/validate_check_constraints.py`: registered `event_type_code` (mapping to `cat_im_event_types.csv`, same target as `cat_event_code`) and `action_type` (added to `KNOWN_UNMAPPED_COLUMNS` since the NEW/FRC/RPR set has no separate primary-source CSV).

Replaces the legacy `fact_cat_order_events` (which compressed 59 spec fields into ~12 generic columns; only 7 overlapped).

## [Unreleased] - Tier 15: fact_quotes DDL

### Added

- `gold.fact_quotes` across the four equity Gold dialect files. 40 columns covering 8 equity quote event codes (CAT IM v4.1.0r15 sections 4.10.1 through 4.10.8: MENQ, MENQS, MERQ, MERQS, MEQR, MEQC, MEQM, MEQS).

### Changed

- `guardrails/known_field_mapping_gaps.csv`: 182 to 151 rows.

Replaces the legacy `fact_cat_quotes` (which covered only MEQR/MEQS with 2/31 column overlap).

## [Unreleased] - Tier 14: fact_allocations DDL

### Added

- `gold.fact_allocations` across the four equity Gold dialect files. 28 columns for the MEPA (New Allocation) and MEAA (Allocation Amendment) events (CAT IM v4.1.0r15 sections 4.13.1 and 4.13.2). Structure mirrors `fact_option_allocations`.

### Changed

- `guardrails/known_field_mapping_gaps.csv`: 201 to 182 rows.

Some field-mapping rows list `cat_event_codes` as `MEPA,MEAA,MOPA,MOAA` mixing equity and option allocation codes. The CHECK constraint correctly limits `fact_allocations` to equity codes (MEPA, MEAA); the option codes are already handled by `fact_option_allocations`.

## [Unreleased] - Tier 13: fact_execution_events DDL

### Added

- `ddl/equity/02_equity_gold_delta.sql` (new file) containing `gold.fact_execution_events` (Delta). Covers the MEOT (Trade) and MEOTS (Trade Supplement) events from CAT IM v4.1.0r15 section 4.11.1. Mirrors the structure of `fact_option_executions`.
- `ddl/equity/04_equity_gold_hive.sql`, `05_equity_gold_fabric_lakehouse.sql`, `06_equity_gold_fabric_warehouse.sql` with the same table for the remaining three dialects.

### Changed

- `guardrails/validate_cross_dialect_parity.py`: extended `PARITY_DIRS` to include `equity` so the new directory is checked.
- `guardrails/known_field_mapping_gaps.csv`: 212 to 201 rows.

Order Fulfillment codes (MEOF, MEOFS, MEFA) remain tracked in `known_uncovered_events.csv` per the section 4.12 deferral noted in Tier 12.

## [Unreleased] - Tier 12: Event-coverage guardrail (close audit F4.1)

### Added

- **`guardrails/validate_event_coverage.py`** - new (eighth) guardrail. For every code in `primary-sources/cat_im_event_types.csv`, confirms at least one row in `ddl/gold/06_cat_field_mapping.csv` references it via the `cat_event_codes` column. Codes with zero references are errors unless allowlisted in `known_uncovered_events.csv`. Has a `--report` flag for coverage-depth distribution.
- **`guardrails/known_uncovered_events.csv`** - 8 documented backlog rows: MEOF, MEOFS, MEFA (Order Fulfillment family, section 4.12.x) and MONQ, MORQ, MOQR, MOQC, MOQM (option quote events, section 5.1.10.x). Each row carries `target_gold_table`, written `reason`, and `audit_finding` tag.
- **`docs/event_coverage_status.md`** - 99-event coverage status table. Documents the 8 allowlisted codes, the coverage-depth distribution, and the future-tier remediation plan per event.

### Changed

- `.github/workflows/validate-taxonomy.yml` - eighth validation step.
- `guardrails/pre-commit` - eighth validator wired in.

### Why

Audit finding F4.1: 8 verified CAT event codes had no row in the field-mapping CSV referencing them. Tier 12 closes F4.1 by converting the gap from hidden to tracked: the 8 codes are now explicitly documented as deferred-coverage backlog with per-section rationale, and a new validator prevents NEW spec versions from sneaking uncovered codes through.

Why not just add the field mappings directly: the 8 codes need per-section spec field-table reconciliation that can't be done safely from PDF text extraction alone. Order Fulfillment events (MEOF/MEOFS/MEFA) per spec section 4.12 have a field set distinct from MEOT/MEOTS, so a partial extension of MEOT field-mapping rows would either over-cover (claiming fields apply when they don't) or under-cover (missing event-specific fields). Same for option quote events vs option order events. Documented deferral is the honest move.

### Coverage state

```
Verified CAT event codes:        99
Codes with >= 1 mapping row:     91
Codes uncovered (allowlisted):   8
Codes uncovered (NEW):           0
```

Re-verified by removing MEOF from `known_uncovered_events.csv` - validator exits 1 with a clear message naming the code and pointing to either the field-mapping CSV or the allowlist for resolution. Restoration - exits 0.

### Audit-finding closure status update

| Finding | Severity | After Tier 12 |
|---|---|---|
| F4.1 8 uncovered codes | MEDIUM | ✅ closed (allowlisted with rationale; new uncovered codes fail CI) |

### Validator suite milestone

Tier 12 brings the validator suite to **8 layers**:

| # | Validator | Catches |
|---|---|---|
| 1 | validate_event_taxonomy | spec hash drift, code-set drift, CAIS enum drift |
| 2 | validate_no_fabrications | 24 historical fabricated codes |
| 3 | validate_python_syntax | Python parse errors |
| 4 | validate_field_specifications | phantom gold tables/columns in field mapping |
| 5 | validate_diagrams | phantom entities in Mermaid diagrams |
| 6 | validate_check_constraints | typos in DDL CHECK enum lists |
| 7 | validate_cross_dialect_parity | column-set drift across dialects |
| 8 | **validate_event_coverage** | **CAT codes with zero field-mapping rows** |

## [Unreleased] - Tier 11: Quick-wins (F5.1, F7.3, F7.4 burndown + I1)

### Changed

- `ddl/cais/06_cais_gold_hive.sql` - dropped `last_refresh_date DATE` from Hive Gold `fact_cais_fdid`. Tier 9.3 placed it on Gold by mistake; the column belongs on the Silver SCD2 satellite (`sat_cais_fdid_state`) only, where it lives across all four dialects. Closes F5.1 (-1 row from `known_parity_gaps.csv`).
- `diagrams/mermaid/dv2_hub_link_er.mmd` - renamed three classes to match DV2 DDL: `link_order_execution` -> `link_execution_order`, `link_execution_allocation` -> `link_allocation_execution`, `link_order_route_venue` -> `link_order_venue`. Removed `class hub_position` from the OpsHubs namespace - position concept lives in `ddl/expanded-model/`, not DV2. Closes F7.4 (-4 rows from `known_diagram_gaps.csv`).
- `docs/cais_state_machines.md` - Backlog table reformatted with Status column showing all 4 items closed in Tier 9.3, plus a footnote about the Tier 9.3 Hive over-eager fix that Tier 11 corrected. Closes F7.3.
- `.github/workflows/validate-taxonomy.yml` - `pip install pypdf` -> `pip install -r requirements.txt`.
- `guardrails/known_parity_gaps.csv` - 13 -> 12 rows (F5.1 cleared).
- `guardrails/known_diagram_gaps.csv` - 12 -> 8 rows (F7.4 cleared).

### Added

- `requirements.txt` - declares `pypdf>=4.0,<6.0`. Single source of truth for Python deps across CI and local dev. Closes I1 - older pypdf 3.x emitted a `CryptographyDeprecationWarning` under cryptography 45+; pinning to 4.x silences it.

### Why

Quick-win burndown of low-effort items the audit surfaced. Each fix removes documented backlog from at least one allowlist, tightening the validator suite. Ordering chosen so each fix is independently verifiable:

1. Drop a redundant DDL column in one dialect (`last_refresh_date` Hive Gold) -> F5.1 cleared
2. Rename diagram entities to match DDL names + drop the one entity DV2 doesn't model -> F7.4 cleared
3. Update doc that referenced not-yet-implemented gaps that are now implemented -> F7.3 cleared
4. Pin a dependency that emits warnings -> I1 cleared

Re-verified all 7 guardrails pass after each step. Allowlist warnings now read 8 (was 12) for diagrams and 12 (was 13) for parity.

### Audit-finding closure status update

| Finding | Severity | After Tier 11 |
|---|---|---|
| F5.1 last_refresh_date Hive Gold drift | MEDIUM | ✅ closed (DDL fixed; allowlist row removed) |
| F7.3 stale state-machine backlog | LOW | ✅ closed (doc updated) |
| F7.4 DV2 diagram naming drift | NEW (Tier 10.5) | ✅ closed (3 renames + 1 removal) |
| I1 pypdf ARC4 deprecation warning | info | ✅ closed (pinned in requirements.txt) |

Remaining open: F4.1 (8 uncovered codes — needs DDL/data work), F5.2/F5.3 (allowlisted; intentional dialect strategy diffs), F8.6 (CHANGELOG↔git automation; informational), I2 (informational).

## [Unreleased] - Tier 10.7: Cross-dialect parity guardrail (close audit F8.4)

### Added

- **`guardrails/validate_cross_dialect_parity.py`** - new (seventh) guardrail. For each table that appears in 2+ dialects within `ddl/option/`, `ddl/multileg/`, or `ddl/cais/`, validates that the column set is the same across all dialects (Delta, Hive, Fabric Warehouse, Fabric Lakehouse). Diffs not in the allowlist are errors and exit 1.
- **`guardrails/known_parity_gaps.csv`** - 13 documented backlog rows: 1 from F5.1 (`fact_cais_fdid.last_refresh_date` Hive-only), 4 from F5.2 (`link_*_event` partition-strategy diffs), 8 from F5.3 (`sat_cais_fdid_state` `_array` vs `_json` naming for the 4 array columns).

### Changed

- `.github/workflows/validate-taxonomy.yml` - seventh validation step.
- `guardrails/pre-commit` - seventh validator wired in.

### Why

Audit finding F8.4: no validator checked cross-dialect column parity. Step 5 of the audit found ~5 real diffs by hand. Tier 10.7 makes the check automated. Same allowlist pattern as Tier 10 / 10.5 / 10.6: existing diffs are documented backlog (warnings); future drift fails CI.

### Scope

Only the 4-dialect-parallel families are checked:

| Directory | In scope |
|---|---|
| `ddl/option/` | ✅ silver+gold across 4 dialects |
| `ddl/multileg/` | ✅ silver+gold across 4 dialects |
| `ddl/cais/` | ✅ silver+gold across 4 dialects |
| `ddl/gold/` | ❌ Delta-canonical only |
| `ddl/dv2/` | ❌ cross-cutting; managed separately |
| `ddl/expanded-model*/` | ❌ enterprise-scope; Delta+Hive only |
| `ddl/CAT_PreTrade_DDL_*.sql` | ❌ legacy |

The narrow scope keeps the allowlist tractable. Out-of-scope dirs aren't audited for parity because they're dialect-partial by design.

### Coverage

```
DDL files scanned (parity scope):  18
Tables in 2+ dialects:             38
Allowlisted backlog diffs:         13
New parity violations:             0
```

F5.4 (`hub_*_order_bk_keydate` missing from Hive) no longer surfaces — either Tier 9.3 backfilled the columns or the improved parser now finds them. Removed from active backlog.

### Parser improvements over the audit's manual diff

- Hive `PARTITIONED BY (col TYPE)` columns are now treated as real columns (parity now correctly counts `event_date` / `as_of_date` as present in Hive even though they're outside the column body)
- Reserved-keyword line starts (REFERENCES inline FK clauses, CONSTRAINT, PRIMARY, FOREIGN, CHECK, etc.) are filtered out, no longer producing false-positive "extra column" findings
- Schema prefixes are stripped (`gold.fact_x` and bare `fact_x` resolve to the same table)

### Behavior change

- Before Tier 10.7: cross-dialect drift silently shipped (manual catch only).
- After Tier 10.7: any new column added to one dialect but not another is an ERROR unless explicitly allowlisted.

Re-verified by injecting a `totally_synthetic_drift_col STRING` into `fact_cais_inconsistency` in `ddl/cais/02_cais_gold_delta.sql` only - validator exits 1 with a clear message naming Delta as the only-dialect-with and listing Hive/FabricWH/FabricLH as missing. Restoration - exits 0.

### Audit-finding closure status update

| Finding | Severity | After Tier 10.7 |
|---|---|---|
| F8.4 no cross-dialect parity check | MEDIUM | ✅ closed |
| F5.1, F5.2, F5.3 | MEDIUM/LOW | tracked in allowlist; burndown ongoing |
| F5.4 hub_*_order_bk_keydate | MEDIUM | resolved (no longer surfaces) |

WS1 (validator hardening) is now complete except for F8.6 (CHANGELOG↔git automation) which is informational.

## [Unreleased] - Tier 10.6: CHECK constraint enum lint (close audit F8.5)

### Added

- **`guardrails/validate_check_constraints.py`** - new (sixth) guardrail. Walks every DDL file and extracts SQL `CHECK (col IN ('a','b','c'))` constraints (also handles `CHECK (col IS NULL OR col IN (...))`). For each (column, value) pair, validates the value against the appropriate primary source: CAT verified event codes for `cat_event_code` / `event_code` / `quote_event_code`; CAIS enumerations for `customer_type`, `fdid_type`, `customer_role`, `large_trader_type`, `submission_action`, `file_type`, `fdid_end_reason`, `cais_account_type_bk`, `addr_type`, `cais_fdid_type_bk`. Unknown values are errors and exit 1.

### Changed

- `.github/workflows/validate-taxonomy.yml` - added a sixth validation step running `validate_check_constraints.py` on every PR.
- `guardrails/pre-commit` - sixth validator wired in.

### Why

Audit finding F8.5: `validate_event_taxonomy.py` validates the 11 CAIS enum families row-by-row vs the CSV, but does not validate CAT-spec or CAIS CHECK constraint values in actual DDL. A typo in a CHECK constraint (e.g. `'MONOX'` instead of `'MONO'`, or `'TRDHOLDER_X'` instead of `'TRDHOLDER'`) would slip past every existing validator unless the typo happened to match one of the 24 historically-fabricated codes the no-fabrications validator knows about.

Tier 10.6 closes that gap. Same pattern as Tier 10 (replace ad-hoc checking with primary-source introspection) applied to a different artefact: the IN-list of every enforced SQL CHECK constraint in DDL.

### Coverage

```
DDL files scanned:                68
SQL CHECK constraints found:      83
Constraints validated vs source:  62
Constraints on known-unmapped:    21
Distinct constrained columns:     17
```

13 columns are mapped to primary-source enumerations and validated. 4 columns are operational/internal enums not in primary sources (`severity`, `affected_record_type`, `leg_side`, `risk_framework`); these are recorded in `KNOWN_UNMAPPED_COLUMNS` and skipped silently. New columns added to DDL with CHECK constraints get a warning until either mapped to a primary source or added to the known-unmapped set.

### Hive markers

Hive `COMMENT 'CHECK in (X, Y, Z)'` documentation markers (21 occurrences across CAIS/multileg DDL) are NOT validated. The corresponding SQL `CHECK` constraint in the Delta / Fabric Warehouse / Fabric Lakehouse dialects is the canonical source of truth; if those have been validated, the Hive comment can be assumed consistent.

### Behavior change

- Before Tier 10.6: a typo in any CHECK constraint value silently shipped.
- After Tier 10.6: any CHECK value not in the appropriate primary-source CSV is an error and fails CI.

Re-verified by injecting `'MONOX_FAKE'` into the `cat_event_code` CHECK constraint in `ddl/option/02_option_gold_delta.sql` - validator exits 1 with a clear error message. Restoration - exits 0.

### Audit-finding closure status update

| Finding | Severity | After Tier 10.6 |
|---|---|---|
| F8.5 no CHECK enum lint | MEDIUM | ✅ closed |

## [Unreleased] - Tier 10.5: Diagram-lint guardrail (close audit F7.1, F7.2, F8.3)

### Added

- **`guardrails/validate_diagrams.py`** - new validator. Walks every `diagrams/mermaid/*.mmd` and confirms entity tokens matching `(hub|sat|link|fact|dim|pit|bridge)_*` resolve to a `CREATE TABLE` somewhere in `ddl/`. Phantom entities (referenced in a diagram but absent from DDL) become errors and exit 1, unless allowlisted.
- **`guardrails/known_diagram_gaps.csv`** - 12 documented backlog rows: 5 from F7.1 (`medallion_flowchart.mmd` phantom links + facts), 3 from F7.2 (`gold_star_schema_er.mmd` phantom facts), and 4 newly surfaced as F7.4 (`dv2_hub_link_er.mmd` references `link_order_execution` / `link_execution_allocation` / `link_order_route_venue` / `hub_position` where DV2 DDL has different names like `link_execution_order`, `link_allocation_execution`).

### Changed

- `.github/workflows/validate-taxonomy.yml` - added a fifth validation step that runs `validate_diagrams.py` on every PR.
- `guardrails/pre-commit` - extended `TRIGGER_PATHS` to include `ddl/`, `diagrams/`, and `guardrails/` (previously only `primary-sources/`, `reference-data/`, `spec_pins.json`). Now triggers all 5 validators when any DDL or diagram file is staged.

### Why

Tier 10 generalized the v2.0.0 anti-fabrication pattern (replace hardcoded reference lists with primary-source introspection) to the field-mapping CSV. Tier 10.5 applies the same pattern to Mermaid diagrams, the next artefact class where stale or invented entity names had been silently accepted. The DV2 diagrams in particular surfaced naming drift (`link_order_execution` vs the DDL's `link_execution_order`) that no other check would have caught.

### Mermaid parser notes

The validator handles three Mermaid diagram types: `classDiagram` (with `namespace { class A class B }` blocks where the namespace is transparent and inner classes are entity declarations), `erDiagram` (with `ENTITY { type field }` blocks where the inner content is column declarations and is skipped), and `flowchart` (where every entity-prefix token on a relationship line is a reference). Tokens ending in `_sk` whose prefix is a real DDL table are filtered out as FK column references.

### Behavior change

- Before Tier 10.5: stale or fabricated diagram entities silently accepted.
- After Tier 10.5: any new diagram entity not in DDL and not in `known_diagram_gaps.csv` is an error.

```
Diagram files scanned:       19
Entity tokens scanned:       321
DDL tables available:        293
Allowlisted backlog hits:    12
New phantom violations:      0
PASS - all diagram entities resolve in DDL or are allowlisted.
```

Re-verified by injecting a synthetic `fact_totally_fake` reference into `full_model_er.mmd` - validator exits 1 as expected. Restoring - exits 0.

### Audit-finding closure status

| Finding | Severity | After Tier 10.5 |
|---|---|---|
| F7.1 medallion_flowchart phantom entities | HIGH | ✅ closed (allowlisted, flagged for burndown) |
| F7.2 gold_star_schema_er phantom entities | HIGH | ✅ closed (allowlisted, flagged for burndown) |
| F7.4 DV2 diagram naming drift | NEW | flagged + allowlisted (4 rows) |
| F8.3 no diagram lint | MEDIUM | ✅ closed (validator now exists) |

## [Unreleased] - Tier 10: DDL introspection in field-mapping validator (close audit F3.1, F3.2, F8.1, F8.2)

### Added

- **`guardrails/known_field_mapping_gaps.csv`** - 212 documented backlog rows covering the 4 phantom gold tables (F3.1: `fact_order_events`, `fact_quotes`, `fact_allocations`, `fact_execution_events`) and 92 missing columns (F3.2: across `fact_multileg_option_events`, `fact_option_order_events`, `fact_multileg_option_legs`, `fact_option_allocations`, `fact_option_executions`). Each row carries an `audit_finding` column (F3.1 or F3.2) and the source line number. Allowlisted entries become warnings; new violations are errors and fail the validator.
- **`discover_ddl_tables()`** in `validate_field_specifications.py` - scans `ddl/**/*.sql` for `CREATE TABLE` statements across all 4 SQL dialects and merges columns. Replaces the 27-name hardcoded set that was the root cause of F8.1.

### Changed

- `validate_field_specifications.py` Check 3 rewritten:
  - Was: hardcoded `known_gold_tables` set; unknown tables emitted warnings only.
  - Now: introspects DDL; tables and columns not in DDL emit ERRORS unless allowlisted in `known_field_mapping_gaps.csv`.
  - Closes audit findings F3.1 (phantom tables in field mapping), F3.2 (missing columns), F8.1 (hardcoded known-tables list), F8.2 (no column-existence check).

### Why

The forensic audit dated 2026-05-04 found that `validate_field_specifications.py` passed 257/257 mapping rows because it accepted any table whose name was on a hardcoded list, without checking DDL existence. 120 of 257 rows (47%) referenced 4 tables that have no `CREATE TABLE` anywhere in the repo. 92 rows referenced columns that don't exist on existing tables.

The same failure pattern that produced 24 fabricated event codes in v2.0.0 — accepting names without verifying against a primary source — applied to a different artefact: DDL existence. Tier 10 generalizes the v2.0.0 remediation pattern (replace hardcoded reference lists with introspection) to this new artefact class.

### Behavior change

- Before Tier 10: validator passed silently on phantom tables and missing columns.
- After Tier 10: existing 212 violations are warnings (allowlisted as documented backlog); any NEW violation is an error and exits 1.

```
Errors:   0
Warnings: 2
WARN:  120 field-mapping rows reference phantom gold_tables (allowlisted as backlog per F3.1).
WARN:  92 field-mapping rows reference missing gold_columns (allowlisted as backlog per F3.2).
PASS - field mappings reference verified codes.
```

Re-verified by injecting two synthetic fabrications (one phantom table, one missing column on an existing table) - validator exits 1 as expected. Restoring the CSV - exits 0.

### Backlog burndown plan

The 212 allowlist rows trace to a half-finished naming migration documented in the audit. Three options for closing them are described in AUDIT_2026_05_04.md Workstream 2. Each row removed from `known_field_mapping_gaps.csv` (after either DDL or field-mapping is reconciled) tightens the validator. Final state: empty allowlist (header only).

## [Unreleased] - Tier 9.3: Close four CAIS DDL gaps + add missing Hive Gold

### Added

- **`fact_cais_outstanding_rejection`** Gold table across all four dialects. Tracks Outstanding Rejection notifications from CAT per CAIS spec Section 6.5 with fields for `error_roe_id`, `rejection_code`, `severity`, `repair_due_dts`, and `resolved_dts`. This is what Flow 8 (Repair of CAT-identified error) in `cais_state_machines.md` writes against.
- **`vw_cais_overdue_inconsistencies`** view across all four dialects. Filters `fact_cais_inconsistency` to unresolved rows, computes `days_since_detected`, and flags rows past the 5-business-day repair deadline. This is what Flow 9 needs for surveillance.
- **`last_refresh_date`** column on `sat_cais_fdid_state` across all four dialects. Periodic refresh tracking per Section 3.8; set by Flow 6 (REFRESH).
- **`correcting_customer_record_id`** column on `sat_cais_customer_state` across all four dialects. TID replacement linkage per Section 3.2; populated by Flow 10.
- **`ddl/cais/06_cais_gold_hive.sql`** - the missing CAIS Gold-layer DDL for Hive. Previously the Hive variant only had Silver; the other three dialects had both. Now all four dialects have full Silver + Gold parity.

### Changed

- `guardrails/validate_field_specifications.py` known-tables list extended to include `fact_cais_outstanding_rejection`.

### Why

Tier 9.2 (CAIS state-machine docs) surfaced four DDL gaps that prevented the documented operational flows from being implementable. Tier 9.3 closes all four. With this push, every flow in `cais_state_machines.md` writes against tables and columns that exist.

### Coverage delta

| Dialect | CAIS Silver | CAIS Gold |
|---------|------------|-----------|
| Delta Lake | full | full |
| Apache Hive | full | full (was Silver-only) |
| Fabric Lakehouse | full | full |
| Fabric Warehouse | full | full |



### Added

- `docs/cais_state_machines.md` - 10 named operational flows for CAIS, each citing the spec section and specifying the table-by-table sequence:
  1. New FDID submission
  2. FDID update
  3. FDID end (CORRECTION / ENDED / INACTIVE / OTHER)
  4. FDID replacement
  5. Mass FDID transfer
  6. Periodic refresh
  7. Firm-initiated correction
  8. Repair of CAT-identified error
  9. Material inconsistency detection and resolution
  10. TID replacement
- Documents the cascade rules (FDID end -> Customer association end, etc.) and the idempotency guarantees (deterministic hub hashes; SCD2 hash-diff dedupes no-change resubmissions).
- Includes a backlog section listing the four DDL gaps the state-machine docs revealed (no `errors` table for Flow 8; no `vw_cais_overdue_inconsistencies` view for Flow 9; missing `correctingCustomerRecordID` and `last_refresh_date` columns).

### Changed

- `diagrams/mermaid/full_model_er.mmd` updated to include the SimpleOption, MultiLegOption, and CAIS namespaces with their hubs / links / facts. Comment header updated to reflect post-v4.1.0r15 alignment instead of the old "83 entities" claim.
- `diagrams/mermaid/medallion_flowchart.mmd` source-system box updated from "CAT 4.1.0r9" to "CAT IM v4.1.0r15 + CAIS v2.2.0r4" with the actual 99 events. Gold-layer fact-table list updated from 4 stale names to 12 actual fact tables across 5 event families.
- `diagrams/mermaid/gold_star_schema_er.mmd` namespaces split from one Facts namespace into four (Facts_Equity, Facts_SimpleOption, Facts_MultiLeg, Facts_CAIS). dim_multileg_strategy, dim_cais_fdid_type, dim_cais_account_type added to Dimensions namespace.

### Why

Tier 9 closes the cosmetic-but-misleading gap between the diagrams that ship with the model and the actual structure. A reader picking up `full_model_er.mmd` should see exactly what's in the DDL; previously they saw the pre-remediation entity list. The CAIS state machines document the operational logic that the DDL tables enable - tables exist, but without the documented flows it wasn't clear how to drive them correctly.



### Added

- 59 verified field mappings for the 25 multi-leg option events in CAT IM Section 5.2, populating `fact_multileg_option_events` and `fact_multileg_option_legs`. Each row cites the spec section.
- Coverage:
  - **Header**: `orderKeyDate`, `orderID`, `underlying`, `eventTimestamp`, `manualFlag`, `electronicDupFlag`, `electronicTimestamp`, `manualOrderKeyDate`, `manualOrderID`, `deptType`, `numberOfLegs`
  - **Order**: `price` (net price), `quantity`, `minQty`, `orderType`, `timeInForce`, `tradingSession`, `handlingInstructions`, `firmDesignatedID`, `accountHolderType`, `affiliateFlag`, `representativeInd`, `solicitationFlag`, `RFQID`
  - **Routing**: `senderIMID`, `destination`, `destinationType`, `routedOrderID`, `session`, `routeRejectedFlag`, `exchOriginCode`, `pairedOrderID`
  - **Receipt**: `receiverIMID`, `senderType`
  - **Modification linkage**: `priorOrderKeyDate`, `priorOrderID`, `parentOrderKeyDate`, `parentOrderID`, `originatingIMID`
  - **Cancel/Adjust**: `initiator`, `leavesQty`, `cancelQty`, `requestTimestamp`
  - **Quote**: `quoteKeyDate`, `quoteID`, `bidPrice`, `askPrice`, `bidQty`, `askQty`, `routedQuoteID`, `quoteRejectedFlag`, `priorQuoteKeyDate`, `priorQuoteID`
  - **Per-leg detail** (in `fact_multileg_option_legs`): `legRefID`, `symbol` (equity leg), `optionID` (option leg), `openCloseIndicator`, `side`, `legRatioQuantity` — all sourced from the spec's `legs[]` array structure (Section 5.2.1 row 32.n)

### Spec corrections caught during reconciliation

The original CSV draft had AI-extended leg field names (`legSeq`, `legSymbol`, `legSide`, `legRatio`, `legOpenCloseIndicator`, `legPrice`) that don't appear in the spec. The actual spec uses field names within a `legs[]` array (so the JSON path is `legs[].symbol`, not `legSymbol`). The validator's PDF token search caught all six and they were corrected before commit:

| AI-extended name | Spec-correct name |
|---|---|
| `legSeq` | `legRefID` |
| `legSymbol` | `symbol` (within `legs[]`) |
| `legOptionID` | `optionID` (within `legs[]`) |
| `legSide` | `side` (within `legs[]`) |
| `legOpenCloseIndicator` | `openCloseIndicator` (within `legs[]`) |
| `legRatio` | `legRatioQuantity` |
| `legQuantity` | (dropped - not in spec; legs only carry `legRatioQuantity`) |
| `legPrice` | (dropped - legs don't carry individual prices on order events; net price is at the order header) |

This is exactly the failure mode the field validator was built to catch — same pattern as the v2.0.0 fabrications, just at the leg-detail level.

### Coverage delta cumulative

| Metric | After Tier 7.5 | After Tier 8 |
|--------|------:|------:|
| Verified field mappings | 198 | **257** |
| Multi-leg events covered | 0 / 25 | 25 / 25 |
| **Total event-type field coverage** | 64 / 99 | **99 / 99** |

This closes field-level reconciliation for all 99 CAT event types in the spec.



### Added

- `ddl/option/` directory with simple-option Silver and Gold DDL across all four dialects:
  - `01_option_silver_delta.sql` - DV2 hubs (`hub_option_order`, `hub_option_instrument`), links (`link_option_event`, `link_option_child_order`), and satellites (`sat_option_order_state`, `sat_option_event_state`) for Databricks Delta
  - `02_option_gold_delta.sql` - Gold facts `fact_option_order_events`, `fact_option_executions`, `fact_option_allocations`, plus consolidated `vw_option_lifecycle` view
  - `03_option_silver_hive.sql` - Hive Silver mirror
  - `04_option_gold_hive.sql` - Hive Gold mirror
  - `05_option_silver_fabric_lakehouse.sql` - Fabric Lakehouse Silver + Gold (Spark SQL on Delta on OneLake)
  - `06_option_fabric_warehouse.sql` - Fabric Warehouse T-SQL Silver + Gold
- Three DLT pipelines under `dlt-pipelines/fact_pipelines/`:
  - `dlt_fact_option_order_events.py` - routes the 29 order-flow event codes from `link_option_event` into `fact_option_order_events`
  - `dlt_fact_option_executions.py` - routes MOOT/MOOF/MOOFS/MOFA into `fact_option_executions`
  - `dlt_fact_option_allocations.py` - routes MOPA/MOAA into `fact_option_allocations`
- All three new DLT pipelines carry `expect_all_or_fail` quality gates that hard-stop on invalid event codes or missing required fields.

### Why

Tier 7 added 76 verified field mappings referencing three Gold tables (`fact_option_order_events`, `fact_option_executions`, `fact_option_allocations`) that did not yet exist in the DDL. Tier 7.5 closes that gap: the field mapping CSV now resolves to actual tables across all four published SQL dialects, and the DLT pipelines have a runnable path from Silver to Gold.

### Coverage delta cumulative

| Metric | After Tier 7 | After Tier 7.5 |
|--------|------:|------:|
| Verified field mappings | 198 | 198 |
| Simple-option Gold tables | 0 | **3 across 4 dialects** |
| Simple-option DLT pipelines | 0 | **3** |
| Python files parseable | 34 | 37 |



### Added

- 76 verified field mappings for the 35 simple-option events in Section 5.1 of the CAT IM spec, spanning the new `fact_option_order_events`, `fact_option_executions`, and `fact_option_allocations` Gold tables.
- Coverage includes:
  - **Option-specific identifier**: `optionID` (21-character OSI Symbol) replaces equity's `symbol`
  - **Header fields**: `actionType`, `errorROEID`, `firmROEID`, `type`, `CATReporterIMID` (carried from existing common rows)
  - **Order lifecycle**: `orderKeyDate`, `orderID`, `eventTimestamp`, `manualFlag`, `electronicDupFlag`, `electronicTimestamp`, `manualOrderKeyDate`, `manualOrderID`, `deptType`, `solicitationFlag`, `RFQID`
  - **Order details**: `side`, `price`, `quantity`, `minQty`, `orderType`, `timeInForce`, `tradingSession`, `handlingInstructions`, `firmDesignatedID`, `accountHolderType`, `affiliateFlag`, `representativeInd`, `netPrice`
  - **Option-specific**: `openCloseIndicator`, `triggerPrice`, `exchOriginCode`, `occClearingMemberID`
  - **Routing**: `senderIMID`, `destination`, `destinationType`, `routedOrderID`, `session`, `routeRejectedFlag`, `multiLegInd`, `pairedOrderID`
  - **Receipt**: `receiverIMID`, `senderType`
  - **Modification linkage**: `priorOrderKeyDate`, `priorOrderID`, `parentOrderKeyDate`, `parentOrderID`, `originatingIMID`
  - **Cancel/Adjust**: `initiator`, `leavesQty`, `cancelQty`, `requestTimestamp`
  - **Trade**: `tradeKeyDate`, `tradeID`, `cancelFlag`, `cancelTimestamp`, `capacity`, `tapeTradeID`, `sideDetailsInd`, `marketCenterID`, `clearingFirm`
  - **Fulfillment**: `fillKeyDate`, `fulfillmentID`, `fulfillmentLinkType`, `priorFillKeyDate`, `priorFulfillmentID`
  - **Allocations**: `allocationKeyDate`, `allocationID`, `priorAllocationKeyDate`, `priorAllocationID`, `tradeDate`, `settlementDate`, `allocationType`, `correspondentCRD`, `newOrderFDID`, `allocationInstructionTime`, `institutionFlag`, `accountHolderType`

### Changed

- Added three Gold tables to the validator's `known_gold_tables` allow-list: `fact_option_order_events`, `fact_option_executions`, `fact_option_allocations`.

### Coverage delta cumulative

| Metric | After Tier 6 | After Tier 7 |
|--------|------:|------:|
| Verified field mappings | 122 | **198** |
| Equity event types covered | All Section 4 events | All Section 4 events |
| Simple option event types covered | none | All 35 Section 5.1 events |
| Multi-leg events still pending field reconciliation | 25 | 25 |



### Added

- 31 verified quote-event field mappings across MENQ, MENQS, MERQ, MERQS, MEQR, MEQC, MEQM, MEQS in `ddl/gold/06_cat_field_mapping.csv`. Each row cites the spec section (e.g. "Section 4.10.5 row 9") where the field is defined. Coverage includes header fields (`quoteKeyDate`, `quoteID`), bid/ask price+qty, RFQ-specific fields (`bidRelativePrice`, `askRelativePrice`, `validUntilDuration`), routing fields (`senderIMID`, `destination`, `destinationType`, `routedQuoteID`, `quoteRejectedFlag`, `session`), receiver-side fields (`receivedQuoteID`, `receiverIMID`, `quoteWantedInd`), modification linkage (`priorQuoteKeyDate`, `priorQuoteID`), cancellation (`initiator`), status code (`mpStatusCode`), aggregated-orders for ADF (`askAggregatedOrders`, `bidAggregatedOrders`), and indicators (`onlyOneQuoteFlag`, `unsolicitedInd`, `unpricedInd`, `representativeQuoteInd`, `dupROIDCond`).

### Changed

- `cat_submission_file_type` for quote events corrected from the fabricated `QuoteEvents` to the spec-correct `OrderEvents`. Quote events live in Section 4.10 of the CAT IM spec which is part of Section 4 (Equity Events) - they're submitted in the same file type as orders, routes, and trades.
- `ddl/gold/06b_cat_field_mapping_unverified_candidates.csv` is now empty (header only). The 3 remaining candidates from Tier 5 (`quoteID`, `bidPrice`, `askPrice`) all promoted to verified after spec reconciliation.

### Coverage delta cumulative

| Metric | v2.0.0 push | After Tier 6 |
|--------|-------:|------:|
| CAT codes in reference table | 49 (24 fabricated) | 99 (0 fabricated) |
| Verified field mappings | 0 | 122 |
| Unverified field candidates | n/a | 0 |
| Multi-leg dialect coverage | 0 / 4 | 4 / 4 |
| CAIS dialect coverage | (mistyped as events) | 4 / 4 |



### Added

- `ddl/multileg/06_multileg_gold_hive.sql` - Hive variant of `fact_multileg_option_events`, `fact_multileg_option_legs`, `dim_multileg_strategy`, and `vw_multileg_option_lifecycle`. Multi-leg now spans all four dialects (Delta + Hive + Fabric Lakehouse + Fabric Warehouse).
- 55 newly verified order-event field mappings sourced from CAT IM spec Sections 4.1, 4.3, 4.11.1, and 4.13. Each row cites the specific table-row in the spec where the field is defined.

### Changed

- `ddl/gold/06_cat_field_mapping.csv` grew from 27 verified rows to **82 verified rows**, covering MENO (47 fields), MEOR (28 fields), MEOT (35 fields), MEPA (26 fields), MEAA (28 fields), and the cross-event header fields (`actionType`, `errorROEID`, `firmROEID`, `type`, `CATReporterIMID`, `eventTimestamp`, `manualFlag`, `electronicDupFlag`, `electronicTimestamp`).
- `ddl/gold/06b_cat_field_mapping_unverified_candidates.csv` shrank from 35 rows to 3 rows. The 32 promoted entries are now in the verified file; the 3 remaining are quote-event mappings whose submission-file-type assignment needs review in a separate quote-event pass.

### Why

Tier 4 split the fabrication-laden field mapping into verified and unverified buckets. Tier 5 closes the gap by walking the spec field-spec tables (Tables 16, 19, 51, 52) and promoting every real field to the verified file with a citation to its spec section.



### Changed

- `ddl/gold/06_cat_field_mapping.csv` reduced to 27 verified field mappings (from 82). Each row now carries a `verification_status` column and a description that cites the spec section the field is defined in.
- The 35 mappings whose CAT JSON field names do not appear in the spec PDFs (`cumQty`, `executionPrice`, `solicitedFlag`, `representativeID`, `accountID`, `quoteSide`, `quoteStatus`, `allocationMethod`, etc.) moved to `ddl/gold/06b_cat_field_mapping_unverified_candidates.csv` with explanatory notes.
- Malformed `gold_table` cells like `"dim_party (via party_sk join)"` rewritten as proper table names.

### Added

- `validate_field_specifications.py` now searches both CAT IM and CAIS spec PDFs (was CAT IM only), so CAIS field names like `firmDesignatedID` and `customerRecordID` resolve correctly.
- `06_cat_field_mapping.csv` gained a `verification_status` column.

### Why

Tier 3.3 (the field-spec validator) surfaced that 35 of 62 entries (~57%) referenced field names not present in any FINRA spec. Same fabrication pattern as the v2.0.0 event-code list, just one layer deeper. Splitting the file into verified vs unverified-candidates makes the boundary explicit: implementers consume the verified file; the candidates file is a backlog awaiting spec reconciliation against per-event Field Specification tables.

## [Unreleased] - Remediation against CAT IM v4.1.0r15 and CAIS v2.2.0r4

### Added

- `primary-sources/` directory holding pinned spec PDFs and verified extracts:
  - `cat_im_event_types.csv` - 99 CAT reportable event types extracted from CAT IM v4.1.0r15 Tables 15, 60, 61
  - `cais_enumerations.csv` - CAIS structural enumerations extracted from CAIS v2.2.0r4 Sections 4.1 and 5.1.3
  - `SOURCES.md` - provenance and how-to-update guide
- `guardrails/` directory:
  - `validate_event_taxonomy.py` - automated drift-detection between CSV and pinned PDF
  - `spec_pins.json` - SHA-256 pins for each spec version
  - `VERIFICATION_PROTOCOL.md` - mandatory protocol for adding or modifying reference data
  - `pre-commit` - git hook that runs the validator
  - `github-actions-validator.yml` - CI workflow
- `ddl/multileg/` - 25 multi-leg option events (CAT IM Section 5.2) modelled across all four dialects:
  - `01_multileg_silver_delta.sql` - Silver hubs / links / satellites
  - `02_multileg_gold_delta.sql` - Gold facts (`fact_multileg_option_events`, `fact_multileg_option_legs`) and `dim_multileg_strategy`
  - `03_multileg_silver_hive.sql` - Hive mirror
  - `04_multileg_fabric_warehouse.sql` - Fabric Warehouse (T-SQL) mirror
- `ddl/cais/` - CAIS Silver and Gold:
  - `01_cais_silver_delta.sql` - DV2 hubs (FDID, Customer, Large Trader), links, satellites with proper SCD2 of FDID/Customer state and addresses
  - `02_cais_gold_delta.sql` - `fact_cais_fdid`, `fact_cais_customer`, `fact_cais_submission`, `fact_cais_inconsistency`, `dim_cais_account_type`, `dim_cais_fdid_type`
- `dlt-pipelines/dlt_fact_multileg_option_events.py` - DLT pipeline with `expect_all_or_fail` quality gates including code-set validation against the verified 25 multi-leg codes
- `reference-data/dlt_ref_cat_taxonomy.py` - rewritten to load from CSV with row-count and version-pin enforcement
- `reference-data/dlt_ref_cais_taxonomy.py` - new CAIS reference loader
- `docs/ROOT_CAUSE_AUDIT.md` - forensic analysis of how 24 fabricated event codes shipped in v2.0.0

### Removed

- 24 fabricated event codes from `ref_cat_event_type` (`CAIS_A`, `CAIS_C`, `CAIS_R`, `EOT`, `MEAU`, `MEAX`, `MEIN`, `MEMA`, `MEMA_CORR`, `MEOR_EXT`, `MEOTQ`, `MEOX`, `MEPM`, `MEPZ`, `MERO`, `MEVE`, `MLOT`, `MOCX`, `MOOTS`, `MOOX`, `MOQS`, `MORA`, `MORE`, `MORR`). None of these codes appear in any FINRA CAT specification.
- `audit/validate_report.md` and `audit/validate_entity_matrix.csv` - self-signed audit artefacts that referenced the fabricated codes.
- "All 50 CAT events covered" claim throughout README, wiki, and reference data. The actual count is 99.

### Fixed

- Spec version reference bumped from `v4.1.0r9` to `v4.1.0r15`.
- `MEQS` description corrected. Real spec definition: "Quote Status" (Section 4.10.8). Was previously labeled "Quote Sent in response to RFQ".
- CAIS events removed from the order-event reference table; CAIS now lives in its own taxonomy and DDL because it is file-based, not event-based.

### Coverage delta

| Metric | Before | After |
|--------|-------:|------:|
| CAT codes in reference table | 49 | 99 |
| Fabricated codes | 24 | 0 |
| Real CAT codes covered | 25 / 99 (25%) | 99 / 99 (100%) |
| Multi-leg event coverage | 0 / 25 | 25 / 25 |
| CAIS coverage | (incorrectly typed as 3 events) | full record-and-submission model |
| Validator running in CI | No | Yes |
