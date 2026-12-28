# Repository file manifest

File inventory for the expanded CAT data model. Organized by directory.

## Root

- `README.md` - overview
- `LICENSE` - Apache License, Version 2.0 (full text)
- `NOTICE` - third-party attribution notices
- `THIRD_PARTY_LICENSES.md` - external-source attribution
- `MANIFEST.md` - this file
- `CLAUDE.md` - guidance for Claude Code sessions working in this repo
- `README_SETUP.md` - setup notes for the ontology tooling (push gate, validator, vendored imports, reasoners)
- `requirements-ontology.txt` - pinned Python dependencies for the ontology scripts
- `.gitignore`

## ddl/

Physical DDL, one file per dialect:

- `CAT_PreTrade_DDL_DeltaLake.sql` - Databricks / Delta Lake
- `CAT_PreTrade_DDL_Hive.sql` - Apache Hive
- `CAT_PreTrade_DDL_Fabric_Lakehouse.sql` - Microsoft Fabric Lakehouse
- `CAT_PreTrade_DDL_Fabric_Warehouse.sql` - Microsoft Fabric Warehouse (T-SQL)
- `fabric-migration-notes.md` - migration notes for Fabric
- `_delta_to_fabric.py` - Delta -> Fabric conversion helper

Split-by-subject-area DDL (easier to review) lives under:

- `ddl/expanded-model/` - Delta versions, one file per subject area
- `ddl/expanded-model-hive/` - Hive mirror

### ddl/dv2/ - Data Vault 2.0 Silver

- `dv2_hubs.sql` - 22 hubs
- `dv2_links.sql` - 34 links
- `dv2_satellites.sql` - 59 satellites
- `dv2_reference.sql` - 19 reference tables
- `dv2_pit_tables.sql` - 19 point-in-time tables
- `dv2_bridge_tables.sql` - 8 bridge tables
- `dv2_business_vault.sql` - 11 business-vault views
- `dv2_mapping.md` - transactional -> DV2 mapping
- `dv2_ddl_fabric_lakehouse.sql` - Fabric Lakehouse variant
- `dv2_ddl_fabric_warehouse.sql` - Fabric Warehouse (T-SQL) variant

### ddl/gold/ - star schema

- `01_dim_tables.sql` - 8 SCD2 dimensions
- `02_fact_tables.sql` - the CAIS customer records fact (the three generic event facts were retired on 2026-12-24; the equity facts are in `ddl/equity`)
- `03_operational_tables.sql` - submission tracking + feedback
- `04_consumption_views.sql` - BI and regulator views
- `05_etl_silver_to_gold.md` - DV2 -> Gold transformation logic
- `06_cat_field_mapping.csv` - Gold column to CAT JSON field mapping
- `07_submission_generator.py` - writes the CAT submission files (JSON, BZip2): Industry Member events (equity, multi-leg and simple option) as one file per CAT Reporter IMID, and CAIS. It does not send them
- `08_fabric_warehouse_variant.sql` - T-SQL Fabric Warehouse variant

## dlt-pipelines/ - Delta Live Tables

- `README.md`
- `config/pipeline_config.json`
- `dim_pipelines/` - 8 dimension pipelines
- `fact_pipelines/` - 6 fact pipelines (CAT equity, option, multi-leg, three CAIS) plus one deprecated marker file
- `tests/` - SCD2 invariants, fact quality gates, referential-integrity checks, surrogate-key checks, repair-matching checks

## ref-data-pipelines/ - reference-data ingestion

- `README.md`
- `configs/pipeline_config.json`
- `configs/source_registry.json`
- `configs/validation_rules.json`
- `ingestion/dlt_ref_cat_taxonomy.py` - FINRA CAT IM event taxonomy, loaded from `primary-sources/cat_im_event_types.csv`
- `ingestion/dlt_ref_cais_taxonomy.py` - FINRA CAIS enumerations, loaded from `primary-sources/cais_enumerations.csv`
- `ingestion/dlt_ref_iso_codes.py` - ISO 3166-1 / 4217 / 10383
- `ingestion/dlt_ref_isda_conventions.py` - ISDA day-count conventions
- `ingestion/dlt_ref_fix_enums.py` - FIX tag 40/59/21 enums
- `ingestion/dlt_ref_firm_taxonomy.py` - firm desk and risk-framework taxonomies
- `ingestion/dlt_ref_industry.py` - industry/tax/credit reference data
- `manual-procedures/01_monthly_iso_mic_refresh.md`
- `manual-procedures/02_cat_taxonomy_version_upgrade.md`
- `manual-procedures/03_credit_rating_quarterly_refresh.md`
- `manual-procedures/04_tax_treaty_annual_refresh.md`

## diagrams/

- `README.md`
- `mermaid/` - ER, sequence, state, class, and flowchart diagrams
- `drawio/` - subject-area ER diagrams plus a generator script

## docs/

- `CAT_PreTrade_Canonical_Model.pptx`
- `CAT_PreTrade_Conceptual_Model.pptx`
- `CAT_PreTrade_Logical_Model.pptx`
- `CAT_PreTrade_Data_Model.docx`
- `entity_catalog_expanded.md` - full entity catalog
- `relationship_matrix.csv` - entity-to-entity relationship matrix
- `state_machines.md` - lifecycle state machines
- `source_inventory.md` - source-file inventory
- `fix_tag_mappings.csv` - FIX tag -> column mapping
- `OMS_FIT_GAP.md` - generated: whether the transactional model can supply each field of each active CAT event
- `oms_fit_gap/fit_gap_fields.csv` - generated: the field-by-field list behind it

## reference/

- `CAT_PreTrade_Business_Dictionary.xlsx`
- `CAT_PreTrade_Schema_Summary.txt`

## audit/

- `entity_reconciliation.csv` - per-entity reconciliation between docs and DDL
- `attribute_reconciliation.csv` - per-attribute reconciliation
- `naming_violations.csv` - naming-convention check output

## ontology/ - CAT ontology (OWL 2 DL, SHACL)

- `ontology/cat-core.ttl` - generated core module of the CAT Trade Lifecycle Ontology (base IRI `https://w3id.org/cat-tlc/`): 103 classes (92 concepts and 11 Data Vault links) and their properties
- `core/` - P3: the generated class list, property list, code-column list and report, the two hand-written tables (`code_column_links.csv`, `name_overrides.csv`), and the P3 gate
- `ontology/cat-taxonomy.ttl` - generated SKOS module: the code lists as concept schemes, concepts and collections
- `taxonomy/` - P2: the hand-written table saying where each reference entity's values come from, the hand-written table of DDL comments that name a list's codes (`comment_values.csv`), the generated scheme list and the report
- `shapes/cat-core-shapes.ttl` - generated SHACL shapes: one node shape per class, one property shape per property, key shapes and lists of allowed values
- `validation/sample_data/` - 11 generated SHACL fixtures: two valid data sets with a record of every class, seven invalid and two warning fixtures
- `mapping/` - P5: the generated R2RML mapping (`cat-core-r2rml.ttl`), `physical_map.csv`, `identifiers.csv`, the three crosswalks (`order_type_translation.csv`, `class_cat_events.csv`, `fix_tags.csv`), the report, and the two hand-written evidence tables (`cat_spec_quotes.csv`, `order_type_to_cat.csv`)
- `constraints/` - P4 reports (`property_shapes.csv`, `keys.csv`, `value_lists.csv`, `fixtures.csv`, `P4_CONSTRAINTS_REPORT.md`) and the two hand-written evidence tables (`format_constraints.csv`, `hub_keys.csv`)
- `alignment/` - P1 alignment of the 92 concepts to FIBO and OMG Commons classes: the hand-written table, the resolved table and the report
- `extract/` - P0 inventory generated from the DDL and docs: the 92 concepts in scope, entities, attributes, relationships, enumerations, hub-concept attributes, references and links, the core hubs, all tables, summary and report
- `imports/fibo/2026Q3/` - FIBO 2026Q3 production release, vendored unmodified (156 ontologies)
- `imports/external/www.omg.org/spec/` - the OMG Commons, LCC and MVF ontologies FIBO imports (30 ontologies)
- `imports/external/www.w3.org/` - W3C SKOS, OWL 1 DL sub-set, imported by the taxonomy module
- `imports/manifest.json` - IRI, version IRI and SHA-256 of every vendored ontology
- `imports/known_issues.json` - defects of the vendored files that the validator reports but does not fail on
- `imports/README.md` - provenance, known issues and how to refresh
- `w3id/` - draft registration of the base IRI at w3id.org

## scripts/ - ontology tooling

- `build_oms_fit_gap.py` - order-system fit-gap: holds the source of each CAT field in the transactional model and writes `docs/OMS_FIT_GAP.md` and its CSV; not ontology tooling
- `validate_ontology.py` - validator run by the push gate and CI: syntax, imports, OWL 2 DL profile, reasoners, SHACL
- `align_concepts.py` - P1 checker: verifies every alignment target against the vendored files and probes the subclass matches with the reasoner
- `extract_code_lists.py` - extracts the pinned published code lists (ISO 20275, FpML day count, FIX 4.2, 4.4 and Latest code sets and field names) into CSVs under `primary-sources/`, and checks them
- `align_standards.py` - second alignment pass: checks the hand-written crosswalk to FINOS CDM and ISO 20022 against indexes of the pinned releases, and rebuilds those indexes
- `build_mappings.py` - P5 generator: writes the R2RML physical mapping and the three crosswalks under `ontology/mapping/`
- `r2rml_lite.py` - evaluator for the subset of R2RML the mapping uses; a test tool, not a processor
- `build_shapes.py` - P4 generator: writes the SHACL shapes, `ontology/constraints/` and the fixtures from the core module's property list, the extract and the code lists
- `build_ontology.py` - P3 generator: writes the core module and `ontology/core/` from the extract, the alignment and the schemes; `--probe` validates it with the full FIBO imports
- `build_taxonomy.py` - P2 generator: writes the SKOS module and `ontology/taxonomy/` from the primary-source code lists, the CHECK constraints and the reference-scheme table
- `extract_model.py` - P0 extractor: writes `ontology/extract/` from the DDL, docs and primary sources
- `vendor_imports.py` - index, check and fetch the vendored ontologies
- `fetch_tools.py` - download the checksum-pinned ROBOT jar and, on request, Konclude into `.tools/`
- `benchmark_reasoners.py` - time ELK, HermiT and Konclude on the whole vendored set
- `test_validate_ontology.py`, `test_vendor_imports.py`, `test_extract_model.py`, `test_align_concepts.py`, `test_build_taxonomy.py`, `test_build_ontology.py`, `test_align_standards.py`, `test_build_shapes.py`, `test_build_mappings.py` - self-tests for the validator, the vendoring tool, the extractor, the two alignment checkers and the four generators

## .claude/ and .github/workflows/

- `.claude/settings.json`, `.claude/hooks/gate_push.py` - Claude Code hook that blocks `git push` when ontology validation fails
- `.github/workflows/validate-taxonomy.yml` - the eight guardrail validators
- `.github/workflows/ontology-ci.yml` - ontology validation in strict mode, with the tool self-tests
- `.github/workflows/reasoner-benchmark.yml` - reasoner timing run (not a gate)
