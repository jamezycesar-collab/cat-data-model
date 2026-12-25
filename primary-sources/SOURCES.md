# Primary Sources

This directory holds extracts from the authoritative FINRA CAT specifications. Every value in `cat_im_event_types.csv`, `cat_im_action_types.csv` and `cais_enumerations.csv` is sourced from these PDFs and pinned by SHA-256 hash.

## Spec PDFs

| Spec | Version | Effective Date | SHA-256 |
|------|---------|----------------|---------|
| CAT Reporting Technical Specifications for Industry Members | 4.1.0r15 | March 6, 2026 | `f2147aea55f048aa9c85b3d53633eaa573d9889b50e7f08decb2d242b035a625` |
| Full CAIS Technical Specifications | 2.2.0r4 | August 14, 2025 | `42e3e007d369960e1bbadaf62e1bdb56ec2bda17994f9bf271696824a880c17b` |

The PDFs themselves are intentionally NOT committed to git (they are FINRA-distributed copyrighted material). Implementers must obtain them from https://www.catnmsplan.com/specifications/im, place them in this directory, and verify the SHA-256 matches before running `guardrails/validate_event_taxonomy.py`.

## Files

| File | Source | Contents |
|------|--------|----------|
| `cat_im_event_types.csv` | CAT spec Tables 15, 60, 61 | 99 reportable event types with section, name, message-type code, category, phase, description |
| `cat_im_action_types.csv` | CAT spec Section 7.6 and the `actionType` row of the event field tables | 4 `actionType` values (NEW, RPR, COR, DEL) with section and description |
| `cat_im_multileg_field_requirements.csv` | CAT spec Section 5.2, the field table of each of the 25 multi-leg events (Tables 100 to 141) and their Leg Details and Aggregated Orders sub-tables | One row per table row: event code, section, table number, sequence number, field name, Include Key (R required, C conditional, O optional, as Table 4 of the spec defines them; blank for retired and reserved positions) and PDF page. Written by `guardrails/validate_field_requirements.py --write`; never edited by hand |
| `cat_im_equity_field_requirements.csv` | CAT spec Section 4, the field table of each of the 39 equity events (Tables 16 to 59) and the sub-tables that follow them (Aggregated Orders, Trade Side Details, Fulfillment Side Details) | 1,041 rows: event code, section, table, sequence number, field name, Include Key, PDF page (88 to 197). Include Keys: R 512, C 346, A 99, O 51, none 33 (retired and reserved positions). Until 2026-12-25 it had 1,021 rows: the reader stopped four rows early in the Order Modified table (MEOM) and sixteen early in the Order Effective table (MEOE). Extracted by `guardrails/validate_field_requirements.py --write`, never typed |
| `cais_enumerations.csv` | CAIS spec Sections 4.1, 5.1.3 | Reference enumerations for fdidType, accountType, fdidEndReason, addrType, customerType, customerRole, fileType, submissionAction |

## Provenance

Each row in `cat_im_event_types.csv` corresponds to a section number from the CAT spec TOC. The 99 rows break down as:

- 39 equity events (Section 4)
- 35 simple option events (Section 5.1)
- 25 multi-leg option events (Section 5.2)

`cais_enumerations.csv` covers the structural enumerations that drive the CAIS Data File payload. CAIS does not have "events" in the CAT-event-taxonomy sense; the equivalent operational dimensions are file submissions and record-state transitions, captured here via the `fileType` and `submissionAction` columns. The `submissionAction` values are derived from the operational sections of the spec (3.1 FDID replacement, 3.2 TID replacement, 3.3 Mass Transfer, 3.7 Full Data Replacement, 3.8 Periodic Refresh, 6.6.2 Repair, 6.6.4 Proactive Updates).

## How to update

When FINRA publishes a new spec version:

1. Download the new CLEAN PDF.
2. Replace the old PDF in this directory.
3. Update the SHA-256 in this README and in `guardrails/spec_pins.json`.
4. Walk every section that lists event types or enumerations; update the CSVs to match.
5. Run `guardrails/validate_event_taxonomy.py` and resolve any drift.
6. Update the version reference in `README.md`, the wiki, and `dlt_ref_cat_taxonomy.py`.
7. Record the change in `CHANGELOG.md` with the spec version, date, and a summary of added/removed/renamed codes.

## Published code lists

Five published files are extracted into seven CSVs here by `scripts/extract_code_lists.py`. The
published files are not kept in the repository. `code_list_pins.json` pins each by URL and SHA-256,
and records the row count and checksum of the CSV extracted from it.

| File | Extracted from | Version | Contents |
|------|----------------|---------|----------|
| `iso20275_elf_codes.csv` | GLEIF, ISO 20275 Entity Legal Forms Code List | 1.6, published 2026-02-19 | 3,599 ELF codes with country code, subdivision code and status. Names are not extracted. |
| `fpml_day_count_fraction.csv` | FpML coding scheme `day-count-fraction` | 2-3 | 13 codes. Descriptions are not extracted. |
| `fix44_code_sets.csv` | FIX Trading Community, Orchestra file for FIX 4.4 (EP311), Apache-2.0 | FIX.4.4_EP311 | 28 codes of tags 21, 40 and 59 with their symbolic names |
| `fix42_code_sets.csv` | FIX Trading Community, Orchestra file for FIX 4.2 (EP310), Apache-2.0 | FIX.4.2_EP310 | 29 codes of the same tags, with the version each was added in |
| `fix_field_names.csv` | the same FIX Latest file | FIX.Latest_EP313 | tag number and name of all 6,205 fields, with the version each was added in. Descriptions are not extracted. |
| `fix42_field_names.csv` | the same FIX 4.2 file | FIX.4.2_EP310 | tag number and name of all 405 fields |
| `fixlatest_code_sets.csv` | FIX Trading Community, Orchestra file for FIX Latest (EP313), Apache-2.0 | FIX.Latest_EP313 | 43 codes of the same tags, with the version each was added in, the extension pack that added it, and the version it was deprecated in |

To repeat or check an extraction, download the file from the `source_url` in `code_list_pins.json`
into a folder and run:

```bash
python3 scripts/extract_code_lists.py --sources <folder>
```

The script refuses a file whose SHA-256 differs from its pin. `--check`, which CI runs, verifies the
committed CSVs against the checksums recorded at extraction and needs no download.

These lists are used to give the ISO 20275 code list its values and to check the FIX and FpML
values that the reference pipelines record; see `ontology/taxonomy/README.md`.
