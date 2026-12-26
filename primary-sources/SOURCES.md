# Primary Sources

This directory holds extracts from the authoritative FINRA CAT specifications. Every value in `cat_im_event_types.csv`, `cat_im_action_types.csv` and `cais_enumerations.csv` is sourced from these PDFs and pinned by SHA-256 hash.

## Spec PDFs

| Spec | Version | Effective Date | SHA-256 |
|------|---------|----------------|---------|
| CAT Reporting Technical Specifications for Industry Members | 4.2.0r4 | October 21, 2026 | `5ad6ab910713d8e9ace6a2edd11b4c4058bce3fa2382bcaff6a5287e06c36b9e` |
| CAT Reporting Technical Specifications for Industry Members, the version before (read for what 4.2.0 superseded) | 4.1.0r15 | March 6, 2026 | `f2147aea55f048aa9c85b3d53633eaa573d9889b50e7f08decb2d242b035a625` |
| Full CAIS Technical Specifications | 2.2.0r4 | August 14, 2025 | `42e3e007d369960e1bbadaf62e1bdb56ec2bda17994f9bf271696824a880c17b` |

The PDFs are FINRA-distributed copyrighted material. The CAT IM v4.2.0r4 PDF is not committed: `python3 guardrails/fetch_pinned_specs.py` downloads it from the address in `guardrails/spec_pins.json` (`download_url`, linked from https://www.catnmsplan.com/specifications/im) and refuses a file whose SHA-256 is not the pinned one. CI runs that script before the validators. The file name is in `.gitignore`.

Two PDFs were committed before this rule was applied and are still in the repository: CAT IM v4.1.0r15 and CAIS v2.2.0r4. Whether to remove them is the owner's decision; nothing here relies on their staying committed except that neither has a `download_url` yet.

### What v4.2.0 changed, and from when

v4.2.0 removed the "Not Immediately Actionable" electronic RFQ reporting requirements. The model applies the change from **2026-12-07**, compared with the CAT Event Date of a record.

- [VERIFIED] The specification's revision history (v4.2.0r4, PDF p.37) planned: "Industry Test – November 23, 2026, Production – December 14, 2026".
- [VERIFIED] The release was deployed a week earlier. Monthly CAT Update newsletter, December 17, 2026, p.4: "The release was deployed to the Production and Production Mirror environments on 12/7/2026." Address: https://www.catnmsplan.com/sites/default/files/2026-12/12.17.26-Monthly-CAT-Update-Newsletter-Final.pdf. SHA-256 `fe43bf6b79ec06563f627c553bdce088a1751cb12648822debd392bda583d8f0`, read 2026-12-25. The newsletter is not kept here and no validator reads it.
- The owner decided on 2026-12-25 to use the deployment date, the day from which CAT applies the change. `guardrails/spec_pins.json` holds both: `superseded_from` with `superseded_from_source` (the newsletter) and `specification_states` (the specification's date, page and words, which `validate_event_taxonomy.py` checks against the PDF).

What changed:

- [VERIFIED] 11 events have no field table in v4.2.0r4: MONQ, MORQ, MOQR, MOQC, MOQM (simple option) and MLNQ, MLRQ, MLQS, MLQR, MLQC, MLQM (multi-leg).
- [VERIFIED] 20 equity quote field positions became `retiredFieldPosition`, and "Retired Fields are grayed out and must remain blank" (PDF p.59): RFQID on MENQ, MERQ, MEQR, MEQC, MEQM; validUntilDuration, bidRelativePrice and askRelativePrice on MENQ, MERQ, MEQR, MEQM; RFQFlag on MENQ, MEQR; senderType on MEQR.
- [VERIFIED] Two Include Keys changed from C to R: destination on MERQ (PDF p.156) and senderIMID on MEQR (PDF p.160).
- [VERIFIED] No other row of an equity or multi-leg event table changed except in its section, table or page number, and three names in the Route Modified table (below). The 30 option events that remain were compared in the same way with an ad hoc read (the option tables have no committed extract) and show no field or Include Key change.
- [INFERRED] The Route Modified table (MEMR, PDF p.100) writes `AffiliateFlag`, `IsoInd` and `DupROIDCond` where v4.1.0r15 and every other table of v4.2.0r4 write `affiliateFlag`, `isoInd` and `dupROIDCond`, with the same descriptions and Include Keys. This is treated as a slip in the specification: the extract keeps the PDF's spelling, and `FIELD_NAME_ALIASES` in `guardrails/validate_field_requirements.py` maps the three to the field's name. Nothing in the model was renamed. Not confirmed with FINRA CAT.
- The newsletter lists the retired fields as "bidRelativePrice, askRelativePrice, RFQFlag and ValidUntilDuration". The specification's tables also retire RFQID and senderType; the model follows the tables.
- [INFERRED] That the date governs the Event Date of a record, and not the date a file is submitted, is this model's reading. The specification gives a production date and does not say which date of a record it is compared with.

## Files

| File | Source | Contents |
|------|--------|----------|
| `cat_im_event_types.csv` | CAT spec Tables 15, 60, 61 | 99 event types with section, name, message-type code, category, phase, description and `retired_from`: the 88 that v4.2.0r4 defines (blank `retired_from`) and the 11 it retired, kept for the records reported before `2026-12-07`. A retired event's section is that of v4.1.0r15, the last version it was in |
| `cat_im_field_requirements_superseded.csv` | The pinned CAT spec and the version before it (`cat_im_spec_previous` in `guardrails/spec_pins.json`) | 275 rows of v4.1.0r15 that v4.2.0 superseded, as v4.1.0r15 had them, with `spec_version`, `superseded_from` and `change`: 253 rows of retired events (`event_retired`: 152 of the six multi-leg quote events, 101 of the five simple option quote events), 20 retired equity quote fields (`field_retired`), 2 changed Include Keys (`include_key_changed`). Written by `guardrails/validate_field_requirements.py --write` by comparing the two PDFs; never edited by hand. The model's generators and checks read the pinned extract together with this file |
| `cat_im_option_field_requirements.csv` | CAT spec Section 5.1, the field table of each of the 30 simple option events (Tables 61 to 93, PDF pp.194 to 264) and the sub-tables that follow them (Aggregated Orders, Trade Side Details, Options Fulfillment Side Details) | 726 rows: event code, section, table, sequence number, field name, Include Key, PDF page. Added 2026-12-26. The option Silver event model (`ddl/option/07` to `10`) and the option Gold event facts are built from it, and the option rows of the field mapping are held to it (since 2026-12-26). Extracted by `guardrails/validate_field_requirements.py --write`, never typed |
| `cat_im_action_types.csv` | CAT spec Section 7.6 and the `actionType` row of the event field tables | 4 `actionType` values (NEW, RPR, COR, DEL) with section and description |
| `cat_im_multileg_field_requirements.csv` | CAT spec Section 5.2, the field table of each of the 19 multi-leg events (Tables 94 to 124) and their Leg Details and Aggregated Orders sub-tables | 553 rows (705 for 25 events under v4.1.0r15; the six quote events are in `cat_im_field_requirements_superseded.csv`). One row per table row: event code, section, table number, sequence number, field name, Include Key (R required, C conditional, O optional, as Table 4 of the spec defines them; blank for retired and reserved positions) and PDF page. Written by `guardrails/validate_field_requirements.py --write`; never edited by hand |
| `cat_im_equity_field_requirements.csv` | CAT spec Section 4, the field table of each of the 39 equity events (Tables 16 to 59) and the sub-tables that follow them (Aggregated Orders, Trade Side Details, Fulfillment Side Details) | 1,041 rows: event code, section, table, sequence number, field name, Include Key, PDF page (87 to 190). Include Keys: R 514, C 328, A 99, O 47, none 53 (retired and reserved positions; 20 more than under v4.1.0r15). Until 2026-12-25 it had 1,021 rows: the reader stopped four rows early in the Order Modified table (MEOM) and sixteen early in the Order Effective table (MEOE). Extracted by `guardrails/validate_field_requirements.py --write`, never typed |
| `cais_enumerations.csv` | CAIS spec Sections 4.1, 5.1.3 | Reference enumerations for fdidType, accountType, fdidEndReason, addrType, customerType, customerRole, fileType, submissionAction |

## Provenance

Each row in `cat_im_event_types.csv` corresponds to a section number from the CAT spec TOC. The 88 events of v4.2.0r4 break down as:

- 39 equity events (Section 4)
- 30 simple option events (Section 5.1)
- 19 multi-leg option events (Section 5.2)

The other 11 rows are the events v4.2.0 retired (5 simple option, 6 multi-leg), with `retired_from`.

`cais_enumerations.csv` covers the structural enumerations that drive the CAIS Data File payload. CAIS does not have "events" in the CAT-event-taxonomy sense; the equivalent operational dimensions are file submissions and record-state transitions, captured here via the `fileType` and `submissionAction` columns. The `submissionAction` values are derived from the operational sections of the spec (3.1 FDID replacement, 3.2 TID replacement, 3.3 Mass Transfer, 3.7 Full Data Replacement, 3.8 Periodic Refresh, 6.6.2 Repair, 6.6.4 Proactive Updates).

## How to update

When FINRA publishes a new spec version:

1. Download the new CLEAN PDF. Do not commit it.
2. In `guardrails/spec_pins.json`, move the current `cat_im_spec` entry to `cat_im_spec_previous` and pin the new PDF as `cat_im_spec` with its `download_url`. Add the new file name to `.gitignore`.
3. Update the SHA-256 in this README and in `guardrails/spec_pins.json`. If the new version retires or changes anything, give `superseded_from` the date it takes effect, and `specification_states` the date its revision history states, with the page and the words. If CAT deploys the release on another day, use that day and record where it is stated in `superseded_from_source`.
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
