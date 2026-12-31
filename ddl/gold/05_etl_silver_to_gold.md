<!--
SPDX-License-Identifier: Apache-2.0
Copyright 2026 cat-pretrade-data-model contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Silver (Data Vault 2.0) -> Gold (Star Schema) ETL Design

**Platform:** Azure Databricks (Delta Lake, Spark SQL)
**Source:** Silver - Data Vault 2.0 Raw/Business Vault, PIT/Bridge query helpers
**Target:** Gold - 8 conformed SCD2 dims, 4 event-grain facts, 2 ops tables (see `01_dim_tables.sql`, `02_fact_tables.sql`, `03_operational_tables.sql`)
**Cadence:** Intraday micro-batch (15 min) for facts; nightly for dims; daily for CAIS snapshot

---

## 1. Orchestration Overview

```
Silver hubs/links/sats ──► Silver PIT/Bridge ──► Gold Dim Loader ──► Gold Fact Loader ──► Submission Generator
 (streaming bronze feed) (snapshot views) (SCD2 merge) (current state) (07_*.py)
```

Load order (enforced in Databricks Workflow DAG):

1. `dim_date` - static seed (run once on setup; refresh annually for trading calendar)
2. `dim_event_type` - static seed (99 CAT events from `primary-sources/cat_im_event_types.csv`; refresh only on CAT tech spec upgrade)
3. `dim_party`, `dim_instrument`, `dim_venue`, `dim_account`, `dim_desk`, `dim_trader` - nightly SCD2 merge
4. The event facts: the equity facts (`fact_equity_*`, see section 3), the option facts and the multi-leg facts, each by its own notebook
5. `fact_cat_customer_records` - daily snapshot at 18:00 ET
6. `cat_submission_batch` - populated by `07_submission_generator.py`
7. `cat_feedback_error` - populated by CAT feedback ingestion job

---

## 2. Dimension Load Pattern (SCD Type 2)

Every SCD2 dim is loaded via the same pattern:

### 2.1 Source - the daily Silver snapshot

Each dimension is built from its hub's point-in-time table (`pit_<hub>`), which holds one snapshot a day: for every key, the load date of the row of each satellite in force that day. For one snapshot day the notebook joins the hub and each satellite on the hub key and that load date:

```sql
-- dim_party, one snapshot day
SELECT h.party_bk                AS party_id_bk,
       sd.lei, si.crd, si.fdid,
       sd.party_type, sd.party_status, sd.legal_form,
       sd.jurisdiction_country   AS incorporation_country,
       sd.domicile_country,
       sc.tax_jurisdiction       AS tax_residency,
       sr.g_sib_flag, sc.pep_flag, sd.mifid_ii_category,
       h.party_hk                AS dv2_source_hk
FROM silver.pit_party pit
JOIN silver.hub_party h                      ON h.party_hk = pit.party_hk
LEFT JOIN silver.sat_party_details sd        ON sd.party_hk = pit.party_hk AND sd.load_date = pit.sat_party_details_load_date
LEFT JOIN silver.sat_party_classification sc ON sc.party_hk = pit.party_hk AND sc.load_date = pit.sat_party_classification_load_date
LEFT JOIN silver.sat_party_cat_ids si        ON si.party_hk = pit.party_hk AND si.load_date = pit.sat_party_cat_ids_load_date
LEFT JOIN silver.sat_party_regulatory sr     ON sr.party_hk = pit.party_hk AND sr.load_date = pit.sat_party_regulatory_load_date
WHERE pit.snapshot_date = :snapshot_day
```

The snapshots are given to `dlt.apply_changes_from_snapshot` one day at a time, oldest first, with the day as the version (decided 2026-12-22). It compares each snapshot with the one before: a new key opens a version, a changed attribute closes one and opens the next, and a key missing from a later snapshot is closed. `__START_AT` and `__END_AT` hold those days. Silver has no change stream and no delete marker, so there is nothing else to read.

What follows from reading snapshots:

- Two changes to one key within a day are seen as one.
- Silver keeps its snapshots for `pit_retention_days` (7). A day that aged out before the pipeline ran cannot be replayed: its changes are dated to the next snapshot still there.
- The party's ultimate parent is not in a satellite. It is read from `link_party_hierarchy`, through the row of `sat_link_party_hierarchy_control` in force on the snapshot day that carries `ultimate_parent_flag`.
- `dim_party` has no IMID column. A firm can report under several CAT IMIDs, so the IMID is not an attribute of the party (decided 2026-12-22; the column, empty since then, was removed on 2026-12-31). `dim_cat_reporter` holds one row per IMID and version and names the party the IMID belongs to. It is built the same way, from `pit_cat_reporter`, which names the `link_party_cat_reporter` row in force each day. A fact finds its reporter by the IMID it was reported under and the event date, and its firm through the reporter.

Which Silver column feeds each Gold column is listed in `dlt-pipelines/tests/test_dim_columns.py`, which fails if a notebook reads anything else.

### 2.2 SCD2 MERGE (atomic close-and-insert)

**The surrogate key** (decided 2026-12-18). `dim_*_sk` on the six SCD2 dimensions is deterministic: the 64-bit xxHash of the business key and the start of the version, joined by the unit separator (character 31). The same version gets the same key on every run and after a full rebuild, so fact rows keep pointing at the version they were loaded against. It is not an identity or a sequence. The DLT notebooks set it after `apply_changes`, from the business key and `__START_AT` (a timestamp start is taken as microseconds since the epoch, so the session time zone does not change the key). The SQL below shows the same rule on `effective_start_date`. `dim_date.date_sk` (YYYYMMDD) and `dim_event_type.dim_event_type_sk` (1 to 99) are unchanged.

**The effective dates** (decided 2026-12-21). The dimension is kept at the grain of a day. The history keeps a version from `__START_AT` up to, but not including, `__END_AT`; the published dimension turns that into dates a fact can use with `BETWEEN`:

- `effective_start_date` is the day of `__START_AT`.
- `effective_end_date` is the day before `__END_AT`, or 9999-12-31 for a current version. Two versions of one business key therefore never share a day.
- `is_current` is true where `__END_AT` is empty.
- The version in force on a day is the one in force at the end of that day. Where several versions start on one day, only the last is published, and it keeps its own `__START_AT` for the surrogate key. The others stay in the `dim_*_scd2` history table.
- A version closed on the day it started covers no day and is not published.

The day is taken in the session time zone. The Event Date of a fact is not: it is the Eastern date of the event (section 3.1). The version the history is built on must be a date, a timestamp or an ISO date string; the notebooks refuse anything else.

```sql
MERGE INTO gold.dim_party AS tgt
USING (SELECT *, CURRENT_TIMESTAMP AS load_date FROM current_party) AS src
ON tgt.party_id_bk = src.party_id_bk
AND tgt.is_current = TRUE
WHEN MATCHED AND tgt.row_hash <> src.row_hash THEN
 UPDATE SET
 tgt.is_current = FALSE,
 tgt.effective_end_date = src.effective_start_date - INTERVAL 1 DAY
WHEN NOT MATCHED THEN
 INSERT (dim_party_sk, party_id_bk, lei, crd, fdid, party_type, party_status,
 legal_form, incorporation_country, domicile_country, tax_residency,
 ultimate_parent_party_id, g_sib_flag, pep_flag, mifid_ii_category,
 effective_start_date, effective_end_date, is_current, row_hash,
 dv2_source_hk, load_date, record_source) VALUES (xxhash64(concat_ws(chr(31), src.party_id_bk, cast(src.effective_start_date AS STRING))), src.party_id_bk, src.lei,
 src.crd, src.fdid, src.party_type, src.party_status, src.legal_form,
 src.incorporation_country, src.domicile_country, src.tax_residency,
 src.ultimate_parent_party_id, src.g_sib_flag, src.pep_flag,
 src.mifid_ii_category, src.effective_start_date, DATE '9999-12-31',
 TRUE, src.row_hash, src.dv2_source_hk, src.load_date, 'silver.hub_party');
```

After the UPDATE closes the prior version, a follow-on INSERT opens the new version (two-step). Production implementation uses `MERGE... WHEN NOT MATCHED BY SOURCE` + `WHEN MATCHED AND changed` with a generated view; see `senior-data-engineer` skill notes on two-step SCD2.

### 2.3 Change detection via `row_hash`

`row_hash = SHA-256(non-key business attributes)`. On mismatch -> new SCD2 row.

---

## 3. Fact Load Pattern (equity event facts, current state)

The equity event facts (`ddl/equity/02_equity_gold_delta.sql`) are loaded by one notebook, `dlt-pipelines/fact_pipelines/dlt_fact_equity_events.py`, from the equity Silver tables (`ddl/equity/01_equity_silver_delta.sql`). Until 2026-12-24 this section described three generic facts (`fact_cat_order_events`, `fact_cat_allocations`, `fact_cat_quotes`); they were retired, and the equity facts replaced them. The option and multi-leg facts have their own notebooks.

There are five event families (order, quote, trade, fulfillment, allocation). For each, the notebook joins the family's event link to its hub and to the current row of its event-state satellite, and writes `fact_equity_<family>_events`. The trade and fulfillment side details go to `fact_equity_trade_sides` and `fact_equity_fulfillment_sides`. Example: `fact_equity_order_events`:

| Gold column | Source | Notes |
|-------------|--------|-------|
| `equity_order_event_sk` | `xxhash64` of `event_date`, `cat_reporter_imid` and `firm_roe_id` | deterministic row key; see 3.1 |
| `event_date`, `event_timestamp` | `link_equity_order_event` | `event_date` is the partition key |
| `firm_roe_id` | `link_equity_order_event.firm_roe_id` | CAT firmROEID: unique for the Event Date and CAT Reporter IMID |
| `cat_reporter_imid` | `link_equity_order_event.cat_reporter_imid` | CAT Reporter IMID the record was reported under: from the record, else from the file; see 3.1 |
| `cat_event_code` | `link_equity_order_event.event_code` | FK to `dim_event_type` |
| `order_key_date`, `cat_order_id`, `symbol` | `hub_equity_order` | with `cat_reporter_imid`, the Order Key |
| `action_type`, `error_roe_id` | `sat_equity_order_event_state` | CAT actionType of the version held, and the errorROEID a repair quoted |
| the CAT fields of the event | `sat_equity_order_event_state` | one column per field, under the same name |
| `cat_reporter_sk` | `dim_cat_reporter` lookup on `cat_reporter_imid` | the version in force on `event_date` |
| `party_sk` | `dim_party` lookup on the reporter's `party_id_bk` | the firm is found through the IMID, never the other way round |
| `instrument_sk`, `venue_sk`, `account_sk`, `desk_sk`, `trader_sk` | the satellite's `instrument_hk`, `venue_hk`, `account_hk`, `desk_hk`, `trader_hk`, matched to the dimension's `dv2_source_hk` | nullable; the version in force on `event_date` |
| `dv2_source_hk` | `link_equity_order_event.equity_order_event_hk` | BCBS 239 lineage |

### 3.1 Keys, corrections and deletes

**The key.** CAT IM Technical Specifications v4.1.0r15, Section 2.3.3: "The firmROEID must be unique for the Event Date and CAT Reporter IMID". An event is therefore identified by `(event_date, cat_reporter_imid, firm_roe_id)`. The event code is not part of it.

**The reporter.** Section 2.4.1.1 has `CATReporterIMID` "populated in file names and optionally on CAT Events", so the IMID of a record is the one on the record where it is populated and the one in the name of the file it arrived in otherwise. Silver resolves that and puts it on the event link. A firm reports under several IMIDs (Section 2.4.1), so the IMID is not read from the party.

**Corrections.** MEOJ is not a correction. It is the Order Adjusted event (Section 4.8), a new record with its own firmROEID. Corrections are reported with the `actionType` of the record (Section 7.6):

| actionType | Meaning | firmROEID |
|---|---|---|
| `NEW` | a new record | new |
| `RPR` | repair of a record for which CAT returned an error (7.6.1) | identified by the `errorROEID` from the feedback |
| `COR` | firm initiated correction (7.6.2) | "equal to the firmROEID of the original submission" |
| `DEL` | delete instruction (7.6.3) | that of the original submission, or the `errorROEID` |

**How Gold holds corrections (decided 2026-12-17).** Gold holds the current state: one row per record.

- Every version of a record is a row of the event-state satellite. The notebook reads the current one (`load_end_dts IS NULL`), so a `COR` or a same-key `RPR` replaces what Gold shows. The fact's `action_type` says how the version held arrived.
- `DEL` is never stored in Gold: the facts' `CHECK` allows `NEW`, `COR` and `RPR`.
- Earlier versions and deleted records are not lost: they stay in Silver.
- The notebook rebuilds its tables on each run. It is not incremental.

The allowed values are in `primary-sources/cat_im_action_types.csv`, and `guardrails/validate_check_constraints.py` checks every `CHECK` on an `action_type` column against it.

**The row key** (`equity_<family>_event_sk`). It is deterministic: the 64-bit xxHash of `event_date`, `cat_reporter_imid` and `firm_roe_id`, joined by the unit separator (character 31), and NULL if any part is missing. The same record gets the same key on every run, and a correction or repair keeps it. It is not an identity or a sequence. The IMID as reported is used, not `cat_reporter_sk`, so the key does not change when the reporter's dimension history is restated. Two things follow:

- A firmROEID reused after a delete (Section 7.6.3 allows it) gets the same key as the record that was deleted. The key identifies the business key, not one submission.
- A 64-bit hash can collide. The chance that any two of *n* records in a fact share a key is about *n*² / 2⁶⁵: 0.03% at 100 million rows, 2.7% at one billion, and 50% at about five billion. `test_gold_fact_key_is_populated_and_unique` reports a shared key. A fact expected to pass a billion rows should not treat this column alone as unique.

**Repairs that change the key** (`errorROEID` matching). Section 7.6.1 requires a repair for an error "associated with the eventTimestamp, or firmROEID". Such a repair has a different key from the record it repairs, so the two are different rows in Silver. CAT's ingestion error feedback pairs them: each feedback record carries the `errorROEID` and the original record (Table 156), and `cat_feedback_error` holds that pairing in `error_roe_id`, `event_date` and `firm_roe_id`.

The notebook takes from it the key of every record a repair replaced under another key (`v_equity_replaced_records`), and each family leaves those records out. The keys are looked for in every family; every version of a repair counts, so a record stays out when its repair is later deleted; a repair whose `errorROEID` is not in `cat_feedback_error` replaces nothing. The original is taken to have been reported under the repair's `cat_reporter_imid`, which the specification does not say.

This depends on `cat_feedback_error.error_roe_id` being populated by the feedback ingestion job, which is not in this repository. Named Errors carry no `errorROEID` (Section 7.5), and are not matched.

**Delete instructions.** A delete instruction has three fields (Section 7.6.3, Table 165): `actionType`, `errorROEID` and `firmROEID`. It has no `type`, so it belongs to no event family, and for a record whose error was in the firmROEID or the eventTimestamp it must give the `errorROEID` and no firmROEID. Silver keeps each instruction as received in `link_cat_delete_instruction` (`ddl/dv2/dv2_links.sql`), with the CAT Reporter IMID of its file. The notebook reads them (`v_equity_delete_instructions`), finds the record of an `errorROEID`-only instruction through `cat_feedback_error`, and leaves out the record each one names, by CAT Reporter IMID and firmROEID.

An instruction removes only what was loaded before it, because a firmROEID may be used again after its delete. One that names no record, because its `errorROEID` is not in `cat_feedback_error` or it gives neither identifier, stops the pipeline: a delete that is skipped would leave in Gold a record the firm has told CAT to remove. A record whose current satellite row is a `DEL` is left out as well.

**Limits.**

- A repair is matched to its original only once the error feedback is in `cat_feedback_error`. Until then both stay in Gold; the next run after the feedback is loaded puts it right, because the tables are rebuilt.
- A delete instruction whose `errorROEID` is not yet in `cat_feedback_error` stops the pipeline until the feedback is loaded. The instructions are read whatever product they concern, so one about an option or a multi-leg record does the same.
- The key uses the IMID as Silver gives it. A correction or delete that Silver resolves to a different IMID from the original's misses the record.
- The timing rules of Section 7.6 (a correction after T+4 is "appended to the audit trail" and does not replace the record for CAT's processing) are not modelled. Gold always shows the firm's latest version.
- File deletion (Section 7.6.4) is not modelled as such. It has to arrive as one delete instruction per record.
- Nothing in this repository loads the equity Silver tables or `link_cat_delete_instruction`.

**The option and multi-leg notebooks do the same.** `dlt_fact_option_events.py` is the equity loader with `optionID` for `symbol`. `dlt_fact_multileg_events.py` applies the same repairs and delete instructions since 2026-12-26 (`v_multileg_replaced_records`, `v_multileg_delete_instructions`), across its two families, order and quote. It differs in where it reads the key of a record, because the multi-leg links do not hold all three parts: the CAT Reporter IMID is the one in the key of the order or the quote, in its hub (`multileg_order_bk_imid`, `multileg_quote_bk_imid`), and `link_multileg_event` has no `event_date`, so the Event Date of an order event is the date of its `event_timestamp` in Eastern Time, whatever the session's time zone (`eastern_date`). Until 2026-12-26 it was read in the session's time zone, and an order of 8 PM Eastern got the next day's date on a session in UTC: its date was then not the one CAT's feedback holds, and a repair of it under another firmROEID did not find it. The legs of a record that is left out go with it: the leg facts are built from the events that stand.

**The multi-leg key dates.** The hubs hold the key date of an order or a quote as a DATE, and the facts hold `order_key_date` and `quote_key_date` as timestamps. The instant written is midnight in Eastern Time on that date, whatever the session's time zone (`eastern_midnight`; until 2026-12-26 it was midnight in the session's zone, so a session in UTC put the key date on the evening before, Eastern, and the submission generator sent the day before). The time of day is always midnight: Silver does not keep it.

### 3.2 Dimension lookup (point-in-time correct)

Every lookup resolves against the dimension row **effective on `event_date`**. The dimensions carry day-grain validity, so the comparison is on the date:

```sql
LEFT JOIN gold.dim_venue dv
 ON src.venue_hk = dv.dv2_source_hk
 AND src.event_date BETWEEN dv.effective_start_date AND dv.effective_end_date
```

A reference Silver has not resolved, or one with no dimension row on that date, leaves the key empty. The event is still loaded.

---

## 4. Schedule

| Job | Target | Cadence | Window | SLA |
|-----|--------|---------|--------|-----|
| `gold_dim_scd2_merge` | 6 SCD2 dims | Nightly 02:00 ET | 02:00-03:00 | 60 min |
| `gold_dim_static_refresh` | `dim_date`, `dim_event_type` | On-demand | n/a | 15 min |
| `gold_fact` pipeline (`dlt_fact_equity_events` and the option and multi-leg notebooks) | the equity, option and multi-leg event facts | not set: the three generic facts' 15-minute jobs were retired with them on 2026-12-24 | n/a | n/a |
| `gold_fact_cais_snapshot` | `fact_cat_customer_records` | Daily 18:00 ET | 18:00-18:30 | 30 min |
| `cat_submission_generator` | CAT SFTP | Daily 06:00 ET T+1 | 06:00-07:45 ET | hard 08:00 ET deadline |
| `cat_feedback_ingestion` | `cat_feedback_error` | Hourly from CAT feedback SFTP | 24×7 | 30 min |

---

## 5. Data Quality Gates

Each load enforces GE expectations before commit:

- `expect_column_values_to_not_be_null(firm_roe_id)` - required on every fact row
- `expect_column_values_to_not_be_null(dv2_source_hk)` - BCBS 239 lineage
- `expect_column_values_to_match_regex(cat_event_code, '^[A-Z]{3,7}$')` - CAT taxonomy
- `expect_column_value_lengths_to_be_between(sha256_checksum, 64, 64)` - SHA-256 digest
- `expect_column_values_to_be_in_set(ack_status, [...])` - enum conformance
- Referential: every `dim_*_sk` on fact must exist in the dim - blocked via Databricks constraint `ENFORCED`

---

## 6. Lineage & Audit

- `dv2_source_hk` on every Gold row points back to Silver hub/link hash -> BCBS 239
- `cat_submission_batch.sha256_checksum` + `batch_id` traced into every submitted event -> CAT audit
- `cat_feedback_error.batch_id` + `firm_roe_id` closes the loop to originating Gold fact row
- All tables have `delta.enableChangeDataFeed=true` - change log is queryable for audit

---

## 7. Idempotency

All fact loads are idempotent via Delta MERGE on the unique key
`(event_date, reporter IMID, firm_roe_id)` (Section 3.1) - replays are safe.
All SCD2 dim loads are idempotent via the `row_hash` check - no-op when source unchanged.

---

