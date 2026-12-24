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
 (streaming bronze feed) (snapshot views) (SCD2 merge) (append-only) (07_*.py)
```

Load order (enforced in Databricks Workflow DAG):

1. `dim_date` - static seed (run once on setup; refresh annually for trading calendar)
2. `dim_event_type` - static seed (99 CAT events from `primary-sources/cat_im_event_types.csv`; refresh only on CAT tech spec upgrade)
3. `dim_party`, `dim_instrument`, `dim_venue`, `dim_account`, `dim_desk`, `dim_trader` - nightly SCD2 merge
4. `fact_cat_order_events`, `fact_cat_allocations`, `fact_cat_quotes` - intraday append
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
- `dim_party.cat_imid` is written empty. A firm can report under several CAT IMIDs, so the IMID is not an attribute of the party (decided 2026-12-22). `dim_cat_reporter` holds one row per IMID and version and names the party the IMID belongs to. It is built the same way, from `pit_cat_reporter`, which names the `link_party_cat_reporter` row in force each day. A fact finds its reporter by the IMID it was reported under and the event date, and its firm through the reporter.

Which Silver column feeds each Gold column is listed in `dlt-pipelines/tests/test_dim_columns.py`, which fails if a notebook reads anything else.

### 2.2 SCD2 MERGE (atomic close-and-insert)

**The surrogate key** (decided 2026-12-18). `dim_*_sk` on the six SCD2 dimensions is deterministic: the 64-bit xxHash of the business key and the start of the version, joined by the unit separator (character 31). The same version gets the same key on every run and after a full rebuild, so fact rows keep pointing at the version they were loaded against. It is not an identity or a sequence. The DLT notebooks set it after `apply_changes`, from the business key and `__START_AT` (a timestamp start is taken as microseconds since the epoch, so the session time zone does not change the key). The SQL below shows the same rule on `effective_start_date`. `dim_date.date_sk` (YYYYMMDD) and `dim_event_type.dim_event_type_sk` (1 to 99) are unchanged.

**The effective dates** (decided 2026-12-21). The dimension is kept at the grain of a day. The history keeps a version from `__START_AT` up to, but not including, `__END_AT`; the published dimension turns that into dates a fact can use with `BETWEEN`:

- `effective_start_date` is the day of `__START_AT`.
- `effective_end_date` is the day before `__END_AT`, or 9999-12-31 for a current version. Two versions of one business key therefore never share a day.
- `is_current` is true where `__END_AT` is empty.
- The version in force on a day is the one in force at the end of that day. Where several versions start on one day, only the last is published, and it keeps its own `__START_AT` for the surrogate key. The others stay in the `dim_*_scd2` history table.
- A version closed on the day it started covers no day and is not published.

The day is taken in the session time zone, as `event_date` is on the facts. The version the history is built on must be a date, a timestamp or an ISO date string; the notebooks refuse anything else.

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
 INSERT (dim_party_sk, party_id_bk, lei, cat_imid, crd, fdid, party_type, party_status,
 legal_form, incorporation_country, domicile_country, tax_residency,
 ultimate_parent_party_id, g_sib_flag, pep_flag, mifid_ii_category,
 effective_start_date, effective_end_date, is_current, row_hash,
 dv2_source_hk, load_date, record_source) VALUES (xxhash64(concat_ws(chr(31), src.party_id_bk, cast(src.effective_start_date AS STRING))), src.party_id_bk, src.lei, src.cat_imid,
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

## 3. Fact Load Pattern (event-grain, current state)

Facts are loaded intraday from the Silver detail satellites and their links, one row per record. Example: `fact_cat_order_events`:

| Gold column | Source | Notes |
|-------------|--------|-------|
| `order_event_fact_sk` | `xxhash64` of `event_date`, `cat_reporter_imid` and `firm_roe_id` | deterministic row key; see 3.1 |
| `event_date` | `lnk_order_event.event_date` | partition key |
| `firm_roe_id` | `lnk_order_event.firm_roe_id` | CAT firmROEID: unique for the Event Date and CAT Reporter IMID |
| `cat_reporter_imid` | `sat_order_event_details.cat_reporter_imid` | CAT Reporter IMID the record was reported under: from the record, else from the file; see 3.1 |
| `action_type` | `sat_order_event_details.action_type` | CAT actionType of the version held: NEW, COR or RPR |
| `error_roe_id` | `sat_order_event_details.error_roe_id` | CAT errorROEID; required for RPR, blank for NEW |
| `cat_order_id` | `hub_order.order_id_bk` | via hub |
| `cat_event_code` | `sat_order_event_details.cat_event_code` | FK to dim_event_type |
| `dim_party_sk` | `dim_party` lookup on `hub_party.party_id_bk` | SCD2 current |
| `cat_reporter_sk` | `dim_cat_reporter` lookup on `cat_reporter_imid` | the version in force on `event_date` |
| `dim_instrument_sk` | `dim_instrument` lookup | SCD2 current |
| `dim_venue_sk` | `dim_venue` lookup on venue MIC | nullable |
| `dim_account_sk` | `dim_account` lookup | nullable |
| `dim_desk_sk` | `dim_desk` lookup | nullable |
| `dim_trader_sk` | `dim_trader` lookup | nullable |
| `event_timestamp` | `sat_order_event_details.event_timestamp` | DATETIME2(7) |
| `event_nanos` | `sat_order_event_details.event_nanos` | for MEOTS |
| `quantity`, `price`, `side`, etc. | `sat_order_event_details.*` | 1-to-1 |
| `dv2_source_hk` | `lnk_order_event.event_link_hk` | BCBS 239 lineage |

### 3.1 Merge strategy

```sql
MERGE INTO gold.fact_cat_order_events AS tgt
USING staging_order_events AS src
ON tgt.event_date = src.event_date
AND tgt.cat_reporter_imid = src.cat_reporter_imid
AND tgt.firm_roe_id = src.firm_roe_id
WHEN MATCHED AND src.action_type = 'DEL' THEN DELETE
WHEN MATCHED THEN UPDATE SET... -- COR or RPR replaces the row
WHEN NOT MATCHED AND src.action_type <> 'DEL' THEN INSERT (...)
;
```

**The key.** CAT IM Technical Specifications v4.1.0r15, Section 2.3.3: "The firmROEID must be unique for the Event Date and CAT Reporter IMID". The key is therefore `(event_date, reporter IMID, firm_roe_id)`. The event code is not part of it: one reporter cannot use the same firmROEID for two records on a date, whatever their event types. Each fact carries the IMID in `cat_reporter_imid`, and the key is `(event_date, cat_reporter_imid, firm_roe_id)`, as the specification scopes it. `test_firm_roe_id_unique_per_event_date_and_reporter_imid` checks the rule on those columns, across the three event facts together. Until 2026-12-23 the key used `dim_party_sk` in place of the IMID, which treated a firm reporting under several IMIDs as one reporter.

**The reporter.** Section 2.4.1.1 has `CATReporterIMID` "populated in file names and optionally on CAT Events", so the IMID of a record is the one on the record where it is populated and the one in the name of the file it arrived in otherwise. Silver must resolve that and give it on every row, deletes included; the fact pipelines stop on a row without one. `cat_reporter_sk` is the version of `dim_cat_reporter` in force on the event date, and is required on every row that is stored. `dim_party_sk` is still read from the party Silver names on the event, not through the reporter, so the two can disagree; `test_reporting_firm_is_the_firm_of_the_reporter_imid` reports it if they do.

**Corrections.** MEOJ is not a correction. It is the Order Adjusted event (Section 4.8), "used to report simple order modifications including changes to the price or quantity of the order", and it is a new record with its own firmROEID. Corrections are reported with the `actionType` field (Section 7.6):

| actionType | Meaning | firmROEID |
|---|---|---|
| `NEW` | a new record | new |
| `RPR` | repair of a record for which CAT returned an error (7.6.1) | identified by the `errorROEID` from the feedback |
| `COR` | firm initiated correction (7.6.2) | "equal to the firmROEID of the original submission" |
| `DEL` | delete instruction (7.6.3) | that of the original submission, or the `errorROEID` |

A corrected record "will replace the original record for all further processing when the corrected record is received prior to T+4". So a `COR` record matches an existing row on the key above and replaces it, an `RPR` record is tied to the record it repairs by `errorROEID`, and a `DEL` removes the row.

**How Gold holds corrections (decided 2026-12-17).** Gold holds the current state: one row per record.

- A `NEW` record inserts a row.
- A `COR` or `RPR` record with the same key replaces the row. The row's `action_type` then says how the version held arrived, and `error_roe_id` carries the `errorROEID` a repair quoted.
- A `DEL` instruction removes the row. `DEL` is never stored, so the facts' `CHECK` allows `NEW`, `COR` and `RPR`.
- Versions are ordered by the time Silver received them (the detail satellite's `load_date`), not by `event_timestamp`, which a correction need not change. An older version that arrives late does not overwrite a newer one.
- After a delete, the same firmROEID can be inserted again, as Section 7.6.3 allows.
- Earlier versions and deleted records are not lost: they stay in the Silver satellite, and each fact has the Delta change data feed enabled.

The DLT pipelines under `dlt-pipelines/fact_pipelines/` implement this for `fact_cat_order_events`, `fact_cat_allocations` and `fact_cat_quotes` with `dlt.apply_changes` (SCD type 1) on the key above, with `apply_as_deletes` for `DEL`. The `MERGE` above is the equivalent for a platform without DLT, where `src` is the latest version of each key in the batch. It is safe only if batches arrive in order: DLT keeps each key's sequence value itself, and a hand-written `MERGE` would have to store the version's Silver `load_date` on the fact to refuse an older version.

The allowed values are in `primary-sources/cat_im_action_types.csv`, and `guardrails/validate_check_constraints.py` checks every `CHECK` on an `action_type` column against it.

**The row key** (`order_event_fact_sk`, `allocation_fact_sk`, `quote_fact_sk`). It follows the rule the dimensions use (Section 2.2): it is deterministic, the 64-bit xxHash of the record's business key, joined by the unit separator (character 31). The business key is `event_date`, `cat_reporter_imid` and `firm_roe_id`, the load key. The same record gets the same key on every run and after a full rebuild, and a correction or repair, which replaces the row, keeps it. It is not an identity or a sequence, and it is not monotonically increasing. The IMID as reported is used, not `cat_reporter_sk`, so the key does not change when the reporter's dimension history is restated. In SQL: `xxhash64(concat_ws(chr(31), cast(event_date AS STRING), cat_reporter_imid, firm_roe_id))`. Until 2026-12-23 the middle part was the reporting party's `party_id_bk`, so keys written before then differ and a table loaded under the old rule needs a full refresh.

Two things follow from that choice:

- A firmROEID reused after a delete (Section 7.6.3 allows it) gets the same key as the record that was deleted. The key identifies the business key, not one submission.
- A 64-bit hash can collide. The chance that any two of *n* records in a fact share a key is about *n*² / 2⁶⁵: 0.03% at 100 million rows, 2.7% at one billion, and 50% at about five billion. A collision does not lose data, because the load key is the business key, not this column; it means two rows share a row key. `test_gold_fact_key_is_populated_and_unique` reports it. A fact expected to pass a billion rows should not treat this column alone as unique.

**Repairs that change the key** (`errorROEID` matching). Section 7.6.1 requires a repair for an error "associated with the eventTimestamp, or firmROEID". Such a repair has a different key from the record it repairs, so the key alone would insert it beside the original. CAT's ingestion error feedback pairs the two: each feedback record carries the `errorROEID`, "Identifier for the record that has errors. Populated with a CAT-assigned identifier", and the original record (Table 156). `cat_feedback_error` holds that pairing in `error_roe_id`, `event_date` and `firm_roe_id`.

For each `RPR` record the fact pipelines look its `error_roe_id` up in `cat_feedback_error`. If the original's `event_date` or `firm_roe_id` differs from the repair's, they add a delete for the original's key, sequenced with the repair, so the repair replaces the original. A repair with the same key needs nothing: it replaces the row through the key. The original is taken to have been reported under the repair's `cat_reporter_imid`. Several feedback rows for one `errorROEID`, one per error code, give one delete.

This depends on `cat_feedback_error.error_roe_id` being populated by the feedback ingestion job, which is not in this repository. Named Errors carry no `errorROEID` (Section 7.5), and are not matched.

**Deletes that give only an `errorROEID`.** Section 7.6.3: a delete instruction for a record that drew a CAT error "may populate the errorROEID equal to the errorROEID value provided by CAT in the respective error feedback OR may populate the firmROEID equal to the firmROEID of the original submission", and it must use the `errorROEID` where the record was malformed or the error was in the `eventTimestamp` or the firmROEID. Such a delete has no key. The fact pipelines fill in its `firm_roe_id` and `event_date` from the record `cat_feedback_error` pairs with that `errorROEID`, the same pairing the repairs use, and it is then applied like any other delete. A delete that gives a firmROEID is not looked up.

If the `errorROEID` is not in `cat_feedback_error`, the delete stays without a key and the `firm_roe_id` and `event_date` gates stop the update. It is not dropped: a delete that is skipped would leave in Gold a record the firm has told CAT to remove, and nothing would retry it. A firm learns an `errorROEID` from the feedback itself, so this arises only when the feedback has not been loaded yet, and the update succeeds once it has. A delete that gives neither identifier is stopped by its own gate.

**What Silver must supply.** The detail satellites (`sat_order_event_details`, `sat_allocation_details`, `sat_quote_details`) must hold one row per submitted version, with `action_type`, `error_roe_id`, `load_date` and `cat_reporter_imid`. A `DEL` row must carry the firmROEID of the record it deletes or, for a record that drew a CAT error, the `errorROEID`. Either way it needs the reporter's IMID, which with the firmROEID and its date is the whole key, and a link row like any other version. A delete instruction carries no event type, so if Silver cannot tell which fact the record belongs to it can deliver the delete to each detail satellite: a delete for a key a fact does not hold changes nothing. The fact pipelines read Silver tables that `ddl/dv2/` does not define, so these columns are a stated requirement, not a checked one.

**Limits.**

- Matching a repair to its original by `errorROEID` (see below) needs the error feedback to be in `cat_feedback_error` when the repair is processed. A repair that arrives first is inserted beside the original, and nothing corrects that afterwards; `test_gold_holds_no_original_that_a_repair_replaced` reports it once the feedback is loaded, and the original then needs a `DEL`.
- A delete that gives only an `errorROEID` not yet in `cat_feedback_error` stops the update of its fact until the feedback is loaded (see below). That is deliberate, but it means a late feedback load delays that fact.
- The key uses the IMID as Silver gives it. A correction or delete that Silver resolves to a different IMID from the original's (one from the record, the other from the file name, say) misses the row.
- The timing rules of Section 7.6 (a correction after T+4 is "appended to the audit trail" and does not replace the record for CAT's processing) are not modelled. Gold always shows the firm's latest version.
- File deletion (Section 7.6.4) is not modelled as such. It has to arrive as one `DEL` per record.

### 3.2 SCD2 dimension lookup (point-in-time correct)

Every FK lookup resolves against the dim row **effective at `event_timestamp`**:

```sql
LEFT JOIN gold.dim_party dp
 ON src.party_id_bk = dp.party_id_bk
 AND src.event_timestamp BETWEEN dp.effective_start_date AND dp.effective_end_date
```

---

## 4. Schedule

| Job | Target | Cadence | Window | SLA |
|-----|--------|---------|--------|-----|
| `gold_dim_scd2_merge` | 6 SCD2 dims | Nightly 02:00 ET | 02:00-03:00 | 60 min |
| `gold_dim_static_refresh` | `dim_date`, `dim_event_type` | On-demand | n/a | 15 min |
| `gold_fact_order_events_incremental` | `fact_cat_order_events` | Every 15 min intraday | 04:00-20:00 ET | 8 min |
| `gold_fact_allocations_incremental` | `fact_cat_allocations` | Every 15 min intraday | 09:00-22:00 ET | 8 min |
| `gold_fact_quotes_incremental` | `fact_cat_quotes` | Every 15 min intraday | 04:00-20:00 ET | 8 min |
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

