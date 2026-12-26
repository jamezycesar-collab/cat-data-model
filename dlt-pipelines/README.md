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

# Silver to Gold DLT Pipelines

Delta Live Tables (DLT) pipelines that transform the Silver Data Vault 2.0
layer into the Gold star schema documented in `ddl/gold/`, with the option, multi-leg and CAIS Gold tables in
`ddl/option/`, `ddl/multileg/` and `ddl/cais/`.

## Contents

```
dlt-pipelines/
├── README.md (this file)
├── config/
│ └── pipeline_config.json DLT pipeline settings (clusters, storage, triggers)
├── dim_pipelines/ Dimension pipelines (SCD2 merge + static seeds)
│ ├── dlt_dim_date.py
│ ├── dlt_dim_event_type.py
│ ├── dlt_dim_party.py
│ ├── dlt_dim_instrument.py
│ ├── dlt_dim_venue.py
│ ├── dlt_dim_account.py
│ ├── dlt_dim_desk.py
│ └── dlt_dim_trader.py
├── fact_pipelines/ Event-grain and snapshot facts
│ ├── dlt_fact_option_events.py Simple option: the four event facts and the trade and fulfillment side details
│ ├── dlt_fact_multileg_events.py Multi-leg: dim_rfq, order and quote facts, their legs
│ ├── dlt_fact_equity_events.py Equity: the five event facts and the trade and fulfillment side details
│ ├── dlt_fact_cais_fdid.py
│ ├── dlt_fact_cais_customer.py
│ ├── dlt_fact_cais_submission.py
│ └── dlt_fact_cat_customer_records.py DEPRECATED marker; raises on import
└── tests/ PyTest / chispa unit + integrity suites
 ├── test_dim_scd2_invariants.py
 ├── test_fact_quality_gates.py
 ├── test_referential_integrity.py
 ├── test_surrogate_keys.py
 ├── test_dim_validity.py
 ├── test_dim_columns.py
 ├── test_dim_snapshots.py      (seven SCD2 dimensions, dim_cat_reporter included)
 ├── dim_notebook_harness.py
 ├── test_equity_silver.py      (the equity Silver DDL against the specification extract)
 ├── test_equity_gold.py        (the equity Gold DDL against the extract and against Silver)
 ├── test_equity_pipeline.py    (the equity pipeline against the DDL, and a run on a small scenario)
 └── test_multileg_pipeline.py
```

## Execution Topology

```
┌────────────────────────┐ ┌────────────────────────┐
│ Silver (Data Vault 2.0)│ │ Gold (Star Schema) │
│ hubs / links / sats │──DLT──▶│ dim_* / fact_cat_* │
│ pit / bridge / BV │ │ cat_submission_batch │
└────────────────────────┘ │ cat_feedback_error │
 └────────────────────────┘
 │
 ▼
 ┌────────────────────────┐
 │ 07_submission_generator│
 │ (BZip2 JSON -> SFTP) │
 └────────────────────────┘
```

Two DLT pipelines are defined:

| Pipeline | Purpose | Trigger | Edition | Channel |
|----------|---------|---------|---------|---------|
| `gold_dim_pipeline` | SCD2 merge of 6 dims + seed of 2 static dims | Nightly 02:00 ET | Advanced | Current |
| `gold_fact_pipeline` | Current-state load of the facts listed in the config; the three CAT event facts apply corrections, repairs and deletes with `apply_changes` | Every 15 min intraday | Advanced | Current |

`gold_fact_pipeline` in `config/pipeline_config.json` lists six notebooks:
the equity notebook, the simple-option notebook, the multi-leg notebook and
the three CAIS facts. The simple-option notebook, `dlt_fact_option_events.py`,
replaced three on 2026-12-26 (`dlt_fact_option_order_events.py`,
`dlt_fact_option_executions.py`, `dlt_fact_option_allocations.py`); it loads
the six option event tables from the option Silver event model, as the equity
notebook loads the equity ones. One file in `fact_pipelines/` is left out
on purpose: `dlt_fact_cat_customer_records.py` is a deprecation marker that
refuses to run.

`dlt_fact_multileg_events.py` writes five tables: `dim_rfq`,
`fact_multileg_order_events`, `fact_multileg_quote_events` and the legs of
each. Orders and quotes are separate facts and the request for quote links
them. Its column lists and its required-field rules are the Gold DDL's, and
`tests/test_multileg_pipeline.py` fails if they differ. The row keys are
deterministic, so a leg works out its event's key and a fact its RFQ's key
without a lookup.

The CAIS facts are snapshot-grain but run on the same 15-minute trigger as the
event facts, as the earlier customer-records notebook did. Give them their own
pipeline if a daily schedule is wanted. None of this has been deployed or run
from this repository.

`Advanced` edition is required for expectations (`@dlt.expect_all_or_fail`),
change data capture (`dlt.apply_changes`), and CDF consumption.

## Quality Gates

Each fact pipeline enforces the following expectations inline:

- `firm_roe_id IS NOT NULL`
- `dv2_source_hk IS NOT NULL` (BCBS 239 lineage)
- `cat_event_code RLIKE '^[A-Z]{3,10}$'` (CAT taxonomy)
- `cat_event_code IN (seeded event list)` (referential to `dim_event_type`)
- `event_date IS NOT NULL`

Each dim pipeline enforces:

- `row_hash LENGTH = 64` (SHA-256 hex digest)
- `effective_start_date <= effective_end_date`
- Exactly one `is_current = TRUE` per business key

Violations set `on_violation='drop'` for soft expectations or `'fail'` for
hard regulatory gates (see individual files).

## Lineage

Every Gold row carries `dv2_source_hk` - the concatenated SHA-256 hash key
of the originating Silver hub/link. The DLT graph renders the full lineage
tree; `DESCRIBE HISTORY` on any Gold table shows which Silver commit version
fed it.

## Deploy

```bash
databricks bundle deploy --profile cat-prod -t prod
# or create manually from the Databricks UI -> Workflows -> Delta Live Tables
```

See `config/pipeline_config.json` for the pipeline JSON definitions.
