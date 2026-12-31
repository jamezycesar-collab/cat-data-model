# Changelog

All notable changes to the data model are documented here. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased] - Order-system model: option, multi-leg and reference-data facts

On the owner's ask (2026-12-31, "close the gaps 1st before proceeding"). The transactional model gains the last facts the fit-gap found missing that the model can hold. No table is added.

### Changed (DDL, in every copy that holds each table: four dialects and the split-by-subject folders)

17 columns on eight tables, all nullable, and one comment:

| Table | Added | Serves |
|---|---|---|
| `order_event` | `open_close_indicator`, `multi_leg_price_type`, `underlying_symbol`, `originating_party_role_id`, `sender_type` | CAT openCloseIndicator, priceType, underlying, originatingIMID, senderType |
| `order_modification` | `open_close_indicator`, `multi_leg_price_type` | The same two, as they stand after the change |
| `order_leg` | `open_close_indicator` | The leg's openCloseIndicator |
| `order_route` | `exch_origin_code` | CAT exchOriginCode |
| `quote_event` | `reporter_party_role_id`, `account_id`, `originating_party_role_id` | CATReporterIMID of a quote received; firmDesignatedID and accountHolderType of a quote; originatingIMID |
| `execution` | `trade_report_venue_id` | Where an equity trade was reported, for marketCenterID |
| `account` | `account_holder_type`, `institution_flag` | CAT accountHolderType and institutionFlag of an account |
| `venue` | `cat_exchange_id`, `cat_market_center_id` | The identifier CAT uses for an exchange or facility; a MIC is not it |
| `party_identifier.id_type` (comment) | `CLEARING_NUMBER`, `OCC_CLEARING_MEMBER` join the list of schemes | CAT clearingFirm, DVPCustodianID, occClearingMemberID |

Design points, all this model's own, read against Appendix G of the pinned spec (PDF pp.412-442):

- Reference data is reached by joins the model already had the keys for: a firm's IMID and clearing numbers through `party_identifier`, an exchange's CAT identifier through `venue`, an account's holder type through `account`.
- On an order received, CAT's receiverIMID is the reporting firm; no column is added for it.
- `DVPCustodianID` reads the custodian's clearing number or, for a bank, its DTC number. This model takes the existing `DTCC_PARTICIPANT` scheme to be that DTC number; the word `FOREIGN`, where a custodian has neither, is set when the record is derived.
- `venue.cat_exchange_id` and `cat_market_center_id` are empty until the reference pipeline loads the spec's lists into them.

### Result, from the regenerated fit-gap

- 588 of 656 fields have some source (89%; 527 before). No field is `partial` any more.
- In scope, 40 gaps are left, all of them what the reporting step supplies when the CAT record is derived: `firmROEID`, `errorROEID`, `representativeInd`, `representativeQuoteInd`, `sideDetailsInd`, `fulfillmentLinkType`, `reportingExceptionCode`. They are left out of the order system on purpose. The other 28 fields with no source are the ATS only fields, out of scope.
- A source is not a proof: `join` and `translate` say where a value comes from. The derivation still has to be written and tested.

### Also

- `docs/relationship_matrix.csv` has the five new relationships; the ontology outputs are regenerated.
- `scripts/test_build_oms_fit_gap.py` (13 tests) now holds every DDL copy to the same columns for thirteen tables, and pins what is left in scope to the seven reporting fields.

### Not done

- The spec's lists of exchange identifiers and market center codes are not loaded into `venue`.
- The wrong event codes in the `cat_event_type` comments are not corrected.
- The staging layer of CAT-shaped records, the derivation and the loaders.

## [Unreleased] - Order-system model: the equity facts an order system knows

On the owner's ask (2026-12-31, "Build as proposed"). The transactional model gains the order-system facts that the fit-gap found missing for equity. Reporting facts, reference data and the ATS only fields are not added, by the owner's decisions of the same day.

### Changed (DDL, in all four dialects and both split-by-subject folders)

57 columns on six tables, all nullable:

| Table | Added |
|---|---|
| `order_event` (14) | `order_key_date`, `prior_order_event_id`, `manual_order_event_id`, `electronic_dup_flag`, `trading_session`, `cust_dsp_intr_flag`, `negotiated_trade_flag`, `net_price`, `bfmm_flag`, `paired_order_id`, `cancel_quantity`, `initiator`, `request_timestamp`, `trigger_price` |
| `order_modification` (11) | The order's terms as they stand after the change: `price`, `quantity`, `min_quantity`, `leaves_qty`, `trading_session`, `net_price`, `cust_dsp_intr_flag`, `bfmm_flag`; and `electronic_timestamp`, `electronic_dup_flag`, `manual_order_event_id` |
| `order_route` (12) | `electronic_timestamp`, `electronic_dup_flag`, `trading_session`, `net_price`, `dup_roid_cond`, `paired_order_id`, `cancel_quantity`, `initiator`, `request_timestamp`, `receiving_desk_type`, `desk_order_id`, `prior_desk_order_id` |
| `quote_event` (10) | `quote_key_date`, `sequence_number`, `only_one_quote_flag`, `unsolicited_ind`, `unpriced_flag`, `manual_flag`, `electronic_timestamp`, `quote_wanted_ind`, `initiator`, `mp_status_code` |
| `execution` (4) | `key_date`, `electronic_timestamp`, `tape_trade_id`, `prior_execution_id` |
| `allocation` (6) | `allocation_key_date`, `trade_date`, `allocation_type`, `allocation_instruction_time`, `cancel_timestamp`, `prior_allocation_id` |

Three tables, 83 to 86 entities:

- **`execution_side`**: one row for each side of a trade (BUY, SELL) or fulfillment (CLIENT, FIRM), with its order, quantity and account. An execution named one order before.
- **`order_aggregation`**: one row for each order that a representative order, a modification of one, or a quote stands for. It replaces the JSON list of IDs in `order_event.aggregated_orders`, which stays for now.
- **`quote_route`**: one row each time a quote is sent to, or received from, another firm or a quotation system.

Design points, all this model's own:

- A prior, parent or manual order's key date has no column: it is reached through `prior_order_event_id`, `parent_order_id` or `manual_order_event_id`.
- The new columns hold the order system's own values. Where CAT has a list of codes (`tradingSession`, `initiator`, `receivingDeskType`, `allocationType`, `unsolicitedInd`, `quoteWantedInd`, `mpStatusCode`), the mapping to CAT's codes is made when the record is derived, and the fit-gap says `translate`.
- Every column comment names the CAT field it serves; the definitions were read from Appendix G of the pinned spec (PDF pp.412-442).

### Result, from the regenerated fit-gap

- Equity has no order-system gap left (93 before). All products: 527 of 656 fields have some source (80%; 356 before), and 37 required fields have none (124 before).
- Left in scope: 19 order-system facts of options and multi-leg orders, 57 of reference data, 40 that the reporting step supplies.

### Also

- `ontology/alignment/concept_alignment.csv` and `ontology/alignment/second_pass/standards_alignment.csv` have rows for the three tables: `quote_route` as a subclass of FIBO's Occurrence, as `order_route` is; the other two and all six CDM and ISO 20022 rows as no match, after a search of the pinned indexes. The ontology outputs are regenerated (95 concepts in the extract's count, 92 before).
- `docs/entity_catalog_expanded.md`, `docs/relationship_matrix.csv` (16 relationships), `README.md` and the count statements are updated.
- `scripts/test_build_oms_fit_gap.py` (13 tests) now also holds the six DDL copies to the same columns, in the same order, for the nine tables the events use.

### Not done

- The event codes named wrongly in the `cat_event_type` comments are not corrected.
- `order_event.aggregated_orders` is not removed.
- The three tables are not in the Data Vault mapping, the diagrams, the business dictionary workbook or Silver. Nothing loads them yet.
- Option and multi-leg order-system facts, reference data and the reporting step are later steps.

## [Unreleased] - Fit-gap: who owns each gap

On the owner's decision (2026-12-31): split the gaps by ownership. The order-system model is to gain only the facts an order system knows; reporting facts are assigned when the CAT records are derived; market data and reference data come from their own sources. Analysis only: no DDL, pipeline or reference data changed.

### Added

- Every field with no source, or a partial one, has an owner in `docs/oms_fit_gap/fit_gap_fields.csv` (`owner`, `owner_note`) and in a new section of `docs/OMS_FIT_GAP.md`: `order_system`, `reference_data`, `reporting` or `market_data`. The reading was made against the definitions in Appendix G of the pinned spec (PDF pp.412-442); thirteen fields carry a note, ten of them marked as judgement.
- `ats_only` marks the twelve fields whose description in Appendix G opens "ATS only field" (PDF pp.414-442).

| Owner | Gaps | Required on some event | For an ATS only |
|---|---|---|---|
| order_system | 226 | 100 | 11 |
| reference_data | 59 | 15 | 0 |
| reporting | 40 | 25 | 0 |
| market_data | 18 | 0 | 18 |
| All | 343 | 140 | 29 |

For equity alone: 167 gaps, of which 92 are order-system facts not for an ATS only (58 distinct fields), 28 reference data, 18 reporting, and 29 for an ATS only.

### Corrected

Four answers of the first pass were made from the field's name and did not hold against Appendix G:

- `onlyOneQuoteFlag` says whether the quoting system allows one active quote at a time. It cannot be read off a quote's prices: now `none`, was `derive`.
- `unsolicitedInd` also says which side is unsolicited: now `partial`.
- `triggerPrice` is the price at which the order became effective, not the stop price set on it: now `partial`, was `direct`.
- `tradeDate` follows Appendix D's Trade Date, which the model does not apply: now `partial`.

The totals move with them: 300 of 656 fields have no source (was 299), 124 of them required on some event (was 123).

### Scope: no ATS

The owner's decision (2026-12-31): the firm modelled runs no alternative trading system. The twelve ATS only fields need no source (`in_scope` is N for them in the CSV), which takes 28 of the 343 gaps out of scope, and with them the whole of market data. Left to close: 315 gaps (equity 139, option 100, multi-leg 76): 216 order-system facts, 59 reference data and 40 reporting. `docs/OMS_FIT_GAP.md`, "In scope", has them by product and by table.

### Open

- `seqNum` is called ATS only by the dictionary and is also carried by the quote events with Include Key R or C. It is kept in scope there.

## [Unreleased] - Order-system fit-gap

On the owner's ask (2026-12-28). The owner's direction: the source of the CAT records is an order management system, as at an investment firm; the build runs on local Spark first and Databricks after; a record that fails a rule is quarantined and reported. This is the first step, analysis only: no DDL, pipeline or reference data changed.

### Added

- **`docs/OMS_FIT_GAP.md`** and **`docs/oms_fit_gap/fit_gap_fields.csv`** (656 rows). For every field of each of the 88 active events, whether the transactional model (`ddl/CAT_PreTrade_DDL_DeltaLake.sql`) has a column that would supply it, and how: direct, translate, join, derive, partial or none. The fields and their requirements are read from the spec extracts; the answer for each field is this model's design reading, not the regulator's.
- **`scripts/build_oms_fit_gap.py`** generates both and, with `--check`, fails when they are out of date. It refuses an answer that names a column the DDL does not have. **`scripts/test_build_oms_fit_gap.py`** (8 tests) holds it to every field of every event.

### What it found

- Of 656 fields to supply, 357 (54%) have some source and 299 have none. Of the 344 that are required on at least one event, 123 have none.
- No event table has a `firmROEID` or the time of a key date, and `actionType` has no column: all 88 events need them.
- `execution` names one order, where a trade between two of the firm's orders and a fulfillment need two sides. `order_modification` holds one changed field a row as text, where a CAT modification restates the order. `quote_event` has nothing for a routed, received, modified or cancelled quote.
- Ten codes in the tables' `cat_event_type` comments are wrong for their table, two of them (`EOA`, `EOC`) not CAT IM codes at all. The comment on `allocation` also calls MEAA "Allocation Accepted"; the spec's name is Amended Allocation. Not corrected here.

### Not done

- The transactional model is not changed. Extending it, the staging layer of CAT-shaped records, the Silver loaders, synthetic data and the data quality rules are later steps.
- The three migrations recorded as open (`hub_option_order`, `fact_option_order_events`, the MEOMS rule on `fact_equity_order_events`) are not needed: the owner confirmed on 2026-12-27 that no table is deployed.

## [Unreleased] - Multi-leg key dates are midnight Eastern

On the owner's ask (2026-12-26).

### What was wrong

`dlt_fact_multileg_events.py` made `order_key_date` and `quote_key_date` by casting the hub's key date, a DATE, to a timestamp. That is midnight in the session's time zone. On a session in UTC the key date of 16 November 2026 became the instant 7 PM Eastern on 15 November, and the submission generator, which writes Eastern Time, wrote `orderKeyDate` as `20261115T190000`: the day before. In summer it wrote `20260714T200000` for 15 July. On a session in India time it was `20261115T133000`. Only a session in Eastern Time was right.

### Fixed

- Both columns are midnight in Eastern Time on the key date, whatever the session's time zone (`eastern_midnight`, built with `make_timestamp` and the zone `America/New_York`, so the day's own offset is used, winter or summer).
- **`dlt-pipelines/tests/test_multileg_key_dates.py`** (25 tests). The notebook is run in sessions in UTC, Eastern Time and India time, over an order and a quote of a winter key date (16 November) and a summer one (15 July). The instant Gold holds is midnight Eastern in every session. The value is then followed through the submission generator: as collected from Gold and as the `orderKeyDate` or `quoteKeyDate` of the record it is `20261116T000000.000000000` and `20260715T000000.000000000`. With the fix taken out, the UTC and India runs fail.

### Not done

- **The time of day.** The Silver hubs hold the date of the key only (`multileg_order_bk_keyDate`, `multileg_quote_bk_keyDate` are DATE), so the time is always midnight, where CAT's `orderKeyDate` carries the time the order was assigned its ID. Keeping it would be a change to the Silver hubs.
- No other notebook is touched: the equity and option hubs hold their key dates as timestamps.
- On a session not in Eastern Time, `order_key_date` and `quote_key_date` of rows already loaded change to the right instant when the pipeline next rebuilds the facts. The row keys do not change: a key date is not part of one.

## [Unreleased] - Multi-leg repairs and deletes; MEOMS must carry its aggregated orders

Two fixes, on the owner's ask (2026-12-26). Against CAT IM Tech Specs v4.2.0r4.

### 1. The multi-leg notebook did not apply repairs or delete instructions

**What was wrong.** `dlt_fact_multileg_events.py` knew a delete only as a `DEL` row of the event satellite. It did not read `link_cat_delete_instruction`, so a record deleted by an instruction stayed in Gold, and an instruction that gives the errorROEID alone could not reach it at all. It did not match repairs, so a record repaired under another firmROEID or Event Date stayed in Gold beside its repair. The equity and option notebooks did both.

**What it does now**, as they do (Section 7.6.1, PDF p.362; Section 7.6.3, PDF p.365; the document prints those pages as 324 and 327):

- A record repaired under another firmROEID or Event Date is left out. The record in error is found through `cat_feedback_error`, and looked for in both families, order and quote, whichever family the repair is in.
- A record named in `link_cat_delete_instruction`, by its firmROEID or by the errorROEID CAT gave it, is left out. A version loaded after the instruction is a firmROEID used again, and stands. An instruction that names no record stops the run.
- The legs of a record that is left out go with it: both leg facts are built from the events that stand.

**What differs from the other two notebooks** is where the key of a record is read (`FAMILY_TABLES`, `_keyed_links`): the multi-leg links have no `cat_reporter_imid`, so the reporter is the IMID in the key of the order or the quote, in its hub; and `link_multileg_event` has no `event_date`, so the date is that of `event_timestamp` in Eastern Time.

**The Event Date of a multi-leg order event is now its Eastern date, whatever the session's time zone** (`eastern_date`). The notebook took the date of `event_timestamp` in the session's time zone. On a session in UTC an order of 8 PM Eastern got the next day's `event_date`, and with it another partition, another `date_sk` and another row key. CAT's feedback holds the Eastern date ("Event Date must represent the date portion of the eventTimestamp reported in the record", Section 2.3.3, PDF p.43; timestamps are reported in Eastern Time, Table 3, PDF p.55), so a repair of that order under another firmROEID did not find the record in error, and both stayed in Gold. The date is read in Eastern Time in both places it is derived: the key of a record (`_keyed_links`) and the event itself (`v_multileg_order_events`). On a session already in Eastern Time nothing changes. On any other, the `event_date`, `date_sk` and row key of an order event between midnight in that zone and midnight Eastern change to the right ones; a deployed table rebuilt by the pipeline takes them on its next run.

**All other records come out unchanged.** The scenario of `test_multileg_pipeline.py` has no repair across keys and no delete instruction; its assertions were not touched and pass.

**`dlt-pipelines/tests/test_multileg_repairs.py`** (23 tests). In sessions in UTC, Eastern Time and India time, an order of 8 PM Eastern repaired under another firmROEID is left out, and the repair has the Eastern `event_date` and the same row key; with the fix taken out, the UTC and India runs fail. Also: a repair under another firmROEID; under another Event Date; across families, both ways; kept firmROEID; no feedback; repaired then deleted; the same firmROEID under another IMID; deletes by firmROEID and by errorROEID alone, of an order and of a quote; a firmROEID used again; another reporter's instruction; an instruction that names no record; the legs of every removed record.

### 2. The equity order fact let an Order Modified Supplement through without its aggregated orders

**What was wrong.** `aggregatedOrders` is Include Key R on MEOMS (Table 33, row 11, PDF p.137). `fact_equity_order_events` had no rule for it: the generator of the DDL left out columns that hold a sub-table as reported, and `test_equity_gold.py` skipped every column ending in `_json`. The same gap on MOOMS was closed in the option fact on 2026-12-26.

**Fixed.** `chk_fact_eqoe_req_aggregated_orders_json` in the Delta, Fabric Lakehouse and Fabric Warehouse files (Hive carries no checks), and the same rule in the equity notebook (`aggregated_orders_json_required`). `test_equity_gold.py` no longer skips the `_json` columns, so the two aggregated-order columns of a quote are held to the extract too: both are conditional on every quote event, and have no rule. No other line of the equity DDL changed.

### Not done

- A deployed `fact_equity_order_events` does not gain the new constraint by itself: the file creates the table. No migration is written.
- `link_multileg_event` still has no `event_date` or `cat_reporter_imid`; the notebook derives both.
- Nothing loads `link_cat_delete_instruction` or `cat_feedback_error`.
- Legs are still not tied to an event in Silver: every event of an order that has legs is given all the legs of the order.

## [Unreleased] - Submission generator: simple option events

Step 9, the last of the CAT missing-events plan, on the owner's ask (2026-12-26). Against CAT IM Tech Specs v4.2.0r4.

### What was missing

- **The generator had no option source.** It wrote the 39 equity and 19 multi-leg events. The 30 simple option events were in Gold since step 7 and loaded since step 8, and could not be submitted.

### Added

- **Four sources** in `ddl/gold/07_submission_generator.py`: `option_order_events`, `option_trade_events`, `option_fulfillment_events`, `option_allocation_events`, reading the four option event facts. Their records go in the same combined file per CAT Reporter IMID, after the earlier sources, so the 58 earlier events come out as they did: a test compares the lines byte for byte.
- **Side details** from `fact_option_trade_sides` and `fact_option_fulfillment_sides`.
- **Requirements** are also read from `primary-sources/cat_im_option_field_requirements.csv`. MOFA's side details are those of MOOF's sub-table (PDF p.257).
- **The Option Trade (MOOT), Section 5.1.10**, each rule read in the PDF:

| Rule | Where |
|---|---|
| `sideDetailsInd` is BUY or SELL, never NA: the event "is one-sided" | p.248 |
| Only the side it names is given, and that side is there | Table 84, rows 18 to 20, p.249 |
| `manualFlag` is true: "Must be marked as 'true'" | Table 84, row 10, p.249 |
| A side has an `orderID` or a `firmDesignatedID`, not both and not neither | Table 85, p.250 |
| `capacity` is P when a side gives a `firmDesignatedID` | Table 84, row 16, and Table 85 |

- **`fulfillmentLinkType` on MOOF and MOFA** (Table 150, PDF p.376; Appendix G, p.420):

| Value | What the record must have |
|---|---|
| O | `firmDetails.orderID` |
| OS | no `firmDetails` (they go in MOOFS events) |
| OE, OME | `firmDesignatedID` and `accountHolderType` in `firmDetails` |
| OML | `firmDetails.orderID`. **[INFERRED]** Table 150 says the value is used "when the orderID referenced in the firmDetails is a Multi-Leg New Order event"; it does not say "required", as it does for O. The code, its refusal message and this entry mark it |
| Y, YS, YP, YE, FOR | refused: "Allowed Values for Equity Events" only |

  An MOFA may leave `firmDetails` out under O, OML, OE or OME: its side details are "Required if changed" (Table 90, p.257).
- **The side rules options share with equity** now apply to option records: what the client side must and must not have (errors 2121 to 2125, which name no product), an `orderKeyDate` with an `orderID`, an `accountHolderType` with a `firmDesignatedID`, one set of details per side.
- **`dlt-pipelines/tests/test_submission_options.py`** (95 tests): every field of all 30 events in its JSON type; each rule both ways; equity, multi-leg and option events in one file; the five retired option quotes refused from every option source; a record that breaks a rule stops the run and no file is written.

### Decisions made here

- **A side of an Option Trade with neither an orderID nor an FDID is refused.** Table 85 says "When orderID is blank, firmDesignatedID must be populated", so the rule is "one of them", not only "not both".
- **OE and OME follow the amendment rule too**: an MOFA with no `firmDetails` is written.
- **A value of `fulfillmentLinkType` that is in neither list is not looked at.** Only the five equity values are refused by name; CAT rejects anything else.
- **A retired option quote is refused as an event with no field requirements**, the refusal any unknown event gets. No fact admits one, so this guards a row that should not exist.

### Not done

- OML and OME are also values of MEOF and MEFA (Table 150). The equity fulfillment rules have nothing for them, as before.
- Option order types are not translated: an option order with a type other than CAB, LMT or MKT stops the run, as an equity one does.
- The other conditional rules of the option event tables are not enforced here (for example what an order event must carry when `manualFlag` is true). Gold's NOT NULL columns and per-event CHECKs are.
- No deletes, no sending of files, no Silver loader, no migrations, and the MEOMS rule in equity: all out of scope.

## [Unreleased] - Option pipeline: one notebook loads the six option event tables

Step 8 of the CAT missing-events plan, on the owner's ask (2026-12-26). Options are left unlinked to the instrument dimension, as the owner decided.

### What was wrong (each confirmed in the files)

- **The three option notebooks did not match the Gold tables.** `dlt_fact_option_order_events.py` built the columns of the table as it was before 2026-12-26 and routed the five retired quote codes. `dlt_fact_option_executions.py` and `dlt_fact_option_allocations.py` loaded the two superseded facts.
- **All three read superseded Silver tables** (`link_option_event`, `sat_option_event_state`, `sat_option_order_state`).
- **All three would fail on an ambiguous column.** Each joined `link_option_event` to `sat_option_event_state` and then selected `record_source`, which both tables have.
- **None of them handled a correction, a repair or a delete instruction**, and none resolved the reporter.

### Added

- **`dlt-pipelines/fact_pipelines/dlt_fact_option_events.py`**, on the pattern of `dlt_fact_equity_events.py`. It loads `fact_option_order_events`, `fact_option_trade_events`, `fact_option_fulfillment_events`, `fact_option_allocation_events`, `fact_option_trade_sides` and `fact_option_fulfillment_sides` from the option Silver event model. Its column lists and rules are generated from the Gold DDL and enforced with `expect_all_or_fail`: every NOT NULL column, the event codes of the fact, the three record rules and the per-event rules (28 on the order fact, 5 on the fulfillment fact, 3 on the fulfillment sides).
- **Records as they stand.** A correction replaces its original. A repair under another firmROEID or Event Date removes the record it replaced, found through `cat_feedback_error` and looked for across all four option families. A delete instruction removes the record it names, by firmROEID or by errorROEID; one that names no record stops the run.
- **Resolved as for equity**: reporter, reporting firm (through the reporter), venue, account, desk, trader, event type, and the RFQ key on the order fact.
- **`dlt-pipelines/tests/test_option_pipeline.py`** (59 tests). The notebook is run on a small Silver scenario: one event of each of the 30 option events, holding only what its table requires, loads into the fact of its family and passes every rule. Then a correction, five repair cases (one across families), delete instructions by both identifiers, sides, and three incomplete records, each of which breaks exactly the rule it should.

### Removed

- **`dlt_fact_option_order_events.py`, `dlt_fact_option_executions.py`, `dlt_fact_option_allocations.py`.** `pipeline_config.json` lists the one notebook in their place (six fact notebooks in all), and the README follows.

### Changed

- **`test_retired_events.py`**: the option notebook takes none of the five retired quote codes, and the rule each option fact is loaded under refuses one on any date. The dated rule of the old notebook went with the notebook.

### Open, by the owner's decision

- **`instrument_sk` is empty on every option row.** The option satellites point to `hub_option_instrument`, `dim_instrument` is built from `hub_instrument`, and nothing links the two hubs. No link was added. The option is on every row as `option_id`.

### Not done

- No DDL changed. `fact_option_executions`, `fact_option_allocations` and the four superseded Silver tables are kept; nothing loads them now. Their DDL comments still say they are kept until the notebooks are moved.
- Nothing loads option Silver: there is no Silver loader. The submission generator has no option source, and option order types are not translated.
- Not run on Databricks. The notebook is run in the tests with a stand-in for `dlt`, as the equity one is.

## [Unreleased] - Option Gold: event facts on the equity pattern

Step 7 of the CAT missing-events plan, on the owner's ask (2026-12-26). Against CAT IM Tech Specs v4.2.0r4, Section 5.1.

### What was wrong (each confirmed in the files and the extract)

- **No option event could be loaded into `fact_option_order_events` as the specification defines it.** The table listed 29 codes under eleven NOT NULL CAT columns. Checked against the extract, not one of the 29 requires all eleven: none of the 24 order events requires `destination`, which the table made NOT NULL, and the tables of the five quote events do not require `orderID`.
- **The five quote codes were still in its CHECK**, with a rule refusing them from 2026-12-07. v4.2.0 retired the events; they have no table in the pinned version.
- **The option rows of the field mapping (76) were older than the extract** and were not checked against it. They mapped 47, 15 and 14 fields of three tables; the 30 events have 726 table rows.

### Added

- **Six option Gold tables**, in four dialects, generated from `primary-sources/cat_im_option_field_requirements.csv` and the option Silver satellites:

| Table | Events | Columns | NOT NULL | Per-event rules |
|---|---|---|---|---|
| `fact_option_order_events` (replaced under its name) | 24 | 74 | 17 | 28 |
| `fact_option_trade_events` | MOOT | 36 | 27 | 0 |
| `fact_option_trade_sides` | MOOT | 12 | 7 | 0 |
| `fact_option_fulfillment_events` | MOOF, MOOFS, MOFA | 34 | 17 | 5 |
| `fact_option_fulfillment_sides` | MOOF, MOOFS, MOFA | 13 | 7 | 3 |
| `fact_option_allocation_events` | MOPA, MOAA | 41 | 26 | 0 |

  Every field of the family's event tables is a column, under the name and type the Silver satellite gives it. `option_id` is part of the key where the equity facts have `symbol`. A field every event of the fact requires is NOT NULL; a field only some require has a CHECK naming exactly those events. That holds for a sub-table held as reported too: `aggregated_orders_json` must be present on MOOMS, whose table requires `aggregatedOrders` (Table 79 row 11, PDF p.239). Each event fact carries `cat_reporter_imid`, `cat_reporter_sk`, `party_sk`, `firm_roe_id`, `action_type` with the repair rules, and INT `date_sk` and `event_type_sk`. Row keys are set by the pipeline; none is an identity column.
- **`dlt-pipelines/tests/test_option_gold.py`** (55 tests). A sample row of each of the 30 events, holding only what its table requires, passes every rule of its fact; for every rule (each CHECK and each NOT NULL column, 155 in all) a row made to break it is refused by that rule.

### Changed

- **`fact_option_order_events` is replaced under the same name**, in all four dialects. The quote codes are gone from its CHECK and the dated rule with them. **A deployed table needs a migration**, which is not written: the files create tables and do not change one. No DROP or ALTER.
- **`fact_option_executions` and `fact_option_allocations` are kept and marked superseded** in each dialect file, until the notebooks that load them are moved.
- **`vw_option_lifecycle` is rebuilt on the four event facts.** Its nine columns keep their names. `event_family` is now `order`, `trade`, `fulfillment` or `allocation`; trades and fulfillments were one family, `execution`. The side of a trade or fulfillment is NULL in the view: it is in the side tables.
- **Field mapping: the 76 option rows are replaced by 137 generated rows** for the six tables, sides included. `validate_field_requirements.py` now holds them to the extract as it holds the equity rows (`check_family_field_mapping`, used for both): every field mapped, events exact, required exact. A row on another table that lists an option event, or a row that lists a retired event, is reported.
- **`guardrails/known_uncovered_events.csv`**: the five retired quote events stay listed, with no target table. `docs/event_coverage_status.md` says the same.
- **`test_retired_events.py`**: the option fact admits no retired quote code in any dialect. The notebook's own rule is still tested, as the notebook stands.
- **Ontology and diagrams regenerated or updated** for the new tables.

### Decisions made here

- **MOFA's side details are those of MOOF's sub-table.** Its rows say "Refer to Table 87: Options Fulfillment Side Details" (PDF p.257), and Table 87 follows the MOOF table. `OPTION_SIDE_DETAILS_BY_REFERENCE` records it and a test reads it from the PDF.
- **The view keeps its column names** (`event_dts`, `related_id`), so nothing that reads it by name breaks; only the values of `event_family` change.
- **History of the retired option quote events is not modelled.** No fact admits them. Before this change the table listed them but could not hold one.

### Not done

- **The option notebooks still write the tables as they were.** `dlt_fact_option_order_events.py` builds the columns of the table before this change and still routes the five quote codes; it does not match the rebuilt fact. `dlt_fact_option_executions.py` and `dlt_fact_option_allocations.py` load the superseded facts. Moving them is the next step.
- Nothing loads the new facts, the submission generator has no option source, and option order types are not translated.
- No migration for a deployed `fact_option_order_events`.
- Not run on Databricks, Hive or Fabric.

## [Unreleased] - Option Silver: an event model on the equity pattern

Step 6 of the CAT missing-events plan, on the owner's ask (2026-12-26). Against CAT IM Tech Specs v4.2.0r4, Section 5.1 (PDF pp.194-264).

### What was missing (each confirmed in the files and the PDF)

- **No extract of the option event tables.** The equity and multi-leg models are generated from an extract the validator holds to the PDF; the option model had none.
- **Option Silver could not hold an option event.** `link_option_event` and two satellites carried 18 event attributes and 14 order attributes for all 35 events of v4.1.0r15, five of which v4.2.0 retired. The 30 events of v4.2.0r4 have 726 table rows.
- **`hub_option_order` did not have the specification's key.** Its key was (orderID, orderKeyDate as a DATE, CATReporterIMID). The Order Key of 23 option order events is "orderKeyDate, CATReporterIMID, optionID, orderID", and orderKeyDate is a Timestamp.
- **A slip in the specification.** The Order Effective table (MOOE) gives its Order Key as "orderKeyDate, CATReporterIMID, symbol, orderID" (PDF p.264). Its field table has `optionID` and no `symbol`, like every other option event. [INFERRED] The key line is a slip; MOOE's orders are keyed on `optionID` with the rest.

### Added

- **`primary-sources/cat_im_option_field_requirements.csv`**: 726 rows for the 30 simple option events, read from the PDF by a new Section 5.1 scope of `guardrails/validate_field_requirements.py` and held to it row for row, last rows included. `cat_im_field_requirements_superseded.csv` grows from 174 to 275 rows: the 101 rows of the five retired option quote events, as v4.1.0r15 had them.
- **The option event model**, in four dialects (`ddl/option/07_option_events_silver_delta.sql`, `08_..._hive.sql`, `09_..._fabric_lakehouse.sql`, `10_..._fabric_warehouse.sql`), 14 tables, generated from the extract and the data types the PDF gives each field:

| Family | Events | Key | Tables |
|---|---|---|---|
| order | 24 | orderKeyDate, CATReporterIMID, optionID, orderID | `hub_option_order` (changed in place), `link_option_order_event`, `sat_option_order_event_state`, `link_option_order_rfq` |
| trade | 1 (MOOT) | tradeKeyDate, CATReporterIMID, optionID, tradeID | `hub_option_trade`, `link_option_trade_event`, `sat_option_trade_event_state`, `sat_option_trade_side` |
| fulfillment | 3 (MOOF, MOOFS, MOFA) | fillKeyDate, CATReporterIMID, optionID, fulfillmentID | `hub_option_fulfillment`, `link_option_fulfillment_event`, `sat_option_fulfillment_event_state`, `sat_option_fulfillment_side` |
| allocation | 2 (MOPA, MOAA) | allocationKeyDate, CATReporterIMID, optionID, allocationID | `hub_option_allocation`, `link_option_allocation_event`, `sat_option_allocation_event_state` |

  Each event link carries `firm_roe_id` and the reporter IMID with its key in `hub_cat_reporter`. Each event satellite has a column for every field of its family's event tables and no other CAT column, under the names the equity model gives the same fields, and points to `hub_option_instrument`. Aggregated orders are kept as reported, in a JSON column.

### Changed

- **`hub_option_order`, in place, in all four dialects.** `option_order_bk_optionID` is added, `option_order_bk_keyDate` is a timestamp, and the hub is no longer partitioned by the key date. **A deployed `hub_option_order` needs a migration**, which is not written here: the file creates the table and does not change one, and a new key means new hash keys in the hub and in every table that holds `option_order_hk`. No DROP or ALTER was written.
- **The four older option Silver tables are kept and marked superseded** in each dialect file: `link_option_event`, `link_option_child_order`, `sat_option_order_state`, `sat_option_event_state`. The notebooks still read them. They still list the five retired quote codes.
- **Ontology regenerated.** The three new hubs are listed with the hubs outside the core files, as the equity hubs are, and no concept is made of them (`EVENT_MODEL_SUFFIX` in `scripts/extract_model.py`). The `OptionOrder` concept gains the `optionID` key column; `ontology/constraints/hub_keys.csv` has the new key.

### Decisions made here

- **Column names follow the equity model**, not the older option tables: a CAT field has one name in Silver.
- **The retired quote events are not in the new model.** Their rows are in the superseded-requirements file; the superseded tables still admit them.
- **MOFA's side details use the sub-table of MOOF,** as MEFA's use MEOF's: its own table has `clientDetails` and `firmDetails` and no sub-table.

### Not done

- Nothing loads the new tables, and no Gold table, notebook or field-mapping row reads them: option Gold, the option field mapping, the notebooks and the generator's option source are later steps.
- The `OptionOrder` concept of the ontology still takes its attributes from `sat_option_order_state`, which is superseded. It moves when the notebooks do.
- No migration for a deployed `hub_option_order`.

## [Unreleased] - Submission generator: equity quotes

Step 5 of the CAT missing-events plan, on the owner's ask (2026-12-26). `ddl/gold/07_submission_generator.py`, against CAT IM Tech Specs v4.2.0r4, Section 4.10 (PDF pp.148-166).

### What was missing (each confirmed in the code and the PDF)

- **No source for equity quotes.** MENQ, MENQS, MERQ, MERQS, MEQR, MEQC, MEQM and MEQS could not be written. Every required field of the eight tables has a row of the field mapping.
- **`askAggregatedOrders` and `bidAggregatedOrders` would have gone out as text.** They are Aggregated Orders, an array of objects (Table 38, rows 30 and 31; Table 39, PDF pp.152-153).
- **Retired fields would have been written.** The field mapping still has rows for `RFQID`, `RFQFlag`, `bidRelativePrice`, `askRelativePrice`, `validUntilDuration` and `senderType`, because Gold keeps the columns for records of before 2026-12-07. "Retired Fields are grayed out and must remain blank" (PDF p.59).

### Added

- **Source `equity_quote_events`** (`fact_equity_quote_events`), in the same combined file. Every row is written: which quotes must be reported is settled before a quote is in Gold.
- **Aggregated orders of a quote as arrays,** with the same four elements as an order's.
- **Retired fields refused.** Which fields are retired, on which events, is read from `primary-sources/cat_im_field_requirements_superseded.csv` (the 20 `field_retired` rows), not typed. A record that holds one is refused and listed.
- **Quote rules,** each a refusal listed with the record, as in step 4:

| Rule | Events | Refused when |
|---|---|---|
| `errorROEID` (row 2 of each table) | all 8 | `actionType` RPR without it; NEW with it |
| Prices (pp.149-151, 155-156, 159, 161, 164-165; errors 2005, 2006, 2009, 2010, p.386) | MENQ, MERQ, MEQR, MEQM | `unpricedInd` false and neither `bidPrice` nor `askPrice` above 0; a price without its quantity, or a quantity without its price, on either side; a price above 0 whose quantity is 0; `unpricedInd` true and a price or a quantity above 0 |
| Request for a quote (p.161) | MEQR | With `quoteWantedInd`, no price is needed |
| Whose quote (p.151) | MENQ | No `representativeQuoteInd` and no `firmDesignatedID`; an FDID without `accountHolderType`; a `representativeQuoteInd` with an FDID, account holder type or `unsolicitedInd` |
| Orders represented (pp.152, 154) | MENQ, MENQS | A or C without ask orders, B or C without bid orders; MENQ with N or S and orders; MENQS with N or S |
| Route's quote ID (pp.156, 160) | MERQ, MEQR | `manualFlag` false without `routedQuoteID` / `receivedQuoteID` |
| Session (pp.157, 159) | MERQ, MERQS | `destinationType` D without `session` |
| Sender and receiver (error 2189, p.394) | MEQR | `senderIMID` equal to `receiverIMID` |
| Prior quote key (pp.164-165) | MEQM | `priorQuoteID` equal to `quoteID`; one of `priorQuoteID` and `priorQuoteKeyDate` without the other |

### Not checkable from one record, and not checked

Each needs another record, the quote's history, or a fact about the reporter or the venue. The record is written.

- `electronicTimestamp`: "Required when manualFlag is 'true' and the event is systematized."
- `seqNum`: required when two events share a timestamp under the onlyOneQuoteFlag method, or "for inter-dealer quotation systems only".
- `originatingIMID`: required where the linked event was reported under another CATReporterIMID.
- `quantity` of an aggregated order: "Required when a partial quantity of the order is being represented."
- `onlyOneQuoteFlag`: that a Quote Modified "must not be used" when the related New Quote had it true, and that a re-reported quote has another quoteID.
- The display-only clear: that an unpriced quote clearing a two-sided quotation has all four of bid and ask price and quantity at zero. An unpriced quote with blank prices and one with four zeros are both written.

### Decisions made here that the specification does not settle

- **An empty list of a quote's aggregated orders is no orders, and is left out of the record.** `[]` does not meet "Required when representativeQuoteInd is 'A'", and is not written where the field "Must be blank" (N or S). This is for `askAggregatedOrders` and `bidAggregatedOrders` only; an empty `aggregatedOrders` on an order event is still written as `[]`.
- **A quote that is not unpriced must have a price above 0 on at least one side,** even when both prices are given as 0. The field text speaks of the other price being "blank"; the owner's brief reads it as "needs a bid or ask price above 0".
- **A retired field is refused whatever the Event Date.** A record of before 2026-12-07 that holds one cannot be submitted with this module: the file is checked against the specification in force.

### Out of scope, raised

- **The same `errorROEID` rule is in every event table, not only the quotes'.** It is enforced here for the eight quote events only, as asked. For the other sources Gold has a CHECK for it; the generator does not check it.
- **Error 2189 also says "On Order Route or New Quote events, senderIMID must not equal destination."** MERQ has both fields and is not named. Not enforced.
- By the brief: which quotes are reportable, options, submission tracking, deletes.

## [Unreleased] - Submission generator: trades, fulfillments, nested details, required fields

Step 4 of the CAT missing-events plan, on the owner's ask (2026-12-26: "stop the run", not "hold records back"). `ddl/gold/07_submission_generator.py`, against CAT IM Tech Specs v4.2.0r4.

### What was missing (each confirmed in the code and the PDF)

- **No source for trades or fulfillments.** MEOT, MEOTS, MEOF, MEOFS and MEFA could not be written.
- **No nested details.** `buyDetails`, `sellDetails`, `clientDetails`, `firmDetails` and `legDetails` were never written, though `legDetails` is Required on 12 multi-leg events, `clientDetails` on MEOF and `firmDetails` on MEOFS. A multi-leg order went out without a field its event requires.
- **No check of required fields.** A column that was not in a row was skipped without a word; a NULL in a required column stopped the run at the first record, naming one field.
- **The field mapping and the specification agree.** For all 50 events of the five sources, every field of the specification's table has a mapping row and no mapping row is extra. The only required fields without a mapping row are the five detail fields.

### Added

- **Two sources:** `equity_trade_events` and `equity_fulfillment_events`, written in the same combined file as the others.
- **Nested details,** each an array of objects (PDF p.58), from the Gold tables that hold them: the sides of a trade from `fact_equity_trade_sides`, the sides of a fulfillment from `fact_equity_fulfillment_sides`, each an array of one object; the legs of a multi-leg order event from `fact_multileg_order_legs`, in `leg_seq` order. `collect_details_from_gold` reads the rows that belong to the events of one Event Date.
- **Required fields.** What an event requires is read at the start of a run from `primary-sources/cat_im_equity_field_requirements.csv` and `cat_im_multileg_field_requirements.csv` (Include Key R, at the top and inside the details). A record that lacks one stops the run: no file is written, and `IncompleteRecordsError` lists every such record once, with all its missing fields. A column that is not in the row, a NULL and an empty text all count as missing.
- **Side rules** (PDF pp.168-182, 375-376, 390-391), each a refusal:
  - `sideDetailsInd` BUY without `buyDetails` or with `sellDetails`, and SELL the other way round (errors 2108 and 2115);
  - `fulfillmentLinkType` on an MEOF or MEFA (Table 150): YS or FOR with `firmDetails`; Y without the `orderID` of the firm side. An MEFA may leave the firm details out, since its details are "Required if changed" (p.182);
  - `clientDetails` without `orderID` or `orderKeyDate`, or with `firmDesignatedID` or `accountHolderType` (errors 2121 to 2125);
  - a trade side or firm side with both `firmDesignatedID` and `orderID`; an `orderID` without its `orderKeyDate`; a `firmDesignatedID` without its `accountHolderType`;
  - two sets of details for one side; a detail field that is not a field of the event; a Trade Supplement with neither side.
- **One list.** A record with several faults is listed once with all of them, and faults of other kinds (a value that cannot be written, a reporter that is not an IMID) are in the same list, so one run shows everything that has to be put right. Order types are still listed first and on their own.

### The multi-leg supplement (MLOS)

A supplement holds additions only: "additional legs must be represented in a Multi-Leg Order Supplement event" (PDF p.313). Gold gives a supplement all the legs of its order, and Silver does not tie a leg to an event, so the additional legs cannot be told from the rest. **A supplement's legs are never written.**

- The supplement's own table says when it must have legs (Table 122, row 19, PDF p.316): legDetails "Must be populated when the aggregatedOrders and firmDesignatedID fields are blank and when the routeRejectedFlag is 'false'." Such a supplement is refused and listed: its legs are required and cannot be written. The Route Linkage Key fields do not change that.
- A supplement with aggregated orders or an FDID, or whose `routeRejectedFlag` is true, is written, without legs.
- A supplement that adds legs and something else is written without its legs; nothing in Gold tells it from one that adds no legs.

### MEMR

The Route Modified table of v4.2.0r4 writes `AffiliateFlag`, `IsoInd` and `DupROIDCond` (PDF p.100), and so does the extract; the field mapping writes them in lower camel case, as every other table does. The required-field check does not tell capitals apart, so MEMR is held to the three and they are written under the mapping's names.

### Decisions made here that the specification does not settle

- **sideDetailsInd NA does not require both sides on the Trade event.** A side with more than one order has its details in MEOTS events, so its absence from the MEOT is not a fault. BUY and SELL are held to the side they name.
- **An empty text is no value.** It is left out, and so counts as missing where the field is required.
- **Link types YP, YE and OME are not held to an order or an FDID on the firm side.** The specification says what they "must be used" for, and that YE fills "are required to contain the FDID"; which of the two a given record needs is not checked.

### Not done

- Whether an MEOF with link type YS has its MEOFS events, or an MEOT its supplements, is not checked: they can be in another run.
- Conditional fields (Include Key C) are checked only where listed above. "Required when ..." rules of the top-level fields are not.
- By the brief: quotes, options, tying legs to events in Silver, the order-type translation, submission tracking, deletes.

## [Unreleased] - Submission generator: JSON types, one file per reporter, limits, order types

Step 3 of the CAT missing-events plan, on the owner's ask (2026-12-25). `ddl/gold/07_submission_generator.py`, against CAT IM Tech Specs v4.2.0r4.

### What was wrong (each confirmed in the code and the PDF)

- **JSON types.** `timeInForce` and `handlingInstructions` are Name/Value Pairs, a JSON OBJECT (PDF pp.56-57); `atsOrderType` is an ARRAY (p.57); `aggregatedOrders` is an ARRAY of objects (pp.58-59); `errorROEID` is Unsigned, a NUMBER (for example Table 47, p.169; the record on p.323 has `"errorROEID":12345678`). All five went out as JSON strings.
- **File names.** Equity orders, equity allocations and multi-leg orders have one File Kind, so a file per source gave three files of one reporter and day the same name. "The base file name must be globally unique" (p.322).
- **File date.** The File Generation Date was the Event Date. It is "The date the file was generated or reported" (Table 126, p.321).
- **Reporters.** The reporter in the name came from the command line, whatever the records said. "All events within the file must be for the same CAT Reporter IMID" (p.325).
- **Record length.** Nothing checked it. "The total maximum length of a line is 8190 bytes" (p.322).
- **Real Quantity.** A value with more than six decimals stopped the file. The specification rounds and truncates it (p.54).
- **Order types.** Whatever Gold held in `order_type` was written. Only `CAB`, `LMT` and `MKT` are allowed (Appendix G, p.430).

### How Silver and Gold hold the Name/Value and Array fields (new: it was not defined)

`time_in_force`, `handling_instructions` and `ats_order_type` are STRING columns, and nothing said what the string is. It is now defined as **the specification's own CSV representation** (PDF pp.56-57), and the column comments of the equity and multi-leg Silver and Gold DDL say so:

| Field | Held as | Example | Written as |
|---|---|---|---|
| `timeInForce` | attributes separated by a pipe; a Boolean attribute is its Name, a Non-Boolean one is `Name=Value` | `DAY=20190528`, `IOC` | `{"DAY":20190528}`, `{"IOC":true}` |
| `handlingInstructions` | the same; several values of one Name separated by `@` | `AOK\|DISP=10.00\|DLVT=MM1@MM2` | `{"AOK":true,"DISP":10,"DLVT":["MM1","MM2"]}` |
| `atsOrderType` | elements separated by a pipe | `PEG\|midPEG` | `["PEG","midPEG"]` |
| `aggregatedOrders` | the JSON text of the array, in `aggregated_orders_json` (as before) | `[{"orderID":"O1","orderKeyDate":"20190419T000000"}]` | the array, with `quantity` a NUMBER |

That form is the specification's, holds every attribute, and needs no change of column type or migration. The Value of a Non-Boolean attribute is written in the JSON form of its data type, read from Appendix G (timeInForce p.438, handlingInstructions pp.424-425): a Date and a number as NUMBERs, a Timestamp as a string, `DLVT` as an array. `timeInForce` takes one attribute only (p.57).

### Changed

- **One combined file per CAT Reporter IMID.** `generate_order_event_files` writes the three Industry Member sources together, a file per reporter (the `cat_reporter_imid` of each record), split only where the next record would pass the size limit, with File Numbers rising from 000001. The limit is 100 GB uncompressed for SFTP (p.325), taken as 100 x 10^9 bytes.
- **The name carries the run date,** in Eastern Time, and a Group made of the time of the run to the microsecond (`R` and twelve digits). Two runs cannot give a file the same name, wherever they write; a name already in the output folder is never written over.
- **All or nothing.** Every record is checked before any file is written, and files are named only when all are complete.
- **Order types.** A record whose order type is not `CAB`, `LMT` or `MKT` stops the run with `OrderTypeError`, which lists every such record by source, reporter, firmROEID and type. No file is written.
- **Record length.** A record over 8,190 bytes, counting its new-line, stops the run with `RecordTooLongError`, listing every such record.
- **Real Quantity.** A positive value below 0.000001 is written as 0.000001; any other value is cut to six decimals, not rounded.
- **errorROEID** is read from Gold's text as the number it spells; text that is not digits is refused.
- **CLI.** A run writes all Industry Member sources by default; `--source` narrows it. `--reporter-crd` and `--file-number` are for `cais_submission` only. `generate_submission` (one file) is for CAIS only now and refuses an Industry Member source.
- `guardrails/validate_field_specifications.py`, **check 6**: reads the Non-Boolean attributes and their types, and the Allowed Values of orderType, from the pinned PDF and fails if the generator's tables differ.

### Decisions made here that the specification does not settle

- **An exact zero stays 0.** Read to the letter, zero is "less than or equal to 0.0000009" and would become 0.000001, so a `leavesQty` of 0 would say something was left. [INFERRED] The rule exists so that a quantity that exists is not written as none.
- **A value between 0.0000009 and 0.000001 is rounded up to 0.000001.** Read to the letter it would be truncated to 0. [INFERRED] Same reason.
- **The new-line counts toward the 8,190 bytes.** The specification does not say; counting it cannot make a line too long.
- **"100GB" is 100 x 10^9 bytes,** the smaller reading.
- **The File Generation Date is the run's date in Eastern Time.** The specification does not name a time zone for it.
- **`"quantity"` inside aggregatedOrders is a NUMBER.** The specification's example writes `"quantity" : "800"` in quotes; the sub-table gives it the type Real Quantity.

### Not done

- **The order-type translation is still applied nowhere.** See "Known open issues" in `CLAUDE.md` for what applying `ontology/mapping/order_type_translation.csv` would take.
- Boolean attribute Names are not checked against the Data Dictionary's list (about ninety for handlingInstructions): a misspelt one is written and CAT rejects it.
- By the brief: new event sources, nested trade, fulfillment and leg details, and the missing-required-field check (step 4).
- The option facts' `time_in_force` and `handling_instructions` comments were not changed; the generator has no option source.

## [Unreleased] - CAT IM Technical Specifications v4.2.0r4 pinned (was v4.1.0r15)

Step 2 of the CAT missing-events plan, on the owner's ask (2026-12-25).

### The specification

- **Pinned:** CAT Reporting Technical Specifications for Industry Members v4.2.0 r4, 10/21/2026, 458 pages, SHA-256 `5ad6ab910713d8e9ace6a2edd11b4c4058bce3fa2382bcaff6a5287e06c36b9e`. v4.1.0r15 stays pinned as `cat_im_spec_previous`: what v4.2.0 superseded is read from it.
- **Not committed.** The specifications are copyrighted (`primary-sources/SOURCES.md`). `guardrails/fetch_pinned_specs.py` downloads the PDF from `download_url` in `guardrails/spec_pins.json` and refuses a file with another hash. Both CI workflows run it before anything reads the PDF. The two PDFs committed earlier were left alone.

### What v4.2.0 changed (all read from the PDF)

- **Events: 99 to 88.** No field table any more for MONQ, MORQ, MOQR, MOQC, MOQM (simple option quotes) and MLNQ, MLRQ, MLQS, MLQR, MLQC, MLQM (multi-leg quotes). Revision history, PDF p.37: "Removal of 'Not Immediately Actionable' Electronic RFQ reporting requirements ... (Industry Test – November 23, 2026, Production – December 14, 2026)".
- **20 equity quote field positions retired**, which "must remain blank" (PDF p.59): RFQID on MENQ, MERQ, MEQR, MEQC, MEQM; validUntilDuration, bidRelativePrice, askRelativePrice on MENQ, MERQ, MEQR, MEQM; RFQFlag on MENQ, MEQR; senderType on MEQR.
- **Two Include Keys, C to R:** destination on MERQ (PDF p.156), senderIMID on MEQR (PDF p.160).
- **Nothing else** in the equity or multi-leg tables but section, table and page numbers: 1,016 of the 1,041 equity rows and all 553 remaining multi-leg rows differ only in those. The 30 remaining option events show no field or Include Key change (a one-off read; the option tables have no committed extract).
- **[INFERRED] A slip in the specification.** The Route Modified table (MEMR, PDF p.100) writes `AffiliateFlag`, `IsoInd`, `DupROIDCond`; v4.1.0r15 and every other table write `affiliateFlag`, `isoInd`, `dupROIDCond`. The extract keeps the PDF's spelling and `FIELD_NAME_ALIASES` maps it. Nothing was renamed.

### The date

Everything above takes effect from **2026-12-07**, compared with the CAT Event Date of a record.

- [VERIFIED] The specification's revision history (v4.2.0r4, PDF p.37) planned "Production – December 14, 2026".
- [VERIFIED] The release was deployed a week earlier. CAT's Monthly CAT Update newsletter of December 17, 2026 (p.4) says of the release that removes the RFQ requirements: "The release was deployed to the Production and Production Mirror environments on 12/7/2026." It is at https://www.catnmsplan.com/sites/default/files/2026-12/12.17.26-Monthly-CAT-Update-Newsletter-Final.pdf (SHA-256 `fe43bf6b…d8f0`, read 2026-12-25; not kept in the repository).
- The owner decided on 2026-12-25 to use the deployment date: it is the day from which CAT applies the change. The pull request first used December 14; with that date the model would have admitted one week of records CAT rejects. `guardrails/spec_pins.json` records both dates and both sources, and `validate_event_taxonomy.py` requires a source whenever the date in use is not the specification's.
- The newsletter lists the retired fields as "bidRelativePrice, askRelativePrice, RFQFlag and ValidUntilDuration". The specification's tables also retire RFQID and senderType; the model follows the tables.

[INFERRED] That the date governs the Event Date is this model's reading; the specification does not say which date of a record it is compared with.

### Changed

- `primary-sources/cat_im_event_types.csv`: still 99 rows, with a new column `retired_from` (`2026-12-07` on the 11). Sections of 9 active events renumbered.
- `primary-sources/cat_im_field_requirements_superseded.csv` (new, generated): the 174 rows of v4.1.0r15 that v4.2.0 superseded, as that version had them: 152 of the six retired multi-leg events, 20 retired fields, 2 changed Include Keys.
- `primary-sources/cat_im_equity_field_requirements.csv` (1,041 rows) and `cat_im_multileg_field_requirements.csv` (553 rows, was 705) regenerated from v4.2.0r4. The renumbering is in a commit of its own.
- **Gold, equity quotes** (`fact_equity_quote_events`, Delta, Fabric Lakehouse, Fabric Warehouse; Hive has no CHECKs): six rules `chk_fact_eqqe_ret_<column>` (the field must be NULL on the events that retired it, from the date) and two `chk_fact_eqqe_reqfrom_<column>` (`destination` on MERQ, `sender_imid` on MEQR, required from the date). No column was dropped or made NOT NULL. The same eight rules are expectations of `dlt_fact_equity_events.py`.
- **Gold, multi-leg quotes** (`fact_multileg_quote_events`): `chk_fact_mlqe_retired`, `event_date < 2026-12-07`, and the expectation `quote_events_retired` in `dlt_fact_multileg_events.py`.
- **Gold, option events** (`fact_option_order_events`, Delta and Fabric Warehouse): `chk_fact_option_event_retired` / `chk_fact_oe_retired`, and the expectation `quote_events_retired` in `dlt_fact_option_order_events.py`: none of the five option quote codes from the date.
- `dim_event_type`: new column `retired_from` (DDL and notebook); 99 rows, 88 reportable. A retired event is recorded against v4.1.0r15, the version that last defined it. Surrogate keys did not move.
- `ddl/gold/06_cat_field_mapping.csv`: `required` is now Y on the `sender_imid` and `destination` rows of the equity quote fact.
- Version constants: `README.md`, `dlt_ref_cat_taxonomy.py`, `dlt_dim_event_type.py`, `07_submission_generator.py`.
- `ontology/mapping/cat_spec_quotes.csv`: six of the nine quoted passages are on another page of v4.2.0r4; the words are unchanged. Ontology outputs regenerated.
- `guardrails/known_uncovered_events.csv`: the five option quote codes, never mapped, are noted as retired. The allowlist was not widened.

### Validators

- `validate_event_taxonomy.py` read event codes from anywhere in the PDF, so it counted the 11 retired codes, which v4.2.0r4 still names in its revision history. It now reads them from the headings of the event field tables, checks the active count against the pin, requires a retired event to have no table and a date, and requires the words that give the date to be on the page the pin cites.
- `validate_field_requirements.py` rebuilds the superseded rows from the two PDFs and compares them with the committed file; it fails on a renamed, moved or added field instead of guessing. The mapping checks run on the pinned rows together with the superseded ones.
- `validate_field_specifications.py`, check 5: a field with no data type in the pinned version (retired everywhere, as `validUntilDuration` now is) takes its type from the previous version.

### Not done, by the brief

Quantity rounding, JSON types, file naming, order types, new generator sources.

### Open

See "Known open issues" in `CLAUDE.md`: the Event Date assumption, the MEMR spelling, Silver not enforcing the date, the RFQ link on new equity quotes, the option events' one-off comparison, and CI's dependence on catnmsplan.com.

## [Unreleased] - Two equity event tables were read short: MEOM and MEOE

Pull request 1 of the CAT missing-events plan, on the owner's ask (2026-12-25). Still on CAT IM Tech Specs v4.1.0r15.

### What was wrong

`primary-sources/cat_im_equity_field_requirements.csv`, which everything about the equity events is generated from, lacked 20 rows:

- **Order Modified (MEOM), rows 51 to 54** (PDF p.137): `nbboSource` (A), `nbboTimestamp` (A), `netPrice` (C), `BFMMFlag` (C).
- **Order Effective (MEOE), rows 18 to 33** (PDF pp.196-197): `quantity` (C), `minQty` (C), `orderType` (R), `seqNum` (A), `atsDisplayInd` (A), `displayPrice` (C), `workingPrice` (C), `displayQty` (C), `nbbPrice`, `nbbQty`, `nboPrice`, `nboQty`, `nbboSource`, `nbboTimestamp` (all A), `triggerPrice` (C), `netPrice` (C).

So the model did not know that an Order Effective event must carry an `orderType`, and had no `triggerPrice` on the equity side at all.

### Why

Two faults in the reader of the specification's tables, `guardrails/validate_field_requirements.py`:

- **A page whose text is not in reading order.** On PDF p.137 the MEOM table ends at the top of the page and the next table (MEOMS) begins below it, but the text of the page gives the caption and first rows of MEOMS first and the last rows of MEOM after. The reader had moved on to MEOMS and ignored rows it was not expecting.
- **Pages left unread.** The reader took the pages from the first caption to one page after the last caption. The last equity table, MEOE, is captioned on p.194 and ends on p.197.

### Why nothing caught it

The validator compared the CSV with what the reader read, so both were short by the same rows and agreed. A test named "no equity table is cut short" looked for a next row in the same pages and between the same captions as the reader, so it was blind where the reader was. That test is removed.

### Fixed

- **The reader.** It follows the event name the specification prints over the column headings at the start of a table and on every page the table runs on to ("Order Modified (Cancel/Replace) (MEOM) Seq # Field Name ..."). Rows under that name belong to that table, whatever table was being read, and each table keeps its own place in its numbering. The pages read end where a table of the family last stands under its headings.
- **The extract.** Regenerated from the pinned PDF: 1,041 rows (1,021 before). Only the 20 rows above were added; no other row changed. The multi-leg extract is unchanged at 705 rows.

### A second read, so it cannot recur silently

- `last_rows_by_headings` reads where every event table ends in a way that shares only the list of data types with the reader. It takes every page of the PDF by itself, with no memory of the page before, finds each event's name over the column headings, and notes the highest row number under it.
- `check_last_rows` fails the validator, before anything is written or compared, if the reader did not reach that row for any of its events.
- On the pinned PDF it finds 99 event tables (39 equity, 35 option, 25 multi-leg) and agrees with both extracts on the last row of all 64 of theirs. Against the extract as it was, it reports exactly MEOM (row 50 of 54) and MEOE (row 17 of 33).
- Its limit: it checks the end of each table. That no row is missing in the middle is the reader's own numbering check. The 35 simple-option tables have no extract, so they are found but not compared.

### Carried through

- **Silver.** `trigger_price` on `sat_equity_order_event_state`, in the four dialect files.
- **Gold.** `trigger_price` on `fact_equity_order_events` (91 columns), in the four dialect files. The rule that an event must carry `order_type` now names MEOE.
- **Field mapping.** A row for `triggerPrice`, and the event lists of 16 existing rows of `fact_equity_order_events` now name MEOM or MEOE where the tables carry the field: 213 equity rows, 390 in all.
- **Pipeline.** `dlt_fact_equity_events.py` reads and writes `trigger_price` and stops on an Order Effective event without an `order_type`.
- The submission generator already knew `triggerPrice` as a Price.

### Order types: checked, not confirmed

The specification allows `CAB`, `LMT` and `MKT` for `orderType` (Appendix G, PDF p.471). Whether order events hold those values could not be confirmed:

- Nothing holds `order_type` to them on the equity, option or multi-leg tables: no `CHECK`, no pipeline rule.
- Nothing loads Silver, so there is no order event to look at.
- The translation from the firm's 25 order types (`ontology/mapping/order_type_translation.csv`) is read only by the script that reports on it. It is applied nowhere.

A firm's own order type would therefore pass through to Gold and to a submission file unchanged. Not changed here: this item was a check.

### Verification

- `guardrails/test_validate_field_requirements.py`: 40 tests (33 before; one removed, eight added). They include a page built in the order p.137 gives its text, and the extract as it was, which must be reported.
- With either reader fault put back, the validator fails on the second read and two tests fail.
- `dlt-pipelines/tests/test_equity_pipeline.py`: three more tests, on `trigger_price` in every dialect, the mapping's event lists, and an Order Effective event without its order type.
- Local PySpark 4.3.0 with a stand-in for `dlt`. Not run on Databricks.

## [Unreleased] - Submission generator: timestamps, numbers and dates in the specification's form

On the owner's ask (2026-12-24).

### The rule

CAT IM Tech Specs v4.1.0r15, data type Timestamp (PDF p.54): "Timestamps formatted as a STRING have a maximum length of 25 and are formatted as 'YYYYMMDD HHMMSS.CCCNNNNNN' with the Date and Time portions, separated by a space ... or the letter T ... All timestamps submitted in STRING format must be in Eastern Time (ET)." CAIS Tech Specs v2.2.0r4 (PDF p.36) has the same STRING form, also in Eastern Time. The CAT IM specification also allows an unsigned NUMBER of nanoseconds since 1970 in UTC; it is not used.

### Fixed

- `07_submission_generator.py` writes a timestamp as `YYYYMMDDTHHMMSS.CCCNNNNNN` in Eastern Time: the letter T, nine fractional digits, 25 characters. It wrote ISO 8601 with a UTC offset, such as `2026-03-06T15:00:00.000000+00:00`.
- **Where the conversion happens.** A Gold TIMESTAMP is an instant. Collected to Python it becomes a datetime with no time zone, in the time zone of the driver's operating system, and the generator took such a value as UTC. That was right only on a machine set to UTC. `collect_cat_rows` now has Spark write each TIMESTAMP column as the string, with the session's time zone set to `America/New_York` for the read and put back after it.
- **A datetime given to the module directly** must carry its time zone. One that does not is refused with an error: it could be Eastern Time, UTC or a machine's own zone, and any of those would be a guess.

### Daylight saving

- The conversion is from the instant, so it follows the change of clocks: 06:59:59.999999 UTC on 8 March 2026 is `20260308T015959.999999000` and the next microsecond is `20260308T030000.000000000`.
- In the hour that repeats when the clocks go back, two moments an hour apart are written as the same string: 05:30 and 06:30 UTC on 1 November 2026 are both `20261101T013000.000000000`. The STRING form has no way to tell them apart. A test records this.

### Digits finer than a microsecond

- The last three fractional digits are always `000`. A Gold TIMESTAMP holds microseconds, so anything finer is lost in Silver and Gold, before the generator. The specification's own example `20170107T213000.123456789` comes out as `20170107T213000.123456000`.

### Open, for the owner

- Keeping nanoseconds needs another column type or a nanosecond column in Silver and Gold.
- Whether to use the NUMBER form for Industry Member files, which would not be ambiguous in the repeated hour. CAIS has the STRING form only.
- Whether a fraction of six digits would be accepted. The specification's examples show nine, three and none; nine are written.
- That a Gold instant is the right moment depends on how a Silver loader reads the reported value. Nothing loads Silver.

### Numbers and dates (added to the same change on the owner's ask)

CAT IM Tech Specs v4.1.0r15, Section 2.5.1, Table 3 (PDF pp.52-54). Each of these is a JSON NUMBER: Numeric ("Values must represent the exact value"; "must always include a digit in the portion before the decimal"; one with no digits after the point "should not include a decimal"), Price (Numeric (10,8)), Real Quantity (Numeric (12,6), "should not have trailing zeros", "must not be a negative value"), Whole Quantity (Numeric (12,0), not negative), Unsigned, and Date ("An 8-digit integer representing the date in YYYYMMDD"). "Records and values that fail validation will be rejected."

- **Before.** A price was written as `"101.250000000000000000"` and a date as `"2026-03-06"`: text, with the eighteen decimal places Gold holds.
- **Now.** `101.25` and `20260306`: numbers. A record is written by `encode_record`, which puts each number in as its exact digits.
- **Exact.** No value goes through a float, and none is rounded. `9999999999.99999999`, the largest Price, is not a floating-point number; it is written digit for digit.
- **Zeros.** The zeros Gold pads a `DECIMAL(38, 18)` with are left off, which changes no value. Real Quantity asks for that, and a Whole Quantity must have no decimal point at all, so `100.000000000000000000` is written `100`.
- **Refused, not fitted.** A value with more digits than its type allows before or after the point, a negative quantity, a fraction in a Whole Quantity, a float, or text where a number belongs stops the file with an error that names the field.
- **By field.** The generator knows each field's CAT type from `CAT_NUMBER_FIELDS` (22 fields: 9 Price, 7 Whole Quantity, 4 Real Quantity, 2 Unsigned) and `CAT_DATE_FIELDS` (`settlementDate`, `tradeDate`). A Decimal, float or date in a field it has no type for is refused, not written as text.
- **Guard.** Check 5 of `guardrails/validate_field_specifications.py` reads each field's type from the pinned PDF and fails if the generator's tables disagree, or miss a field the mapping gives a numeric or date type.

### validUntilDuration: Real Quantity (decided by the owner)

- The field is written as a Real Quantity in every event.
- The specification shows it as Real Quantity in the Data Dictionary and in eleven event tables, and as Numeric (4,6) in Table 134, the Multi-Leg Quote Received event (MLQR, PDF p.346). Its revision history for 4.1.0 r2 (PDF p.30) says: "Changed the validUntilDuration field from Numeric (4, 6) to Real Quantity data type and clarified the description on applicable events and in Appendix G: Data Dictionary".
- That Table 134 was missed in that change is an inference, not something the specification states. The owner decided on 2026-12-24.
- The guard does not simply ignore the table. `CAT_SUPERSEDED_NUMBER_TYPES` names the old type and quotes the revision history, and check 5 allows the old type only while the pinned PDF contains those words and still shows the old type somewhere. Invented words, or an old type no table shows, fail the check.
- The first version of this change held the field back and refused a value for it. The way of holding a field back is kept, with no field in it.

### Option clearing firm and correspondent CRD: numbers (on the owner's ask)

- `clearingFirm` and `correspondentCRD` are Unsigned on the option events as on the equity ones (Section 5.1.11, PDF p.269; Section 5.1.13, PDF pp.278 and 280).
- **DDL.** `clearing_firm` is `BIGINT` in `sat_option_event_state` and `fact_option_executions`, in all six option DDL files: eight columns, six that were `STRING` and two that were `VARCHAR(16)`. Equity already had `BIGINT`.
- **Field mapping.** The rows of `fact_option_executions.clearing_firm` and `fact_option_allocations.correspondent_crd` said `STRING`, length 16. Both say `BIGINT`. The `correspondent_crd` column was already `BIGINT`, so that row was simply wrong.
- **Not done.** A deployed table keeps its text column until someone migrates it: the DDL only creates tables that do not exist. Nothing here casts or changes a stored value.
- **Leading zeros.** A text value such as `0123` read as a number is 123. That is the value the specification's Unsigned can hold, since a JSON number cannot begin with a zero. Nothing loads option Silver, so no such value is known to exist; if a firm's clearing numbers are kept with leading zeros anywhere, they are lost on the way in, and the loader should say so.
- The generator has no source for either option fact, so no file changes.

### CAIS

- The CAIS specification (v2.2.0r4, Table 3, PDF pp.35-36) has Date as a NUMBER and an Unsigned with a smaller range, to 9,223,372,036,854,775,807. It has no Price or quantity type. The generator maps two CAIS fields, both text, and its CAIS source has no mapping rows, so it writes no CAIS number or date. Nothing was applied to CAIS.

### Verification

- New `dlt-pipelines/tests/test_submission_generator.py`, 15 tests. The reference is the one moment the specification gives in both forms: `20170107T213000.123456789` and `1483842600123456789`. Also: summer time; both sides of the clocks going forward; the repeated hour; the same string in four session time zones; a missing timestamp left missing; the session's time zone put back, also when the read fails; Spark and Python agreeing; a written file read back.
- With the session's time zone left as it was, five tests fail; with datetimes written in UTC, five tests fail.
- Numbers and dates: 37 more tests in the same file (52 in all) and 6 more in `guardrails/test_validate_field_specifications.py` (19 in all), counting those of the two decisions above. The limits of each type, taken from the specification's own range for Price; values a Gold `DECIMAL(38, 18)` holds; values a float cannot hold; each kind of value that is refused; a file written from Spark and read back as text. With the padding zeros kept, 8 tests fail; with a long fraction cut instead of refused, 4; with the number written through a float, 14.
- Local PySpark 4.3.0. The generator has never been run against Databricks, and nothing has been submitted to CAT with it.

## [Unreleased] - One File Kind for Industry Member files: OrderEvents

On the owner's ask (2026-12-24), after the equity data checks found the disagreement.

### The rule

CAT IM Tech Specs v4.1.0r15, Section 6.1.1, Table 143 (PDF p.359): "File Kind Alphanumeric (20) Set to 'OrderEvents'. Case sensitive." Section 6.1 on the Schema Version (PDF p.364): "The events within this Technical Specifications are assigned to File Kind 'OrderEvents'." Every Industry Member file and event has that one kind. The repository also used `OptionEvents`, `Allocations` and `QuoteEvents`, which the specification does not have.

### Fixed

- **Seed.** `dlt_dim_event_type.py` gives all 99 events `OrderEvents`. It gave `OptionEvents` to the 35 option and 25 multi-leg codes. Its rule on `submission_file_type` allows `OrderEvents` and `CAIS`. Options and multi-leg events are still told apart by `is_options` and `is_multileg`.
- **Field mapping.** 40 rows of `06_cat_field_mapping.csv` changed from `Allocations` to `OrderEvents`: 26 of `fact_equity_allocation_events` and 14 of `fact_option_allocations`. Only that column changed.
- **Submission generator.** `07_submission_generator.py`:
  - An Industry Member file is named as Table 143 gives it: `<Submitter>_<IMID>_<date>_[<Group>_]OrderEvents_<File Number>.json.bz2`. The name had no File Kind, a four-digit File Number where the table says "6-digits long, left-padded with zeros", and a Group that was always written though it is optional.
  - `--source` replaces `--file-type`. It names the Gold table the records come from (`equity_order_events`, `equity_allocation_events`, `multileg_order_events`, `cais_submission`); the File Kind follows from it. Three sources share one kind, so the kind can no longer pick the table.
  - Field-mapping rows are chosen by table. They were chosen by file kind, which now would apply one table's rows to another's events.
- **Column comments** on `submission_file_type` in `01_dim_tables.sql` and `03_operational_tables.sql` list `OrderEvents | CAIS`.

### Guard

- Check 4 of `guardrails/validate_field_specifications.py`, which CI runs. It reads the File Kind from the pinned PDF and fails if the field mapping, the seed, the generator or a `submission_file_type` comment uses another for Industry Member data, or if a `CAIS` label is on a table that is not a CAIS table. On the files as they were it reports 47 errors.
- New `guardrails/test_validate_field_specifications.py`, 13 tests: the kind read from the PDF; each check on the old form of what it guards; the generator's file names, including the specification's own example; mapping rows chosen by table; one allocation written to a file.

### Left as it was

- **CAIS.** The `CAIS` label, the two CAIS mapping rows and the name of a CAIS file are unchanged. The file name was not checked against the CAIS specification.

### Open, not done

- The generator has no source for the equity quote, trade and fulfillment facts, the three option facts or the multi-leg quote fact, and does not write side details or legs. Those events cannot be submitted with it. None was added.
- Whether one `OrderEvents` file should carry several tables' events or one file per source, as now.
- Other parts of the generator that were not looked at and probably disagree with Section 6: `--reporter-crd` for the CAT Reporter IMID, the File Generation Date set to the event date, timestamps written in ISO 8601 where the specification wants `YYYYMMDD HHMMSS.CCCNNNNNN` in Eastern Time, and no sending.
- `dim_event_type.submission_file_type` is now one value for all 99 rows, so `v_cat_daily_submission_status` no longer splits Industry Member errors by it.
- A deployed `dim_event_type` keeps the old values until it is reseeded.

### Verification

- The generator has never been run against Databricks, and nothing has been submitted to CAT with it. Its tests run on rows built in the test.

## [Unreleased] - Equity facts: the three data checks the generic facts had

On the owner's ask (2026-12-24). The tests removed with the generic facts checked three things that nothing checked for the equity facts as loaded.

### Added

- `dlt-pipelines/tests/test_fact_quality_gates.py`, 17 tests on the equity facts in the Gold database:
  - **Event date.** `event_date` is the date of `event_timestamp`, for the five event facts. "Event Date must represent the date portion of the eventTimestamp reported in the record" (CAT IM Tech Specs v4.1.0r15, Section 2.3.3), and timestamps in string form "must be in Eastern Time". Gold holds the timestamp as an instant, so the date is taken in Eastern Time, the same in any session time zone.
  - **File kind.** Every event of the five event facts is one `dim_event_type` gives the file kind `OrderEvents`. "The events within this Technical Specifications are assigned to File Kind 'OrderEvents'" (Section 6.1).
  - **Column order.** Each of the seven tables has the DDL's columns in the DDL's order.
- `dlt-pipelines/tests/test_equity_pipeline.py`, 16 tests that run the same checks where they are known to bite: over the loaded scenario; over an event at 23:30 Eastern, whose UTC date is the next day, in three session time zones; over an option event and a code that is not an event; and against the event types as `dlt_dim_event_type.py` seeds them.

### Found, not fixed

- **File kinds that the specification does not have.** It assigns every Industry Member event to `OrderEvents`. The repository also uses `OptionEvents` (the seed of the 35 option and 25 multi-leg codes; a file type of the submission generator), `Allocations` (40 rows of the field mapping, for the equity and option allocation facts; a file type of the generator) and `QuoteEvents` (a column comment). The 39 equity codes are seeded `OrderEvents`, so the new check passes. I did not look for another CAT document that allows other file kinds.
- **Event Date of a UTC timestamp.** A timestamp may be submitted as nanoseconds since 1970 in UTC. The specification does not say which date is the "date portion" of that form. The check uses Eastern Time for both.
- **Nothing in the pipeline enforces the event date.** The notebook takes `event_date` and `event_timestamp` from the Silver link as given. The check is a test of loaded data, not a rule that stops a load.

### Corrected

- The entry on the retirement said the equity tests checked the notebook's column list against the DDL and not a loaded table. `test_run_produces_the_ddl_columns` already checked the tables the pipeline produces. What is new here is the check of a table in the Gold database.

### Verification

- With the date taken in the session time zone, one test fails; with an unknown event code accepted, one test fails.
- Local PySpark 4.3.0 with a stand-in for `dlt`. The Gold-database tests run on empty tables locally, so they show the checks run and the tables match the DDL; they test data only on a workspace. Not run on Databricks or Fabric.

## [Unreleased] - The three generic event facts retired

Step 3 of option A (chosen by the owner on 2026-12-24), on the owner's ask. The equity facts under `ddl/equity` replaced them: the keys came in step 1, the consumption views moved in step 2, and nothing else read them.

### Removed

- Tables `fact_cat_order_events` (49 columns), `fact_cat_allocations` (33) and `fact_cat_quotes` (32) from `ddl/gold/02_fact_tables.sql`, and their T-SQL forms from `ddl/gold/08_fabric_warehouse_variant.sql`. `fact_cat_customer_records` stays in both.
- Notebooks `dlt-pipelines/fact_pipelines/dlt_fact_cat_order_events.py` (385 lines), `dlt_fact_cat_allocations.py` (323) and `dlt_fact_cat_quotes.py` (326), and their three entries in `dlt-pipelines/config/pipeline_config.json`.
- `dlt-pipelines/tests/test_repair_matching.py` (14 tests). It tested `with_superseded_originals` and `with_resolved_deletes`, which were in those notebooks only. The equity pipeline's repair and delete handling is tested in `test_equity_pipeline.py`.
- From `test_fact_quality_gates.py`: the tests of the three facts (event date and timestamp populated; event date equals the date of the timestamp; file type per fact; `action_type` values; `error_roe_id` against `action_type`; column order against the DDL). The tests of `fact_cat_customer_records` stay.
- From `test_referential_integrity.py`: the counterparty-key test and the allocation-to-order test, which have nothing to read on the equity facts.
- From `diagrams/mermaid/gold_star_schema_er.mmd`: the three classes and their 21 relationships. From `dv2_pit_bridge_er.mmd`: the note that a bridge feeds `fact_cat_order_events`.

### Changed

- `test_referential_integrity.py` reads the five equity event facts: every key resolves to a dimension row effective on the event date; `firm_roe_id` is well formed, and unique per Event Date and CAT Reporter IMID across all five; every event names a known reporter; the reporting firm is the firm of the reporter.
- `test_surrogate_keys.py`: the row-key tests read the equity notebook's own key (`row_key`, `event_key`) in place of the retired notebooks' `with_fact_key`: deterministic, independent of the session time zone, different for each part, no collision in a million records, and no key when a part is missing. The Gold check reads the five equity event facts.
- `ddl/gold/05_etl_silver_to_gold.md` Section 3 describes how the equity facts are loaded. The three 15-minute jobs in its schedule are gone; no cadence is set for the equity notebook.
- `dlt-pipelines/README.md`, `MANIFEST.md` (8 fact pipelines), the header of `ddl/gold/01_dim_tables.sql`, one example in `scripts/test_extract_model.py`, `CLAUDE.md`, and the regenerated ontology outputs.

### Behaviour the removed tests covered that nothing covers for the equity facts

- The event date equals the date of the event timestamp.
- A fact holds only events of its own submission file type.
- A loaded table's columns are in the DDL's order. The equity tests check the notebook's column list against the DDL, not a loaded table.
- A counterparty resolves to `dim_party`: no fact carries a counterparty key now. The equity trade fact holds the CAT `counterparty` field as reported.
- An allocation traces to an order: equity allocations carry no order key (MEPA, MEAA).
- The retired pipelines were incremental (`dlt.apply_changes` on a stream). The equity notebook rebuilds its tables on each run.

### Left in, for the owner to decide

- `sat_quote_details` and `sat_allocation_details` in `ddl/dv2` (three dialect files). Only the retired notebooks read them. Removing them was not part of what was agreed.
- `docs/ROOT_CAUSE_AUDIT.md` cites a line of a retired notebook. It is a dated audit record and is left as written.
- The mapping report's reason for not tying CAT fields to the ontology. It listed seven Silver tables that the Gold pipelines read and no DDL defines. Four were read by the retired notebooks and are gone from the list. The three left, `hub_equity_`, `link_equity_` and `sat_equity_`, are not tables: `scripts/build_mappings.py` reads the equity notebook's f-strings and keeps the text before the brace. Every table they stand for is defined in `ddl/equity`. The script is unchanged; `scripts/test_build_mappings.py` no longer names a retired table as its example.
- A deployed workspace keeps the three tables until someone drops them. Nothing in this change drops a table.

### Verification

- All nine validators pass. The field mapping and the submission generator did not reference the three facts and are unchanged.
- `dlt-pipelines/tests` on local PySpark 4.3.0, with empty Gold tables that now include the equity facts: 466 of 467 (493 before; the difference is the tests removed, less the ones added by repointing). The one failure, `test_dim_event_type_seed_99_rows`, is the existing check on an empty `dim_event_type`. The three edited test files: 132 of 132.
- Ontology: three generated outputs were regenerated. The taxonomy loses the three per-column collections of the retired facts' `action_type` (69 to 66 collections); its 30 schemes and 3,905 concepts are unchanged.
- Spark SQL parser: `02_fact_tables.sql` parses (one statement). The Fabric Warehouse file was not parsed.
- Not run on Databricks or Fabric.

## [Unreleased] - Consumption views rebuilt on the equity facts

Step 2 of retiring the three generic event facts (option A, chosen by the owner on 2026-12-24).

### Changed

- `v_cat_order_reconstruction` and `v_cat_best_execution_audit` in `ddl/gold/04_consumption_views.sql` read the equity facts. They read `fact_cat_order_events` before. `v_cat_daily_submission_status` is unchanged.
- `v_cat_order_reconstruction` is the timeline of an equity order: its order events, the executions that name it and the fulfillments that name it. An order is its Order Key (orderKeyDate, CATReporterIMID, symbol, orderID); the old view grouped by orderID alone, which does not identify an order.
- `v_cat_best_execution_audit` has one row for each side of each trade (MEOT), counting the sides its Trade Supplements (MEOTS) add, and one row for a trade with no side details. It gives the trade's own National Best Bid and Offer fields, which the old view did not have.

### How executions reach orders

- A trade names the order on each side in its Trade Side Details (CAT IM Tech Specs v4.1.0r15, Tables 49 and 51), by orderKeyDate and orderID.
- The order is under the trade's CAT Reporter IMID unless the side gives an originatingIMID, which "must be provided to support linkage to an event that was reported with a different CATReporterIMID".
- A side that gives a firmDesignatedID names no order ("When firmDesignatedID is populated, orderID must be blank") and is in no order's timeline. It is on the audit view.
- A Trade Supplement carries no price. Its sides take the price of the trade with the same Trade Key.
- The quantity is the side's own on a supplement ("the execution quantity associated with this orderID") and the trade's on the trade, whose side details carry none.

### Scope: what the views no longer return

- The views are equity only. `fact_cat_order_events` admitted any event code, so by design it could hold option (`MO*`, 35 codes) and multi-leg (`ML*`, 25 codes) events. No view covers those now.
- In practice no row is lost. The generic order pipeline reads Silver tables that no DDL in the repository defines. And the old audit view filtered `event_phase = 'Execution'` while `dim_event_type` is seeded from the pinned event list with `EXECUTION`, so it matched nothing.
- Allocations (MEPA, MEAA) carry no order key. The old view's header listed them in an order's lifecycle; they are not in the timeline.

### Left out because nothing settles them

- The order's limit price and a price improvement on the audit view. An order's price can be set by its new-order or order-accepted event and restated by a modification; which holds the price in force at the execution is not decided.
- A cumulative filled quantity. It is not a CAT field, and how a cancelled trade counts is not decided.
- `iso_flag`, `short_sale_exempt_flag`, `currency_code`, `event_nanos`, `original_event_ref` and `correction_reason`: not CAT equity fields in that form. `action_type` and `error_roe_id` are given in place of the last two.
- `routed_to_venue_mic` and `routed_to_firm_imid`: the route's `destination` and `destinationType` are given as reported. CAT's exchange identifiers are not MICs.

### Not done

- The three generic facts and their pipelines are unchanged. Nothing but their own pipelines and tests reads them now.

### Verification

- New `dlt-pipelines/tests/test_consumption_views.py`, 8 tests: both views are created over tables built from the DDL and read over a scenario. Three orders that share an orderID keep separate timelines; a timeline holds order events, an execution and a fulfillment in order; a supplement's side takes the trade's price, its own quantity and the order of its originatingIMID; a side with a firmDesignatedID is in no timeline; no event is lost or doubled; the audit has a row per side and one for a trade with none.
- With the order grouped by orderID alone one test fails, with the originatingIMID ignored two, and with sides joined only to their own event three.
- Spark SQL parser: the file's three statements parse. Not run on Databricks or Fabric.

## [Unreleased] - Equity facts: instrument, venue, account, desk and trader keys

Step 1 of retiring the three generic event facts (option A, chosen by the owner on 2026-12-24): give the equity facts the dimension keys the two consumption views need, then rebuild the views, then retire.

### Added

- Gold: `venue_sk`, `account_sk`, `desk_sk` and `trader_sk` on the five equity event facts, beside `instrument_sk`, in the four dialect files. All five are nullable, with foreign keys to their dimensions.
- Silver: `instrument_hk`, `venue_hk`, `account_hk`, `desk_hk` and `trader_hk` on the five `sat_equity_<family>_event_state` satellites, in the four dialect files, nullable, with foreign keys to `hub_instrument`, `hub_venue`, `hub_account`, `hub_desk` and `hub_trader`.
- Pipeline: `dlt_fact_equity_events.py` resolves each reference to its dimension row by the hub's hash key (`dv2_source_hk`), in the version effective on the event date. `instrument_sk` was always NULL before.

### How it decides

- The references are on the satellite, one set per version of an event. A correction can restate the field a reference comes from, such as the destination of a route, and the version Gold holds must carry its own. Multi-leg Silver keeps `venue_hk` on the event link; this differs on purpose.
- A reference Silver has not resolved, one with no dimension row, and one whose row is not effective on the event date all leave the key empty. The event is loaded all the same.
- A dimension with several versions of one hub key never multiplies an event: the event date selects one.

### Not decided, not done

- No rule says how a Silver loader fills the references, and nothing loads Silver. The specification gives a `symbol` on all 39 equity events, a `firmDesignatedID` on 8, a `destination` and `destinationType` on the 8 route events and a `marketCenterID` on MEOT. `dim_venue` is keyed by MIC and CAT's exchange identifiers are not MICs.
- The equity events carry no desk or trader identifier: `deptType` and `receivingDeskType` are categories and `deskOrderID` identifies an order. `desk_hk` and `trader_hk` are the firm's own attribution and are documented as not CAT fields.
- The two consumption views still read `fact_cat_order_events`. The three generic facts and their pipelines are unchanged.
- The field mapping is unchanged (212 generated rows): the new columns are keys, not CAT fields.

### Verification

- `test_equity_pipeline.py`, 54 tests, three new: every reference resolved and none that was not; a route corrected to another venue, where the fact holds the correction's venue in the version of the event date; a reference with no dimension row and one no longer valid, which leave empty keys on a loaded event; a trade; no event multiplied or dropped; the columns optional in Gold and Silver for all five families. With the event-date condition removed four tests fail, and with the join made inner twelve.
- `test_equity_silver.py` now expects the five core hubs among the tables the equity Silver refers to, and checks they are in the core Silver DDL.
- Spark SQL parser: the six Delta, Hive and Fabric Lakehouse files of `ddl/equity` parse with no statement rejected (19 Silver and 7 Gold each). The two Fabric Warehouse files were not parsed.
- Local PySpark 4.3.0 with a stand-in for `dlt`. Not run on Databricks.

## [Unreleased] - Submission deadlines in the generator corrected to the specification

### Fixed

- `ddl/gold/07_submission_generator.py`: the deadline for `OrderEvents` and `OptionEvents` was `06:00` ET, in the module docstring, a comment and `SUBMISSION_DEADLINES_BY_FILE_TYPE`. CAT IM Technical Specifications v4.1.0r15, Section 6.4.1 (PDF pp.369-370): "All Reportable Events for a Trading Day are required to be reported to CAT by 8:00 AM ET on the next Trading Day." It is now `08:00`, which is what `dim_date.cat_submission_deadline_timestamp` and `cat_submission_batch.submission_deadline` already say. The value is written to each file's metadata as `deadline_et`; nothing else reads it.
- Same file, `Allocations` from `17:30` to `08:00`. Section 6.4.1 covers all Reportable Events, the specification gives no 17:30 or other time for allocations anywhere, and it has an Amended Allocation "due at 8AM on the next CAT Trading Day after the change was booked" (PDF p.191). That allocations fall under 6.4.1 is a reading of "All Reportable Events"; the section's first sentence lists order, quote, fulfillment and trade events.
- Same file, `CAIS` from `23:59` to `08:00`. CAIS Technical Specifications v2.2.0r4, Section 5.4.1 (PDF p.99): "by 8:00 a.m. Eastern Time on the CAT Trading Day following the day such information was received by the Industry Member". The day is counted from receipt of the information, not from a trade date; the table holds only the time.
- The 06:00 ET start of `cat_submission_generator` in `ddl/gold/05_etl_silver_to_gold.md` is a schedule and is unchanged.

## [Unreleased] - Equity pipeline: repairs and delete instructions

### Added

- `dlt_fact_equity_events.py` leaves out a record that a repair replaced under another key. A repair must quote the errorROEID from CAT's error feedback, must be used when the error was in the firmROEID or the eventTimestamp, and when processed in time eliminates the previously submitted record (CAT IM Tech Specs v4.1.0r15, Section 7.6.1, rules 2, 4 and 7). So a repaired record can have a different firmROEID or Event Date from the one it replaces, and the two are then different rows in Silver. Until now both stayed in the fact.
- `v_equity_replaced_records`: for every repair in any of the five families, the key of the record in error, from `cat_feedback_error`, where it differs from the repair's own key. Each family's loader leaves those keys out.

### How it decides

- The keys are looked for in every family, whatever family the repair is in: a firmROEID is unique for the Event Date and CAT Reporter IMID across all events (Section 2.3.3).
- Every version of a repair counts, not only its current one. A record stays out when its repair is later deleted.
- A repair that kept its firmROEID and Event Date is the same record: one row, as repaired.
- A repair whose errorROEID is not in `cat_feedback_error` replaces nothing, and the record in error stays.
- Assumed, not from the specification: the record in error was reported under the repair's CAT Reporter IMID. The generic pipelines assume the same.

### Added: delete instructions

Decided by the owner on 2026-12-24: Silver keeps delete instructions in a table of their own.

- `link_cat_delete_instruction`, in `ddl/dv2/dv2_links.sql`, `dv2_ddl_fabric_lakehouse.sql` and `dv2_ddl_fabric_warehouse.sql`: one row per delete instruction as received, with the CAT Reporter IMID of its file, its `error_roe_id`, its `firm_roe_id` and when it was loaded. A delete instruction has three fields (Section 7.6.3, Table 165): `actionType`, `errorROEID` and `firmROEID`. It has no `type`, so it belongs to no event family, and for a record whose error was in the firmROEID or eventTimestamp it must give the errorROEID and no firmROEID. The equity event links require a firmROEID and an event code, so such an instruction had nowhere to go. The files now hold 34 links.
- `dlt_fact_equity_events.py` reads the instructions (`v_equity_delete_instructions`) and leaves out the record each one names, by CAT Reporter IMID and firmROEID. The record of an instruction that gives only an errorROEID is the one `cat_feedback_error` pairs with it.
- An instruction removes only what was loaded before it: "A firmROEID used in a CAT record for which ... a Delete instruction was reported may be re-used after the Delete instruction is processed" (Section 7.6.3). A record whose current version was loaded after the instruction stands.
- An instruction that names no record, because its errorROEID is not in the feedback or it gives neither identifier, stops the pipeline.

### Not done

- Nothing loads `link_cat_delete_instruction`.
- The multi-leg pipeline does not read it and does not match repairs.
- The equity pipeline still also leaves out a record whose current satellite row is a `DEL`. A delete can therefore reach it two ways, and which a Silver loader should use is not decided.
- Every instruction is read, whatever product it concerns: nothing in one says what it deletes. An instruction about a record of another product removes nothing here, but one whose errorROEID is not yet in the feedback stops the equity pipeline all the same.
- The three generic facts and their pipelines are unchanged.

### Verification

- `test_equity_pipeline.py`, 51 tests, five new and the scenario extended: a record in error repaired under a new firmROEID; the same firmROEID under the firm's other IMID, which must stay; a repair that kept its firmROEID; a repair whose feedback is not loaded; a trade whose repair was later deleted. With the comparison limited to current versions two tests fail, and with the exclusion removed three.
- Delete cases in the same scenario: a record deleted by its firmROEID; one deleted by its errorROEID alone; a firmROEID used again after its delete, which must stand; an instruction from another reporter for the same firmROEID, which must remove nothing; two instructions for one record; an instruction whose errorROEID the feedback does not have, which must break the rule that stops the pipeline. With the load-time comparison removed two tests fail, and with the feedback lookup removed three.
- Spark SQL parser: `dv2_links.sql` parses with no statement rejected (34). The Fabric Warehouse file was not parsed.
- Local PySpark 4.3.0 with a stand-in for `dlt`. Not run on Databricks.

## [Unreleased] - Equity pipeline, and a correction to equity Gold

Fourth step of making the equity facts the model of record, first part: the loader. The repair and delete matching of the generic pipelines is not ported, and the generic facts are not retired.

### Fixed: order fulfillment amendments and their side details

- `fact_equity_fulfillment_sides` did not admit `MEFA`. The Order Fulfillment Amendment event carries `clientDetails` and `firmDetails` (Section 4.12.3) with no sub-table of its own: its rows say "Refer to Fulfillment Side Details in Table 53", the sub-table that follows the Order Fulfillment event. The extract has side-detail rows under `MEOF` and `MEOFS` only, and the Gold build of earlier today took the events from those rows. The table's event `CHECK` now lists `MEOF`, `MEOFS`, `MEFA` in the four dialect files, and six rows of `06_cat_field_mapping.csv` list `MEFA` as well. No column changes.
- `validate_field_requirements.py` has `EQUITY_SIDE_DETAILS_BY_REFERENCE` (`MEFA` to `MEOF`). A test reads the reference from the PDF: the table number in `MEFA`'s rows is the number of the sub-table captioned inside `MEOF`'s part of the text. The validator now fails on any trade or fulfillment event that has a side-detail field and no side-detail sub-table, its own or by reference.

### Added

- `dlt-pipelines/fact_pipelines/dlt_fact_equity_events.py`, registered in `gold_fact_pipeline`. One loader serves the five families: it joins a family's event link to its hub and to the current row of its event satellite, resolves the reporter in `dim_cat_reporter` and the firm through it, sets the row key, and writes the fact. Two more tables hold the side details of trades and order fulfillments.
- The notebook's `FAMILIES` and `SIDES` (events, satellite columns, the fact's columns in DDL order, the `NOT NULL` columns, the per-event rules) are generated from the Gold DDL. Every `NOT NULL` column and every per-event rule is an `expect_all_or_fail` rule.
- What Gold holds is each record as it stands. A correction is a new satellite row for the same firmROEID, and the current row is loaded. A record whose current row is a `DEL` is left out.
- `dlt-pipelines/tests/test_equity_pipeline.py`, 46 tests.

### Not done

- A repair (`RPR`) has a firmROEID of its own; the record it replaces stays in the fact. The generic pipelines match the two through `errorROEID`; that is not ported. A delete that gives only an `errorROEID` is not resolved.
- The three generic facts and their pipelines are unchanged.
- The tables are rebuilt on each run. `instrument_sk` is always NULL.
- Nothing loads equity Silver, so the two things the loader relies on Silver for are untested against real data: the reporter on the event link, and end-dating a satellite row when a later version arrives.

### Verification

- `test_equity_pipeline.py`: the notebook's columns, `NOT NULL` list, rules and event codes equal the Gold DDL's for all seven tables; the Silver columns it reads exist in the Silver DDL. Then a run with a stand-in for `dlt` over a Silver scenario built from the Silver DDL: twelve events across the five families, one firm under two IMIDs, a corrected record, a deleted record, an order missing a required field, a trade supplement side missing its quantity, and an amendment with side details. With the delete filter removed and all satellite versions read, four tests fail.
- `guardrails/test_validate_field_requirements.py`: 33 of 33, two new.
- Local PySpark 4.3.0 only. Not run on Databricks.

## [Unreleased] - Reporter IMID on the three core event facts

`fact_cat_order_events`, `fact_cat_allocations` and `fact_cat_quotes` now carry the CAT Reporter IMID and are keyed on it. Owner decision 2026-12-23: columns and keys. Emulated on local Spark with a stand-in for `dlt`; not run on Databricks.

### Added

- `cat_reporter_imid` (`NOT NULL`) and `cat_reporter_sk` (`NOT NULL`, the key of `dim_cat_reporter`) on the three facts, in `ddl/gold/02_fact_tables.sql` and `ddl/gold/08_fabric_warehouse_variant.sql`, as the multi-leg facts have them.
- The three fact notebooks read `cat_reporter_imid` from the Silver detail satellite, stop on a row without one (`cat_reporter_imid_required`), and resolve `cat_reporter_sk` in the version of `dim_cat_reporter` in force on the event date (`sk_reporter_resolved`).
- `test_event_names_a_known_reporter` and `test_reporting_firm_is_the_firm_of_the_reporter_imid` in `dlt-pipelines/tests/test_referential_integrity.py`.

### Changed

- The load key of the three facts is `(event_date, cat_reporter_imid, firm_roe_id)`, in place of `(event_date, dim_party_sk, firm_roe_id)`. It is the scope in which CAT IM Section 2.3.3 makes a firmROEID unique. Two IMIDs of one firm can now use the same firmROEID on a day and stay two records.
- The row keys (`order_event_fact_sk`, `allocation_fact_sk`, `quote_fact_sk`) are the 64-bit xxHash of `event_date`, `cat_reporter_imid` and `firm_roe_id`. The middle part was the reporting party's `party_id_bk`. **Keys written under the old rule differ; a table loaded before this change needs a full refresh.**
- The delete a repair adds for an original it replaced under another key is keyed with the repair's IMID. It no longer looks the party up, so `with_superseded_originals` takes two arguments.
- `sk_party_resolved` no longer applies to a delete: the party is not part of the key any more.
- `test_firm_roe_id_unique_per_event_date_and_reporter_imid` groups on the facts' own `cat_reporter_imid`. `test_reporting_firm_has_cat_imid`, which read `dim_party.cat_imid`, is replaced by the two tests above.
- `v_cat_order_reconstruction` and `v_cat_best_execution_audit` in `ddl/gold/04_consumption_views.sql`, which showed `dim_party.cat_imid` show the fact's `cat_reporter_imid`. The column they read has been empty since 2026-12-22.
- `ddl/gold/05_etl_silver_to_gold.md` Section 3.1, `diagrams/mermaid/gold_star_schema_er.mmd`, `CLAUDE.md`, and `ontology/extract/tables.csv` (regenerated).

### Not changed, and open

- `dim_party_sk` is still read from the party Silver names on the event, not through the reporter as on the multi-leg facts. The new test reports a disagreement between the two.
- Silver. The notebooks read `cat_reporter_imid` from `sat_order_event_details`, `sat_allocation_details` and `sat_quote_details`, which `ddl/dv2/` does not define. `CATReporterIMID` is optional on an event (Section 2.4.1.1), so Silver has to take it from the file name where the record has none; nothing in the repository does that.
- `dim_party.cat_imid` stays in the DDL, empty. Nothing reads it now.
- The three facts are still to be retired in favour of the equity facts (decided 2026-12-22).
## [Unreleased] - Equity Gold rebuilt from the specification

Third step of making the equity facts the model of record for equity events. Two decisions by the owner on 2026-12-23: rebuild the facts from the extract, and name them `fact_equity_*`. No pipeline changes; nothing loads these tables yet.

### Changed

- `ddl/equity/02_equity_gold_delta.sql`, `04_equity_gold_hive.sql`, `05_equity_gold_fabric_lakehouse.sql`, `06_equity_gold_fabric_warehouse.sql` are rewritten, generated from `primary-sources/cat_im_equity_field_requirements.csv` and the equity Silver model. Seven tables replace four:

| Table | Events | Columns | `NOT NULL` | Per-event rules |
|---|---|---:|---:|---:|
| `fact_equity_order_events` (was `fact_order_events`) | 24 | 86 | 17 | 29 |
| `fact_equity_quote_events` (was `fact_quotes`) | 8 | 57 | 17 | 15 |
| `fact_equity_trade_events` (was `fact_execution_events`) | 2 | 42 | 18 | 6 |
| `fact_equity_trade_sides`, new | 2 | 14 | 7 | 1 |
| `fact_equity_fulfillment_events`, new | 3 | 32 | 17 | 6 |
| `fact_equity_fulfillment_sides`, new | 3 | 13 | 7 | 3 |
| `fact_equity_allocation_events` (was `fact_allocations`) | 2 | 37 | 26 | 0 |

- Every field of every equity event table is a column. The four old facts lacked 38 between them, `action_type` and `error_roe_id` on three.
- `NOT NULL` is kept for what every event of the fact requires. A field that only some events require has a `CHECK` naming those events, for example `cat_event_code NOT IN ('MENO', 'MEOA', 'MEIR', 'MEIM', 'MEIMR') OR dept_type IS NOT NULL`.
- Row keys are deterministic hashes of `event_date`, `cat_reporter_imid` and `firm_roe_id`, set by the pipeline. They were identity columns.
- Every fact carries the reporter: `cat_reporter_imid`, `NOT NULL`, the IMID the event was reported under, and `cat_reporter_sk` to `dim_cat_reporter`. `party_sk` is the firm found through the reporter.
- `date_sk` and `event_type_sk` are `INT`, as on the dimensions. They were `BIGINT`, which no foreign key could be created on.
- The trade and fulfillment side details (`buyDetails`, `sellDetails`; `clientDetails`, `firmDetails`) are tables of their own, one row per side given.
- `ddl/gold/06_cat_field_mapping.csv`: the 120 rows of the four old facts are replaced by 212 generated rows. Of the 120, 77 listed other events than the specification carries the field on and 27 differed on `required`.
- `ddl/gold/07_submission_generator.py` reads `gold.fact_equity_order_events` and `gold.fact_equity_allocation_events`.

### Order fulfillment is covered

- `MEOF`, `MEOFS` and `MEFA` had no fact and no mapping row, and were allowlisted in `guardrails/known_uncovered_events.csv` (finding F4.1). They are in `fact_equity_fulfillment_events`, and the three rows are gone from the allowlist: 94 of 99 event codes now have mapping rows. The five left are the simple-option quote events. `docs/event_coverage_status.md` is brought up to date.
- Six rows are gone from `guardrails/known_diagram_gaps.csv`: the diagrams named equity facts no DDL defined under those names. They now name the seven tables. Two allowlisted diagram entities remain.

### Validator

- `validate_field_requirements.py` holds the equity mapping rows to the extract, where it only counted them before. A row of `fact_equity_<family>_events` must list exactly the family's events that carry the field; a row of a side table, the events whose side details carry it; `required` is `Y` only when the Include Key is `R` on all of them. It also fails if any field of any equity event table has no row, which is stricter than the multi-leg check.

### Not done

- No pipeline loads these tables, and the three generic facts (`fact_cat_order_events`, `fact_cat_allocations`, `fact_cat_quotes`) and their pipelines are unchanged. That is the fourth step.
- The facts have no venue, trader, desk or account key, and `instrument_sk` is nullable: Silver has no source for the first four, and nothing says how a CAT symbol reaches `dim_instrument`.
- The submission generator reads one table per file type: for `OrderEvents` the order fact, not the quote, trade or fulfillment facts.
- The generator script is not in the repository.

### Verification

- `dlt-pipelines/tests/test_equity_gold.py`, new, 41 tests: the seven tables in four dialects; each fact admits its family's events; every field is a column and no column claims a field the family lacks; `NOT NULL` and the per-event rules are exactly what the extract requires; the reporter and the key are required on every fact; Gold and Silver give a field the same name and type; Spark evaluates every `CHECK`, and one rule is run on the event it names and on one it does not. With one event dropped from a rule and one `NOT NULL` removed, three tests fail.
- `guardrails/test_validate_field_requirements.py`: 31 of 31, four new for the equity mapping check.
- All nine validators pass. Spark SQL parser: no statement rejected in the Delta, Hive and Fabric Lakehouse files (7 each). The Fabric Warehouse file was not parsed.
- Ontology: the extract, the taxonomy and the mapping report were regenerated. The concept scope does not change.

## [Unreleased] - Equity Silver

Second step of making the equity facts the model of record for equity events (decided 2026-12-22). There was no equity Silver. No pipeline or Gold table changes.

### Added

- `ddl/equity/01_equity_silver_delta.sql`, `03_equity_silver_hive.sql`, `07_equity_silver_fabric_lakehouse.sql`, `08_equity_silver_fabric_warehouse.sql`: 19 tables each, generated from one model.
- Five families, one per key the specification gives the 39 equity events of Section 4 (the "Linkage Keys" of each event):

| Family | Events | Key (CAT IM Section 4) |
|---|---:|---|
| order | 24 | Order Key: orderKeyDate, CATReporterIMID, symbol, orderID |
| quote | 8 | Quote Key: quoteKeyDate, CATReporterIMID, symbol, quoteID |
| trade | 2 | Trade Key: tradeKeyDate, CATReporterIMID, symbol, tradeID |
| fulfillment | 3 | Fulfillment Key: fillKeyDate, CATReporterIMID, symbol, fulfillmentID |
| allocation | 2 | Allocation Key: allocationKeyDate, CATReporterIMID, symbol, allocationID |

- Per family: `hub_equity_<family>`, `link_equity_<family>_event` (one row per reported record, with `firm_roe_id`, and a `CHECK` that admits the family's events only) and `sat_equity_<family>_event_state` (the fields of the family's event tables: 66, 36, 24, 14 and 19 CAT fields, besides the keys, which are on the hub and the link).
- `link_equity_order_rfq` and `link_equity_quote_rfq`, to `hub_rfq`, which the multi-leg model defines.
- `sat_equity_trade_side` and `sat_equity_fulfillment_side`: the side details of a trade (`buyDetails`, `sellDetails`) and of an order fulfillment (`clientDetails`, `firmDetails`), one row per side given.
- `dlt-pipelines/tests/test_equity_silver.py`, 30 tests.

### Decisions in the model

- A family is decided by the data: an event belongs to the family whose identifier and key date its table requires. Every event has exactly one.
- Key dates are `TIMESTAMP`, as the specification has them. The multi-leg hubs hold them as `DATE`; that is an open issue there and is not repeated here.
- The reporter. `CATReporterIMID` is optional on every equity event; the specification has it populated in file names and optionally on events (Section 2.4.1.1). The event links carry `cat_reporter_imid` and `cat_reporter_hk` (to `hub_cat_reporter`), both `NOT NULL`: the IMID the record was reported under, from the event when given, else from the file. The satellite keeps what the event gave, in `cat_reporter_imid_on_event`.
- RFQID is not part of the quote hub key, as it is for multi-leg: three of the eight equity quote events (`MENQS`, `MERQS`, `MEQS`) do not carry it, and the specification lists the Quote Key both with and without it.
- Aggregated orders are kept as reported, in JSON columns.
- Column types follow the specification's data types: Text and Alphanumeric to `STRING`, Price and the quantities to `DECIMAL(38, 18)`, Timestamp to `TIMESTAMP`, Date to `DATE`, Boolean to `BOOLEAN`, Unsigned to `BIGINT`. `error_roe_id` is `STRING`, as on the Gold facts. No field is given two data types anywhere in Section 4.

### Not done

- Nothing loads these tables. The Gold facts (step 3) and the pipeline (step 4) follow.
- Parent and prior order keys, and the route linkage fields, are satellite columns only: no link relates an order to its parent, to the order it replaces, or to the other side of a route.
- The five hubs are not ontology concepts. `scripts/extract_model.py` takes concept hubs from the CAIS, multi-leg and option folders; it now lists the equity hubs without making them concepts. The concept scope stays at 92. The extract and the taxonomy were regenerated: five new `CHECK` columns, 39 values.
- The script that read the data types from the PDF and wrote the four files is not in the repository.

### Verification

- `test_equity_silver.py`: every event has one family; each event link admits its family and no other; each hub's key is the specification's; every field of every event's table has a column, and no satellite holds a field its events do not carry; the side satellites hold the side details' fields; the reporter columns are required on the link and optional in the satellite; the four dialect files define the same 19 tables. With one field's column removed from the Delta file, the test names the field.
- Cross-dialect parity passes for the new tables. The Spark SQL parser rejects no statement in the Delta, Hive and Fabric Lakehouse files (19 each). The Fabric Warehouse file was not parsed.
- All nine validators pass.

## [Unreleased] - CLAUDE.md brought in line with how the repository works

### Changed

- `CLAUDE.md` only. No model, DDL, pipeline, guardrail or test file changes.
- Layers: the transactional model, Silver and Gold are each named with their directories, including the per-product Silver and Gold files, and it is stated that the repository has no Bronze DDL and no Bronze-to-Silver pipeline.
- CI: three workflows are described, not two. The paths that trigger `ontology-ci.yml` are listed as they are now, `reasoner-benchmark.yml` is named as not a gate, and the DQ, lineage and glossary steps are described as doing nothing until the P6 generators exist.
- Branches and pull requests: a new list, taken from the branch protection settings and from the merged pull requests. `main` is protected for administrators too; the required check is the name `validate`, which both `validate-taxonomy.yml` and `ontology-ci.yml` report; the branch must be up to date with `main`; conversations must be resolved; no approving review is required; pull requests are squash-merged and their branches deleted; two open pull requests conflict in `CHANGELOG.md`.
- Tests: `dlt-pipelines/tests/` is described as two kinds, those that run on local Spark with a stand-in for `dlt` and those that read `gold.*` tables. The statement that nothing runs the pipelines locally is removed.
- Smaller corrections: the pre-commit hook also watches `ref-data-pipelines/`; five pipeline files lack the SPDX header; the push hook runs the ontology validator without `--strict`; one JSON config, `validation_rules.json`, is read by code; the layout table gains `.claude/`, `.github/`, `README_SETUP.md` and the requirements files; the generators' `--check` form and the remaining test files are listed.

### Not changed

- The decisions log and the list of known open issues, apart from one sentence about the JSON configs. They were spot-checked, not re-verified entry by entry.
## [Unreleased] - Equity field requirements extracted from the specification

First step of making the equity facts under `ddl/equity/` the model of record for equity events (decided by the owner on 2026-12-22), as the multi-leg rebuild began.

### Added

- `primary-sources/cat_im_equity_field_requirements.csv`: 1,021 rows for the 39 equity events of CAT IM v4.1.0r15 Section 4 (Tables 16 to 59, PDF pages 88 to 195): event code, section, table, sequence number, field name, Include Key, page. Include Keys: R 511, C 337, A 89, O 51, and 33 retired or reserved positions with none. 129 distinct fields. Extracted by the validator, never typed.
- `validate_field_requirements.py` reads two families of events, each with its own captions, section numbers and extract. It fails if the equity extract and the PDF differ, as it does for multi-leg.
- For both families, each table must have been read under the section that `cat_im_event_types.csv` records for its event. All 64 agree.

### Changed in the reader

- Section 4 has sub-tables that follow their event table and number their rows `<seq>.1.1`, `<seq>.1.2` (Aggregated Orders, Trade Side Details, Fulfillment Side Details). Those 32 rows are kept under that number with their event.
- A page footnote can stand between a row's Include Key and the page footer (the Quote Status table). It is recognised when it is short and holds no other key.
- "Trade Side Details" and "Fulfillment Side Details" are data types in Section 4.
- A heading in Section 4 is told from a reference in a sentence ("Refer to Section 4.2") by the word before it.
- A sequence number that occurs twice in one event is reported.
- The multi-leg extract did not change: the rewritten reader produces the same 705 rows.

### Found, not fixed

- Of the 120 equity rows of `ddl/gold/06_cat_field_mapping.csv`, all tagged `VERIFIED`, 77 list other events than the tables carry the field on (17 name an event that does not carry it) and 27 differ on `required`. `MEOF`, `MEOFS` and `MEFA` are in no row. The validator prints the counts in a `NOTE` line and does not fail: which events each equity fact holds is decided with the Gold step, and the rows are corrected there.
- `CATReporterIMID` is optional (`O`) on all 39 equity and all 25 multi-leg events; the reporter is otherwise the IMID in the file name (Section 2.4.1.1). Recorded in `CLAUDE.md`.
- The three generic facts' pipelines read Silver tables and columns no DDL defines. Recorded in `CLAUDE.md`.

### Verification

- `test_validate_field_requirements.py`: 28 of 28, 12 of them new. One reads the tables a second way: in the text of each event's table, no row is numbered one past the last row read, for all 39.
- All nine validators pass.

## [Unreleased] - Deletes that give only an errorROEID are resolved

### Added

- `dlt_fact_cat_order_events.py`, `dlt_fact_cat_allocations.py` and `dlt_fact_cat_quotes.py` resolve a delete instruction that gives an `errorROEID` and no firmROEID. CAT IM Technical Specifications v4.1.0r15, Section 7.6.3, allows that form for a record that drew a CAT error and requires it where the error was in the firmROEID or the `eventTimestamp`. The delete's `firm_roe_id` and `event_date` are filled in from the record `cat_feedback_error` pairs with the `errorROEID`, and it is then applied by key like any other delete. The code is one block, identical in the three notebooks, and runs before the quality gates.
- A gate, `delete_names_a_record`: a delete must give a firmROEID or an `errorROEID`.
- Nine tests in `dlt-pipelines/tests/test_repair_matching.py`: the three notebooks carry the same code and apply it before the gates; a delete by `errorROEID` gets the key of the record the feedback names, once, whatever the number of error codes; a delete that gives a firmROEID and rows that are not deletes are left as they are; a delete whose `errorROEID` is not in the feedback keeps no key.

### Changed

- Before this change a delete without a firmROEID stopped the update in every case, at the `firm_roe_id` gate. It now does so only when its `errorROEID` cannot be found.
- `ddl/gold/05_etl_silver_to_gold.md` Section 3.1 describes the resolution and restates what Silver must supply for a delete. `CLAUDE.md` follows.

### Decision

- A delete that cannot be resolved stops the update of its fact; it is not dropped or set aside. A skipped delete would leave in Gold a record the firm has told CAT to remove, and nothing would retry it. A firm learns an `errorROEID` from the feedback, so the case arises only while the feedback is not yet loaded. The cost is that a late feedback load delays that fact.

### Limits

- No job in this repository populates `cat_feedback_error`.
- The delete is taken to concern a record of the reporting party its link row names.
- A delete instruction carries no event type. Silver has to deliver it to the right detail satellite, or to each.
- Not run on Databricks. `dlt.apply_changes` was emulated in the local test, and the stream-to-table join this adds has not run as a stream.

### Verification

- The three pipelines were run locally on PySpark 4.3.0 with a stubbed `dlt` module, fake Silver tables and a `cat_feedback_error` table built from the DDL. Two records were added to the scenario, each a new record followed by a delete that gives only the `errorROEID`, one of them dated the day before. In all three pipelines both records are removed, and the nine earlier records give the same result as before. A delete whose `errorROEID` is not in the feedback is stopped by the `firm_roe_id` and `event_date` gates, and a delete with neither identifier by `delete_names_a_record`.
- The 21 tests of `test_repair_matching.py` that need no Gold table pass, and the repository's Gold tests pass on the emulated output (112 tests). All nine guardrail validators pass.

## [Unreleased] - CAT Reporter IMID as its own dimension (first part)

Decided by the owner on 2026-12-22 (option A). The specification says "Most Industry Members have multiple IMIDs" and that the CATReporterIMID "identifies the Industry Member whose data is represented in the CAT Event" (CAT IM v4.1.0r15, Sections 2.4.1 and 2.4.1.1, PDF p.43). One IMID on the party cannot hold that.

### Added

- Silver, in the Delta files and both Fabric files: `hub_cat_reporter` (the IMID as reported), `link_party_cat_reporter`, `sat_link_party_cat_reporter_validity` (the days a party reported under an IMID) and `pit_cat_reporter` (for each IMID and day, the link in force). Stated counts updated: 22 hubs, 33 links, 59 satellites, 19 point-in-time tables.
- Gold: `dim_cat_reporter`, SCD2, one row per IMID and version, with `cat_reporter_imid` and the `party_id_bk` it belongs to, in `01_dim_tables.sql` and `08_fabric_warehouse_variant.sql`.
- `dlt_dim_cat_reporter.py`, registered in `pipeline_config.json`. It is built like the other six dimensions, from daily snapshots, and shares their key, validity and feed blocks; the tests that hold those blocks identical now cover seven notebooks. It stops if an IMID has no party.
- `cat_reporter_sk` on `fact_multileg_order_events` and `fact_multileg_quote_events`, `NOT NULL`, in the four dialect files, with a foreign key to `dim_cat_reporter` in the Delta file.

### Changed

- `dlt_fact_multileg_events.py` finds the reporter by the event's `cat_reporter_imid` in the version of `dim_cat_reporter` effective on the event date, and the reporting firm as the party that IMID belonged to. It no longer reads `dim_party.cat_imid`. A new rule, `reporter_resolved`, stops the pipeline when an event's IMID is not in the dimension.

### Not done in this part

- The three core event facts carry no reporter IMID and no reporter key, and resolve the party directly. Their Silver sources carry no IMID and were not checked against the Silver DDL.
- `dim_party.cat_imid` stays in the DDL, empty, until those facts change. `04_consumption_views.sql` and tests 8 and 9 of `test_referential_integrity.py` still read it.
- Nothing loads the new Silver tables.

### Assumed, not stated in the specification

- An IMID belongs to one party at a time, and the IMID alone identifies the reporter. Section 2.4.1 does not say whether two SROs can assign the same code.

### Verification

- `test_dim_columns.py`, `test_dim_snapshots.py`, `test_dim_validity.py` and `test_surrogate_keys.py` cover `dim_cat_reporter`; its four-day scenario moves an IMID from one party to another, then drops it. `test_multileg_pipeline.py` now has a firm with two IMIDs and checks that an event reported under one of them gets that reporter and the firm.
- `dlt-pipelines/tests` on local PySpark 4.3.0 with empty Gold tables: 332 of 333. The one failure, `test_dim_event_type_seed_99_rows`, is the existing check on an empty `dim_event_type`. All nine validators pass; `guardrails` tests 26 of 26; `scripts` tests 177 of 177 with the Konclude test, which cannot start in this container, left out.
- Spark SQL parser: `01_dim_tables.sql`, the Delta, Fabric Lakehouse and Hive multi-leg Gold files, `dv2_links.sql` and `dv2_pit_tables.sql` parse with no statement rejected. Fabric Warehouse files were not parsed.
- Not run on Databricks.

## [Unreleased] - Repairs matched to their original by errorROEID

### Added

- `error_roe_id` on `cat_feedback_error`, in `ddl/gold/03_operational_tables.sql` and `ddl/gold/08_fabric_warehouse_variant.sql`: the identifier CAT assigns to a record that has errors. CAT IM Technical Specifications v4.1.0r15, Table 156 (Ingestion Error Data Feedback File): "Identifier for the record that has errors. Populated with a CAT-assigned identifier". The column is nullable, because the feedback for Named Errors gives it as not applicable. `diagrams/mermaid/gold_star_schema_er.mmd` shows it.
- `errorROEID` matching in `dlt_fact_cat_order_events.py`, `dlt_fact_cat_allocations.py` and `dlt_fact_cat_quotes.py`. A repair that changes the firmROEID or the event date has a different key from the record it repairs, and was inserted beside it. Each pipeline now looks the repair's `error_roe_id` up in `cat_feedback_error` and, where the original's key differs, adds a delete for the original, so the repair replaces it. The matching code is one block, identical in the three notebooks.
- `dlt-pipelines/tests/test_repair_matching.py`: the three notebooks carry the same matching code; a repair with the same key adds nothing; a repair that changes the firmROEID, or the event date, deletes the original under the original's key and the party version of the original's date; several error codes for one `errorROEID` give one delete; only repairs are matched; a repair with no feedback adds nothing. In Gold: no record is still held that a repair replaced under another key.

### Changed

- `ddl/gold/05_etl_silver_to_gold.md` Section 3.1 describes the matching. The limit "matching on `errorROEID` is not implemented" is replaced by the two that remain.
- `test_notebook_keys_the_fact` in `test_surrogate_keys.py` follows the new shape of the keying call.
- `ontology/extract/` regenerated for the new column.

### Limits

- The feedback must be in `cat_feedback_error` when the repair is processed. A repair that arrives first is inserted beside the original and is not corrected afterwards; the Gold test reports it once the feedback is loaded.
- No job in this repository populates `cat_feedback_error`, so `error_roe_id` there is a requirement on the feedback ingestion, not something this change supplies.
- The original is taken to belong to the reporting party of the repair.
- A delete instruction identified only by `errorROEID` is still not resolved; it has to carry the firmROEID.
- Not run on Databricks. `dlt.apply_changes` was emulated in the local test.

### Verification

- The three pipelines were run locally on PySpark 4.3.0 with a stubbed `dlt` module, fake Silver tables and a `cat_feedback_error` table built from the DDL. Three records were added to the corrections scenario: a repair that changes the firmROEID, one that changes the event date, and one that changes the firmROEID with no feedback loaded. In all three pipelines the first two leave only the repaired record, and the third leaves both, as the limit above states. The six earlier records give the same result as before.
- The 12 matching tests that need no Gold table pass, and the repository's Gold tests pass on the emulated output (102 tests, including the new Gold test and the firmROEID uniqueness test).
- All nine guardrail validators pass, the ontology generators run clean, and the edited diagram renders.
## [Unreleased] - The dimension notebooks run against the Silver DDL

The six SCD2 dimension notebooks read a change stream Silver never had: `cdc_sequence` and `cdc_operation` on the point-in-time tables, satellites joined on `sat_*_pk` columns, hub keys and satellite columns under other names, and eight tables no DDL defined, among them every trader table. Three decisions by the owner on 2026-12-22 settle it: read the daily snapshots, extend Silver where it had no table, and model the CAT IMID as several per party.

### Changed: the change feed

- Each notebook builds the dimension's rows for one snapshot day from `pit_<hub>`, the hub and the satellites, joined on the hub key and the load date the snapshot points at, and gives the days to `dlt.apply_changes_from_snapshot`, oldest first, with the day as the version. The feed is the same block in all six notebooks.
- A key missing from a later snapshot is closed. The earlier design needed a delete marker Silver does not have.
- The rules that stop the pipeline (`*_id_bk IS NOT NULL`, `length(row_hash) = 64`, `party_type IS NOT NULL`) moved from a view to the history table.
- `load_date` is set when the dimension is published. In the snapshot it would differ every day and rewrite every row.
- `with_validity` accepts an ISO date string as the version, which is what the snapshot flow stores, as well as a date or a timestamp.
- Checked against the Azure Databricks documentation for `create_auto_cdc_from_snapshot_flow` (read 2026-12-22): the source may be a function returning a DataFrame and a version; versions must increase; keys absent from the newer snapshot are deleted; the versions are stored in `__START_AT` and `__END_AT`. The documentation names `apply_changes_from_snapshot` as the earlier name of the same function; the notebooks use it, as `dlt_ref_cat_taxonomy.py` does.

### Added: Silver tables and columns

In `ddl/dv2/dv2_hubs.sql`, `dv2_satellites.sql`, `dv2_pit_tables.sql`, and the same in `dv2_ddl_fabric_lakehouse.sql` and `dv2_ddl_fabric_warehouse.sql`. They carry only what the Gold dimensions need; column comments are the Gold DDL's.

| Table | Holds |
|---|---|
| `hub_trader` | the trader business key |
| `sat_trader_details` | name hashes, desk, manager |
| `sat_trader_registration` | CAT trader ID, licence status, Series 7 and 24 |
| `sat_party_cat_ids` | CRD, FDID (not the IMID) |
| `sat_party_regulatory` | G-SIB flag |
| `sat_instrument_identifiers` | ISIN, CUSIP, SEDOL, FIGI |
| `sat_account_custodian` | custodian, clearing member, prime broker |
| `pit_desk`, `pit_trader` | daily snapshots for the two hubs that had none |

- New columns: `sat_party_details.lei`, `party_status`, `domicile_country`, `mifid_ii_category`; `sat_instrument_details.primary_listing_mic`; `sat_account_details.cat_large_trader_flag`; `sat_desk_details.desk_hierarchy_path`; and a load-date column on `pit_party` (two), `pit_instrument` and `pit_account` for the new satellites.
- Stated counts updated to what the files now hold: 21 hubs, 58 satellites, 18 point-in-time tables. `diagrams/mermaid/dv2_pit_bridge_er.mmd` gains the two tables.
- The ontology concept scope does not change. `hub_trader` is a core hub, listed in `ontology/extract/core_hubs.csv`; the extract and the mapping report were regenerated.

### Changed: where Gold columns come from

- Silver's own names are read: `hub_*.<name>_bk` for the business key, `sat_instrument_details.ticker` for `symbol`, `cfi_code` from the details satellite, `sat_account_status.account_status`, `sat_party_classification.pep_flag`.
- `dim_party.incorporation_country` is `sat_party_details.jurisdiction_country` and `tax_residency` is `sat_party_classification.tax_jurisdiction`. `ultimate_parent_party_id` is read from `link_party_hierarchy` through the control satellite row in force on the snapshot day that carries `ultimate_parent_flag`.
- `dim_venue`: `operating_mic` is `sat_venue_details.mic_code`, which Silver describes as the operating MIC, and `mic` is `mic_segment` where there is one, else `mic_code`. The lookup in `ref_mic_dv` added on 2026-12-21 is gone. `venue_category` is Silver's `venue_type`, whose listed values are the category's; `venue_type` is now empty. This reverses the 2026-12-21 mapping of Silver's `venue_type` to Gold's `venue_type`.
- Filled, where they were empty: `dim_instrument.sedol`, `dim_account.prime_broker_party_id_bk`, and the four trader columns. `dim_account.custodian_party_id_bk` and `clearing_member_party_id_bk` are now party business keys, through `hub_party`.
- Empty, seven columns: `dim_party.cat_imid`; `dim_venue.venue_type`, `market_category`; `dim_account.account_holder_party_id_bk`; `dim_desk.desk_type`, `parent_desk_id_bk`, `lei`.

### The CAT IMID

- Decided: several per party, as its own Silver hub linked to the party. Not built; the Gold design comes first.
- Consequence until then: `dim_party.cat_imid` is empty. The multi-leg pipeline resolves its reporting firm through that column and resolves none; test 9 in `test_referential_integrity.py` would fail on real data.

### Tests

- `dlt-pipelines/tests/dim_notebook_harness.py`: builds the Silver tables a notebook reads from the Silver DDL, with its columns and types, and stands in for `dlt`, comparing snapshots the way the documentation describes.
- `test_dim_snapshots.py`, new, 44 tests: the feed is the same in six notebooks; no notebook names a table or reads a column the Silver DDL lacks (checked without running); a four-day scenario per dimension, in which a key appears, stays unchanged, changes, and disappears as a second appears, gives three versions with the right days, distinct keys, and a first key that is the hash of the business key and the start day; the feed walks the days in order.
- `test_dim_columns.py`, rewritten on the harness, 49 tests: it now states the Silver column behind every text column of every dimension and requires every attribute to have a stated source or be stated empty.
- `test_dim_validity.py`: one test added for an ISO date string, 26 in all.
- With `sd.desk_name` pointed at a column Silver does not have, the static test names it.

### Verification

- All nine validators pass. `scripts` tests: 177 of 178; the one failure, `test_real_konclude_agrees_when_installed`, is Konclude not starting in this container (exit code 127), as before.
- `dlt-pipelines/tests` on local PySpark 4.3.0 with empty Gold tables: 304 of 305. The one failure, `test_dim_event_type_seed_99_rows`, is the existing check on an empty `dim_event_type`.
- Spark SQL parser on the changed Delta and Fabric Lakehouse files: the 9 new statements parse, and the number of statements my splitter fails on is the same before and after (2, 12, 0 and 14); those were not examined. The Fabric Warehouse file was not parsed.
- Not run on Databricks. The stand-in imitates the snapshot comparison; it is not the runtime.

### Not done

- Nothing loads the new Silver tables, or any Silver table: there is no Bronze-to-Silver pipeline in the repository.
- The CAT IMID hub, and the Gold redesign it needs.
- `fdid` stays on the party because Gold has it there; whether it belongs there was not examined.

## [Unreleased] - The CAT event fact pipelines write columns in the DDL's order

### Changed

- `dlt_fact_cat_order_events.py`, `dlt_fact_cat_allocations.py` and `dlt_fact_cat_quotes.py` wrote the same columns as `ddl/gold/02_fact_tables.sql` but with `event_date` out of place: the DDL declares it second, after the row key, and the pipelines wrote it further down. Each notebook's column list now puts `event_date` first, so that with the row key in front the order is the DDL's. No column is added, removed or computed differently.

### Added

- `test_columns_are_in_ddl_order` in `dlt-pipelines/tests/test_fact_quality_gates.py`. It reads each fact's columns from `ddl/gold/02_fact_tables.sql` and fails if the Gold table has different columns, or the same columns in a different order, naming the first position that differs.

### Limits

- Nothing depended on the order: Delta resolves columns by name. The change is for `SELECT *`, positional inserts and comparing a table with its DDL.
- That `dlt.apply_changes` keeps the order of its source's columns in the target is assumed, not tested on Databricks.
- Only the three CAT event facts are covered.

### Verification

- The three pipelines were run locally on PySpark 4.3.0 with a stubbed `dlt` module. Before the change the written order differed from the DDL in all three; after it, the written order equals the DDL's in all three, and the rows produced are unchanged.
- The new test passes on tables in DDL order, and fails on a table with `event_date` moved to the end and on a table with a column missing.
- All nine guardrail validators pass.
## [Unreleased] - The dimensions publish their effective dates and their DDL's columns

### Fixed

- The six SCD2 dimension notebooks did not produce `effective_end_date` or `is_current`, which their DDL declares `NOT NULL` and which every fact pipeline joins on (`event_date BETWEEN effective_start_date AND effective_end_date`). A comment said `apply_changes` generates them; it writes `__START_AT` and `__END_AT`. `effective_start_date` was read from a `pit_*` column the Silver DDL does not define, and was carried as an untracked column, which `apply_changes` overwrites in place. No fact could resolve a dimension key against these tables.
- Each notebook now sets the three columns when it publishes `dim_<name>` from `dim_<name>_scd2`, in a `with_validity` step that is the same block in all six. The published table no longer carries `__START_AT` and `__END_AT`.
- The history table was declared with `partition_cols=["is_current"]`, a column it does not have. The published table is partitioned by `is_current`; the history table is not.

### The rule (decided 2026-12-21)

- The dimension is kept at the grain of a day, as the DDL's `DATE` columns declare it. `effective_start_date` is the day of `__START_AT`. `effective_end_date` is the day before `__END_AT`, or 9999-12-31 for a current version, so two versions of one business key never share a day and a `BETWEEN` join finds at most one. `is_current` is true where `__END_AT` is empty.
- The version in force on a day is the one in force at the end of that day. Of several versions that start on one day, only the last is published, with its own `__START_AT` for the surrogate key; the others stay in the history table. A version closed on the day it started covers no day and is not published.
- The sequence given to `apply_changes` must be a date or a timestamp. The step raises an error for anything else instead of turning it into a date.

### Added

- `dlt-pipelines/tests/test_dim_validity.py`, 25 tests: the six notebooks carry the same validity code and partition only the published table; successive versions do not share a day; every day finds exactly one version; the last version of a day is the one published; a closed business key has no current version, and one that comes back leaves a gap; a date sequence works and a number is refused; and in Gold no two versions of a business key overlap.
- `ddl/gold/05_etl_silver_to_gold.md`, Section 2.2, states the rule.

### Fixed: five dimensions wrote other columns than their DDL

`dim_party` matched `ddl/gold/01_dim_tables.sql`. The other five did not: `dim_instrument` lacked 9 of its columns, `dim_account` 5, `dim_desk` 5, `dim_trader` 4 and `dim_venue` 3, and each wrote columns the DDL does not have. The DDL is taken as right. Each notebook now holds the DDL's columns and types in a `DIM_<NAME>_SCHEMA` list and publishes through it, so the table has the DDL's columns, order and types and nothing else.

| Column | Now read from |
|---|---|
| `dim_instrument.instrument_type` | `sat_instrument_classification.instrument_type` |
| `dim_instrument.currency` (was `currency_code`) | `sat_instrument_details.primary_currency` |
| `dim_instrument.issuer_party_id_bk` (was `issuer_party_id`) | `hub_party.party_bk`, through `sat_instrument_details.issuer_party_hk` |
| `dim_instrument.maturity_date` | `sat_instrument_details.maturity_date`, else `sat_instrument_derivative_terms.expiration_date`; the DDL comment gives the column both meanings |
| `dim_instrument.option_type`, `option_style`, `strike_price` | `sat_instrument_derivative_terms.option_type`, `exercise_style`, `strike_price` |
| `dim_instrument.primary_exchange_mic` (was `primary_listing_mic`) | renamed only; source unchanged |
| `dim_venue.operating_mic` | `ref_mic_dv.operating_mic` for the venue's MIC, active rows |
| `dim_venue.venue_type` | `sat_venue_details.venue_type` |
| `dim_account.base_currency` | `sat_account_details.base_currency` |
| `dim_account.custodian_party_id_bk`, `clearing_member_party_id_bk` (were `custodian_id`, `clearing_member_id`) | renamed only; source unchanged |
| `dim_desk.desk_hierarchy_path` (was `desk_hierarchy`) | renamed only; source unchanged |
| `dim_desk.supervisor_party_id_bk` | `hub_party.party_bk`, through `sat_desk_details.supervisor_party_hk` |

- Eleven columns have no source in Silver and are written empty, not guessed: `dim_instrument.sedol`; `dim_venue.market_category`; `dim_account.account_holder_party_id_bk`, `prime_broker_party_id_bk`; `dim_desk.desk_type`, `parent_desk_id_bk`, `lei`; `dim_trader.manager_trader_id_bk`, `license_status`, `series_7_holder`, `series_24_holder`. `sat_desk_details` holds an asset class and a legal entity; they are not a desk type or an LEI and were not used for them.
- Columns the DDL does not have are no longer written: `dim_venue.operating_segment`, `dim_desk.region` and `asset_class_coverage`, `dim_trader.active_flag`.
- History: `apply_changes` now tracks every column between the business key and the effective dates, and `row_hash` is computed over the same list. Before, each notebook listed them by hand. `row_hash` values change for the five dimensions.
- `dlt-pipelines/tests/test_dim_columns.py`, 36 tests: each notebook's schema list equals the DDL; each notebook, loaded with a stand-in for `dlt` and one row in every Silver table it reads, publishes the DDL's columns and types; only the eleven columns above are empty; the columns in the table come from the Silver columns named; those Silver columns exist in the Silver DDL; and every attribute is tracked. With `option_style` pointed at the wrong column and the `sedol` line removed, the tests fail.

### Not fixed, and recorded under "Known open issues"

- The notebooks still cannot run against the Silver DDL. They read `pit_*` columns, hub key names, satellite column names and whole tables the Silver DDL does not define; only the reads added here use the Silver DDL's names. The run in `test_dim_columns.py` builds its Silver tables from what each notebook reads, so it shows a notebook agrees with itself and with the Gold DDL, not with Silver.
- Three renamed columns keep a source the Silver DDL does not define: `primary_exchange_mic`, `custodian_party_id_bk`, `clearing_member_party_id_bk`.
- The effective dates are the dates of the sequence in the session time zone.

### Verification

- Run locally on PySpark 4.3.0. `test_dim_validity.py`, `test_dim_columns.py` and `test_surrogate_keys.py` pass together. Each of the six notebooks, loaded with a stand-in for `dlt` and two versions of one business key, publishes both with distinct keys, windows that do not overlap, and the second one current.
- All nine validators pass.
- Not run on Databricks. That a notebook can batch-read its own `apply_changes` target with `dlt.read` is assumed, as before.

## [Unreleased] - Multi-leg pipeline rewritten for the order fact and the quote fact

### Added

- `dlt-pipelines/fact_pipelines/dlt_fact_multileg_events.py`, in place of `dlt_fact_multileg_option_events.py`. It writes the five multi-leg Gold tables: `dim_rfq`, `fact_multileg_order_events`, `fact_multileg_quote_events`, and the legs of each. It reads the Silver multi-leg hubs, links and satellites with `spark.table`, and the Gold dimensions on columns they have. The old notebook wrote the single fact the DDL no longer defines, read Silver with `dlt.read`, joined the dimensions on columns that do not exist, and produced 24 of that fact's 76 columns.
- Every column of each table is written, in the DDL's order. The column lists in the notebook are the DDL's, and its required-field rules are the DDL's `CHECK` constraints: 25 for the order fact and 13 for the quote fact, each naming the events that must carry the field. Delta enforces those constraints; Hive and Fabric Warehouse do not, so the pipeline enforces them everywhere, and stops when a row breaks one.
- A record whose current version is a delete instruction (`action_type` `DEL`) is left out, as on the other CAT facts.
- `dlt-pipelines/tests/test_multileg_pipeline.py`, 20 tests. Seven compare the notebook with the Gold DDL, the Silver DDL and the requirements file. Thirteen run the notebook, with a stand-in for `dlt`, on a small Silver scenario: an order that answers a request for quote, its cancel event, a deleted record, an order missing a required field, two legs, and a quote on the same request with two legs.
- `dlt-pipelines/config/pipeline_config.json`: the notebook joins `gold_fact_pipeline`, which now lists ten.

### Changed

- The row keys of the two facts and their legs are deterministic, where the DDL declared identity columns: `multileg_order_event_sk` and `multileg_quote_event_sk` are the 64-bit xxHash of `event_date`, `cat_reporter_imid` and `firm_roe_id`, the scope in which the specification makes a firmROEID unique (CAT IM Technical Specifications v4.1.0r15, Section 2.3.3); a leg's key adds `leg_seq`. This is the rule decided for the dimension keys on 2026-12-18, applied to these facts. A leg works out its event's key from the same parts, so it cannot point at an event that is not there, and the key survives a rebuild. The four dialect files declare the four columns `BIGINT NOT NULL` and say what they hold. `dim_rfq_sk` is the hash of `rfq_id`, as its DDL comment already said.
- The reporting firm of an event is the party whose `dim_party.cat_imid` is the event's CAT Reporter IMID, in the version effective on the event date. The old notebook used the sending party.
- Legs are written for the 13 order events whose field table has `legDetails`, not for every event of the order.

### Not done, and recorded under "Known open issues"

- Not run on Databricks. `instrument_sk` on the order fact, `trader_sk`, `desk_sk`, `account_sk` and `multileg_strategy_sk` are NULL, as they were, and `instrument_sk` on the quote legs is NULL: Silver has nothing to read them from. `source_batch_id` is still the Silver link's `dv2_source_hk`. The key dates are the hubs' dates cast to timestamps. Order legs are the order's current legs, not the legs each event reported. The tables are rebuilt on each run.
- A 64-bit hash can collide: the chance that some two of n rows of a fact share a key is about n squared over 2 to the 65th, about 3% at a billion rows.

### Verification

- Run locally on PySpark 4.3.0. `test_multileg_pipeline.py`: 20 of 20. In the scenario the order fact holds three rows and not the deleted record; every table has the DDL's columns in the DDL's order; every row has a key and no two share one; each leg points at an event in its fact, and the cancel event has no legs; the quote and the order that answers the same request carry the same `rfq_sk`, which is the key in `dim_rfq`, and the cancel event carries none; the complete rows break no rule, and the order without a department type breaks that rule and no other.
- The whole of `dlt-pipelines/tests/` on empty Gold tables built from the DDL column lists: the same single failure as before, the 99-row seed check on an empty `dim_event_type`.
- The Delta, Hive and Fabric Lakehouse Gold files parse with Spark's SQL parser after the key change. The Fabric Warehouse file was not parsed.
- All nine validators pass, and the ontology `--check` scripts report nothing stale after regenerating `ontology/extract/`.

## [Unreleased] - The CAT event fact pipelines write their row keys

### Fixed

- `dlt_fact_cat_order_events.py`, `dlt_fact_cat_allocations.py` and `dlt_fact_cat_quotes.py` did not produce `order_event_fact_sk`, `allocation_fact_sk` and `quote_fact_sk`, which the Gold DDL declares `NOT NULL`. Each now writes its key, as the first column, with a `NOT NULL` gate.

### Changed

- The key is deterministic, following the rule decided for the dimension keys on 2026-12-18: the 64-bit xxHash of the record's business key (`event_date`, the reporting party's `party_id_bk` and `firm_roe_id`), joined by the unit separator. The same record gets the same key on every run and after a full rebuild, and a correction or repair keeps the key of the row it replaces. The party's business key is used, not `dim_party_sk`, so a restated dimension history does not change it. `party_id_bk` is carried to the key step and dropped before the fact is written.
- `ddl/gold/02_fact_tables.sql`: the comment on `order_event_fact_sk` said "Monotonically increasing surrogate". It and the other two key columns now describe the hash. Comment text only.
- `ddl/gold/05_etl_silver_to_gold.md`, Section 3: the mapping row and a paragraph on the row key, its two consequences (a reused firmROEID gets the same key; a 64-bit hash can collide) and the collision odds.
- `CLAUDE.md`: the open issue is replaced by a note on the rule.

### Added

- Fact-key tests in `dlt-pipelines/tests/test_surrogate_keys.py`: the three notebooks carry the same key code and gate; the key is deterministic, first, independent of the session time zone, different for each part of the business key, NULL when a part is missing, and collision-free over one million sample records; and in Gold every fact row has a key that no other row shares.

### Limits

- A 64-bit hash is expected to collide as a fact grows: about 0.03% chance of any collision at 100 million rows, 2.7% at one billion, 50% near five billion. The load key is the business key, so a collision does not lose a row; it means two rows share a row key, which the Gold test reports.
- The option, multi-leg and CAIS facts are unchanged. Their DDL declares identity keys.
- Not run on Databricks.

### Verification

- The three pipelines were run locally on PySpark 4.3.0 with a stubbed `dlt` module, on the same 12-version scenario as the corrections change. Each still produces its five expected rows; every row has a key, no two share one, the key is the first column, and no DDL column is left unwritten.
- The 14 new fact-key tests pass, and the repository's Gold tests pass on the emulated output (73 tests). All nine guardrail validators pass.
## [Unreleased] - Gold: multi-leg rebuilt as an order fact and a quote fact, linked through the RFQ

### Why

- `fact_multileg_option_events` held the 25 multi-leg events in one table and declared twelve CAT fields `NOT NULL`, where only `eventTimestamp` is required on all 25 and the order key does not exist on the six quote events. It had no `firm_roe_id`. Orders and quotes are separate processes with separate keys (decided 2026-12-18); Silver was separated in the previous change, and this is the same for Gold.

### Added, in all four dialects under `ddl/multileg/`

- `fact_multileg_order_events`: one row per multi-leg order event, 19 event codes, keyed in CAT by the Order Key (`cat_reporter_imid`, `order_key_date`, `cat_order_id`).
- `fact_multileg_quote_events`: one row per multi-leg quote event, 6 event codes, keyed by the Quote Key (`cat_reporter_imid`, `quote_key_date`, `quote_id`, `rfq_id`).
- `fact_multileg_order_legs` and `fact_multileg_quote_legs`: one row per leg of an event. Each legs table has one parent.
- `dim_rfq`: one row per `RFQID` as reported, with the deterministic surrogate key adopted for the dimensions. `rfq_sk` is `NOT NULL` on the quote fact, since every multi-leg quote event carries an `RFQID`, and nullable on the order fact, where only the Multi-Leg New Order event carries one.
- `vw_multileg_order_lifecycle`, in place of `vw_multileg_option_lifecycle`, and `vw_multileg_rfq_activity`, which lists the quote events and the order events under each RFQ. Later order events do not repeat the `RFQID`, so the view takes an order with all its events through its Order Key. It does not say which quote became which order: the specification gives no field for that.

### How the requirements are stated

- A column is `NOT NULL` only where every event of the fact must carry the field: 15 columns on the order fact and 17 on the quote fact, counting the keys and lineage.
- A field that only some events must carry has a `CHECK` naming those events, for example `CHECK (cat_event_code NOT IN ('MLNO', 'MLOA', 'MLIR', 'MLIM', 'MLIMR') OR dept_type IS NOT NULL)`: 25 such constraints on the order fact and 13 on the quote fact. Both lists are generated from `primary-sources/cat_im_multileg_field_requirements.csv`, where the Include Key is `R`. Conditional and optional fields are nullable with no constraint.
- Both facts carry `firm_roe_id`, `action_type` and `error_roe_id` with the constraints the other CAT facts have, and `cat_reporter_imid`, which is part of both keys.
- `date_sk` and `event_type_sk` are `INT`, the type of `dim_date.date_sk` and `dim_event_type.dim_event_type_sk`, so the foreign keys of these two facts have matching types.

### Removed

- `fact_multileg_option_events`, `fact_multileg_option_legs` and `vw_multileg_option_lifecycle`.
- Columns of the old fact that repeated another or had no source: `event_dts` (it repeated `event_timestamp`), `multileg_order_id` and `parent_multileg_order_id` (`cat_order_id` and `parent_order_id` are the CAT fields), `leg_count` (`number_of_legs`), `net_price` and `order_quantity` (`price` and `quantity`), and `side_summary`, which nothing produced.
- The `CHECK` that allowed only `BUY` and `SELL` in `leg_side`. Those two values were not taken from the specification, and the allowed values of `side` have not been extracted.

### Changed

- `ddl/gold/06_cat_field_mapping.csv`: the 59 rows for the old fact and its legs are replaced by 99 rows for the two facts and their legs, generated from the Gold columns and the requirements CSV. A row for the order fact lists the order events that carry the field, and one for the quote fact the quote events. Descriptions of fields the old fact had are kept; a new row cites the section and row of the first event that carries the field.
- `guardrails/validate_field_requirements.py` checks a mapping row against the events of its own fact: the order events for a row that lists order events, the quote events for one that lists quote events.
- `ddl/gold/07_submission_generator.py` reads `fact_multileg_order_events` where it read the old fact.
- Three Mermaid diagrams show the new tables. `medallion_flowchart.mmd` said "10 fact tables" above a list of twelve; it now lists and counts fourteen.
- Generated files under `ontology/` that read the Gold DDL are regenerated (`extract/`, `taxonomy/`, the P5 report). Scope and classes are unchanged: Gold is not in the ontology's scope.

### Not changed

- `dlt_fact_multileg_option_events.py` still writes the single fact. It is the next step, and "Known open issues" in `CLAUDE.md` says what stands in its way.
- The facts' own keys are identity columns, as before.

### Verification

- The DDL of all four dialects was generated from one model, and the columns from the requirements CSV. No duplicate column names; cross-dialect parity passes.
- The Delta, Hive and Fabric Lakehouse files were parsed statement by statement with the SQL parser of Spark 4.3.0: 8 statements each, none rejected. The Fabric Warehouse file (T-SQL) was not parsed.
- On PySpark 4.3.0, with the tables created from the Delta column lists and a few rows: both views, taken from each of the four files, return the expected rows. An order with an RFQ appears under it with its cancel event, which carries no `RFQID`; an order without one does not appear; each quote appears under its own RFQ. All 46 `CHECK` expressions evaluate, and the `dept_type` one is false for a Multi-Leg New Order row without a department type and true for a cancel row.
- Spark outside Databricks does not enforce the constraints, so their enforcement was not run. Nothing was run on Databricks, Hive or Fabric.
- All nine validators pass, and the guardrail and ontology generator tests pass. `guardrails/test__ddl_parser.py` pins how many tables two of the multi-leg Gold files hold; the pins go from 3 to 6, which is what the parser finds.

## [Unreleased] - Show action_type and error_roe_id in the Gold star-schema diagram

### Changed

- `diagrams/mermaid/gold_star_schema_er.mmd`: `fact_cat_order_events`, `fact_cat_allocations` and `fact_cat_quotes` now show `action_type` and `error_roe_id`, the two columns added to those facts in `ddl/gold/02_fact_tables.sql`. No other part of the diagram changes.

### Verification

- The diagram renders with mermaid-cli, and all eight guardrail validators pass.
## [Unreleased] - Silver: multi-leg orders and quotes separated, linked through the RFQ

### Why

- Orders and quotes are separate processes with separate keys (decided 2026-12-18). In Section 5.2 of CAT IM Technical Specifications v4.1.0r15 each event table states its linkage keys: the 19 order events use the Order Key (`orderKeyDate`, `CATReporterIMID`, `orderID`), and the 6 quote events use the Quote Key (`quoteKeyDate`, `CATReporterIMID`, `quoteID`, `RFQID`). `RFQID` is the only field both carry, so the request for quote is what links them. Silver had every quote hanging off an order: `link_multileg_event` held all 25 events with `multileg_order_hk NOT NULL`, and `link_multileg_quote` required an order too. A quote event has no order key to give.

### Added, in all four dialects under `ddl/multileg/`

- `hub_multileg_quote`, keyed on the Quote Key, and `hub_rfq`, keyed on `RFQID` as reported (decided 2026-12-18). The specification does not say how widely an `RFQID` is unique; the hub's comment says so.
- `link_multileg_quote_event` for the six quote events, `link_multileg_order_rfq` and `link_multileg_quote_rfq`. No table ties a quote to an order directly: the specification gives no such key.
- `sat_multileg_quote_event_state` with the 26 CAT fields of the quote events, and `sat_multileg_quote_leg` (multi-active, one row per leg) with the five leg fields the quote events carry.

### Changed

- `link_multileg_event` now holds the 19 order events only: its `CHECK` drops the six quote codes. It gains `firm_roe_id NOT NULL`, the identifier of the CAT record, as does the new quote event link.
- `sat_multileg_event_state` gains the 49 CAT fields of the order events and `aggregated_orders_json`, all nullable. Until now 12 of the fields the Gold fact declares `NOT NULL` had no column in Silver to come from. `sat_multileg_leg_state` gains `leg_ref_id`, `leg_symbol` and `leg_option_id`.
- Column names are the Gold fact's where it has the field and the CAT name in snake case otherwise. Types follow the specification's data type for the field, read from the PDF: Text, Choice, Symbol and the IMID types are strings, Price and the two Quantity types are `DECIMAL(38, 18)`, Timestamp and Boolean are themselves. Two exceptions follow Gold: `error_roe_id` is a string and `number_of_legs` an `INT`.
- Which field is required for which event is not expressed as `NOT NULL`: it is in `primary-sources/cat_im_multileg_field_requirements.csv`.
- `diagrams/mermaid/full_model_er.mmd`: the multi-leg module shows the new hubs and links.

### Removed

- `link_multileg_quote`, replaced by `link_multileg_quote_event`.

### Fixed

- `guardrails/validate_cross_dialect_parity.py` looked for a table's `PARTITIONED BY` clause in the 400 characters after its column list without stopping at the end of the statement, so a table with no partition clause was given the partition column of the table after it. It now stops at the semicolon. On `main` as it was, the validator's result is the same before and after; the bug showed when a partitioned table was placed after an unpartitioned one in the Hive file.

### Ontology

- Scope is 92 concepts (decided 2026-12-18): `multileg_quote` and `rfq` join the 90. The quote hub was approved as a new concept; the RFQ hub follows from keying the RFQ on `RFQID`, since a link needs a hub at each end. The core module has 103 classes (92 concepts and 11 Data Vault links), from 99.
- Three hand-written tables got rows for the two concepts: `concept_alignment.csv` (`multileg_quote` has no FIBO or Commons match; `rfq` is a close match to `Request`, since a row is a reference to a request and the request itself is not reported to CAT), `standards_alignment.csv` (following the rows for `quote_event` and `quote_request`) and `hub_keys.csv` (each key quoted from the hub's table comment). All are `[INFERRED]`, as the rest of those tables are. The 35 subclass matches are unchanged.
- Everything generated under `ontology/` is regenerated. Four counts pinned in the generators' tests are updated to what the model now has: mixed-case declared names 8 to 11, hubs with a key 7 to 9, classes 99 to 103, core-hub references 8 to 10.

### Not changed

- Gold, `dlt_fact_multileg_option_events.py` and the multi-leg rows of the field mapping still describe the single fact. They are the next step.
- Left as found and recorded under "Known open issues": the key date of the two hubs is a `DATE`; the event satellite keeps its earlier summary columns; `link_multileg_event` still declares a foreign key to `silver.hub_event_type`, which no file defines.

### Verification

- The column lists were generated from `cat_im_multileg_field_requirements.csv`, not typed, and one model wrote all four dialect files. A check of the finished files finds every CAT field of the order events on `sat_multileg_event_state` and every CAT field of the quote events on `sat_multileg_quote_event_state`, in each dialect.
- The Delta, Hive and Fabric Lakehouse files were parsed statement by statement with the SQL parser of Spark 4.3.0: 15 statements each, none rejected. That shows the syntax is accepted, not that the tables were created. The Fabric Warehouse file (T-SQL) was not parsed or run. Nothing was run on Databricks, Hive or Fabric.
- All nine validators pass, including cross-dialect parity for the 48 tables that appear in more than one dialect.
- `scripts/validate_ontology.py --strict` passes: OWL 2 DL profile, ELK and HermiT consistent with no unsatisfiable class, SHACL fixtures as expected. The probe with every FIBO and Commons import (`build_ontology.py --probe`) could not be completed locally: ELK, and HermiT on the schema axioms, found it consistent, but complete HermiT reasoning did not finish in 60 seconds and Konclude does not execute in the container it was run in. CI runs that probe. The generators' tests pass (extract 20, alignment 10, standards 14, taxonomy 17, ontology 19, shapes 23, mappings 20) and every `--check` reports up to date.

## [Unreleased] - Multi-leg field requirements extracted from the specification

### Added

- `primary-sources/cat_im_multileg_field_requirements.csv`: the field table of each of the 25 multi-leg events in Section 5.2 of CAT IM Technical Specifications v4.1.0r15, with their Leg Details and Aggregated Orders sub-tables. 705 rows: event code, section, table number, sequence number, field name, Include Key and PDF page. 361 rows are required (R), 248 conditional (C), 80 optional (O), and 16 are retired or reserved positions, which the specification leaves without a key. The Include Key values are those of Table 4 of the specification.
- `guardrails/validate_field_requirements.py`, a ninth validator, in CI and in the pre-commit hook. It reads the tables from the pinned PDF and requires the CSV to match row for row; `--write` regenerates the CSV. The CSV is extracted, not typed. The reader takes the text as a stream of words, so line breaks do not matter. Where a page break falls inside a row it takes the key printed at the foot of the row's first page, and where it cannot tell which key closes a row it stops instead of choosing.
- `guardrails/test_validate_field_requirements.py`, 16 tests: page breaks inside and between rows, numbers inside descriptions, sub-tables, rows without a key, the two cases where the reader must stop, and the committed files against the pinned PDF.

### Fixed

- `ddl/gold/06_cat_field_mapping.csv`: 47 of the 59 multi-leg rows were wrong while marked `VERIFIED`. The event lists were short (`deptType` was listed for MLNO alone and is carried by five events; the six leg fields were listed for four events and are carried by up to eighteen), and `required` was wrong in both directions (`underlying` was `Y` and is optional on all 25 events; `leavesQty` was `N` and is required on all six events that carry it). Each row now lists every multi-leg event whose table carries the field, and `required` is `Y` only when the Include Key is `R` on all of them. The validator enforces both. No column of the file was added or removed, and the rows of the other facts are unchanged.

### Changed

- `requirements.txt`: `pypdf>=5.1,<6.0`, from `>=4.0`. Releases before 5.1 split words in the CAT IM PDF ("Multi -Leg"), and the tables cannot be read. The validator says so if it is run on an older one.
- `CLAUDE.md`, `guardrails/README.md`, `primary-sources/SOURCES.md`: nine validators, the new file, and the commands.
- `CLAUDE.md`, "Known open issues": the entry on the multi-leg fact records the decision of 2026-12-18 to rebuild it as an order-event fact and a quote-event fact linked through the RFQ, and what the extract shows. Of the twelve fields the fact declares `NOT NULL`, only `eventTimestamp` is required on all 25 events. `orderKeyDate` and `orderID` are required on the 19 order events and are not fields of the 6 quote events, which carry `quoteKeyDate`, `quoteID` and `RFQID` instead. The fact itself is not changed here.

### Verification

- The extract was checked three ways. Against 19 cells read by eye in the PDF, including every page-break case found earlier: all agree. Against an earlier, separately written reader that works line by line and gave a key for 573 rows: all 573 agree. And by the shape checks the validator runs on every extraction: the 25 events are exactly the `ML` codes of `cat_im_event_types.csv`, every table opens with `actionType`, `errorROEID`, `firmROEID`, `type`, sequence numbers are complete, and every row but the retired and reserved positions has a key.
- The validator gives the same 705 rows on pypdf 5.1.0, 5.2.0, 5.4.0, 5.6.0, 5.7.0, 5.8.0, 5.9.0 and 6.17.0. On 4.0.0, 4.3.1 and 5.0.0 it cannot find the section.
- Run against the field mapping as it was before this change, the validator reports 47 rows. The self-tests show it reports a row whose `required` or event list is made wrong.
- All nine validators pass.

## [Unreleased] - Deterministic surrogate keys for the six SCD2 dimensions

### Added

- `dim_party_sk`, `dim_instrument_sk`, `dim_venue_sk`, `dim_account_sk`, `dim_desk_sk` and `dim_trader_sk` are now produced. No pipeline produced them before, although the DDL declares them `NOT NULL` and the three CAT fact pipelines select them. The key is deterministic (decided 2026-12-18, for referential integrity): the 64-bit xxHash of the business key and the start of the version. The same version gets the same key on every run and after a full rebuild, so a fact row keeps pointing at the version it was loaded against. An identity column would be reassigned by a rebuild, and cannot be written the same way in the four dialects.
- In each of the six dimension notebooks, `apply_changes` now writes the version history to `dim_<name>_scd2`, and `dim_<name>` is published from it with the key. The key is set after `apply_changes` because `__START_AT` is fixed for the life of a version; a column set before it is either tracked, and then every change record starts a new version, or untracked, and then it is overwritten in place. A timestamp start is hashed as microseconds since the epoch, so the session time zone does not change the key. A missing business key or start gives no key, and a `NOT NULL` expectation on the published dimension then stops the pipeline.
- `dlt-pipelines/tests/test_surrogate_keys.py`, 24 tests: the six notebooks carry the same key code and each publishes its dimension through it; the key is deterministic, independent of the session time zone, different for each version and business key, free of collisions over 200,000 versions, and NULL when a part is missing; and in Gold every dimension row has a key that no other row shares.
- `ddl/gold/01_dim_tables.sql`: a `PRIMARY KEY` on each of the eight dimensions, which a foreign key's parent needs on Databricks, and a comment on the six keys saying what they are. No column changed. `ontology/extract/tables.csv` is regenerated; only the line numbers of seven tables moved, and the other ontology generators report nothing stale.

### Changed

- `ddl/gold/05_etl_silver_to_gold.md`, Section 2.2, states the key rule; its `MERGE` example used `monotonically_increasing_id`.
- `CLAUDE.md`, "Known open issues": the surrogate-key entry is replaced by the decision. Two entries are added for what was found and not changed: the dimension notebooks read `pit_*` columns the Silver DDL does not define and set neither `effective_end_date` nor `is_current`; and the Fabric Warehouse variant declares no primary keys.

### Not changed

- The facts' own row keys, and `dim_date` and `dim_event_type`, whose keys are already fixed values.
- `date_sk` and `event_type_sk` are still `BIGINT` on the per-product facts and `INT` on the dimensions.

### Verification

- Run locally on PySpark 4.3.0. `test_surrogate_keys.py`: 24 of 24 pass. The whole of `dlt-pipelines/tests/` on empty Gold tables built from the DDL column lists: 148 of 149 pass; the one failure is the 99-row seed check on an empty `dim_event_type`, as before.
- Each of the six notebooks was loaded with a stub `dlt` module: it creates and applies changes to `dim_<name>_scd2`, and its published `dim_<name>` returns a distinct, non-null key for two versions of one business key.
- Not run on Databricks. That a notebook can batch-read its own `apply_changes` target with `dlt.read` is assumed, not shown by a run. Collision odds for a 64-bit hash are about n squared over 2 to the 65th: about 3 in 100 million for a million versions.
- All eight validators pass, and `guardrails/test__ddl_parser.py` passes. The ontology checks CI runs with `--check` (`extract_model`, `extract_code_lists`, `align_standards`, `build_ontology`, `build_shapes`, `build_mappings`, `build_taxonomy`, `align_concepts`) all report up to date.

## [Unreleased] - Foreign keys to the dimensions name the dimensions' key columns

### Fixed

- The Gold facts for equity, options, multi-leg and CAIS declared foreign keys to `gold.dim_party (party_sk)`, `gold.dim_event_type (event_type_sk)` and `gold.dim_instrument (instrument_sk)`. The dimensions name those columns `dim_party_sk`, `dim_event_type_sk` and `dim_instrument_sk`. The dimensions' names are kept (decided 2026-12-18) and the 26 `REFERENCES` clauses now use them: 12 in `ddl/equity/02_equity_gold_delta.sql`, 9 in `ddl/option/02_option_gold_delta.sql`, 3 in `ddl/multileg/02_multileg_gold_delta.sql` and 2 in `ddl/cais/02_cais_gold_delta.sql`. Only the Delta files declare foreign keys. No column was renamed, added or removed; the facts' own columns keep their names.

### Not fixed

- The constraints still cannot be created on Databricks as written. The dimensions declare no `PRIMARY KEY`, and a foreign key must reference a primary key or unique constraint. `date_sk` and `event_type_sk` are `BIGINT` on the facts and `INT` on `dim_date` and `dim_event_type`, and the types of a foreign key and its parent column must match. Both rules are in the Azure Databricks documentation, "Constraints on Azure Databricks" (https://learn.microsoft.com/azure/databricks/tables/constraints), read 2026-12-18. The same page says primary and foreign keys are informational and not enforced, so referential integrity rests on the pipelines and on `dlt-pipelines/tests/test_referential_integrity.py`, not on these constraints.
- Two foreign keys, on `link_option_event` and `link_multileg_event`, reference `silver.hub_event_type`, which no DDL file defines.
- Found while scoping the Silver extension for multi-leg, and recorded under "Known open issues": ten of the twelve `NOT NULL` CAT fields on `fact_multileg_option_events` are carried by only some of the 25 multi-leg events, and the per-event lists for that fact in `ddl/gold/06_cat_field_mapping.csv` are shorter than the specification's. Checked against CAT IM Technical Specifications v4.1.0r15, Section 5.2: `deptType` appears on PDF pages 287, 302, 304, 307 and 312 of pages 285 to 357, which are the tables of Sections 5.2.1, 5.2.3, 5.2.4.1, 5.2.4.2 and 5.2.4.4.

### Verification

- A script resolved every `REFERENCES` clause under `ddl/` against the tables and columns the DDL defines. Before the change 26 named a column that does not exist and 2 a table that does not exist; after it, only those 2 remain.
- All eight validators pass. `scripts/extract_model.py --check` reports `ontology/extract/` up to date.
- Not run on Databricks; Spark outside Databricks does not create these constraints.

## [Unreleased] - Action type on the Gold event facts; corrections held as current state

### Fixed

- The equity Gold fact `fact_order_events` allowed `action_type IN ('NEW','FRC','RPR')`. `FRC` does not occur anywhere in CAT IM Technical Specifications v4.1.0r15. The specification's values are `NEW`, `RPR` (Section 7.6.1), `COR` (Section 7.6.2: "A firm initiated correction record must contain the actionType 'COR'") and `DEL` (Section 7.6.3). The `CHECK` is now `('NEW','COR','RPR')` in `ddl/equity/02_equity_gold_delta.sql`, `05_equity_gold_fabric_lakehouse.sql` and `06_equity_gold_fabric_warehouse.sql`, and the comment in `04_equity_gold_hive.sql` is corrected. The description of the `action_type` row in `ddl/gold/06_cat_field_mapping.csv`, which was tagged VERIFIED, is corrected too.
- `guardrails/validate_check_constraints.py` listed `action_type` as an unmapped internal enum, with a comment giving the values as NEW, FRC, RPR, so the wrong value was never checked. It is now mapped to a primary-source list and checked.

### Added

- `primary-sources/cat_im_action_types.csv`: the four `actionType` values with section and description. `guardrails/validate_event_taxonomy.py` now checks it against the `actionType` values used in the specification's record examples and fails on a value the specification does not use.
- `action_type` (required) and `error_roe_id` on `fact_cat_order_events`, `fact_cat_allocations` and `fact_cat_quotes`, in `ddl/gold/02_fact_tables.sql` and `ddl/gold/08_fabric_warehouse_variant.sql`. The Delta file adds three `CHECK` constraints per fact: `action_type IN ('NEW','COR','RPR')`, a repair must have an `error_roe_id`, and a new record must not. The last two are from the `errorROEID` row of the event field tables: "Required when actionType is 'RPR'. Must be blank when actionType is 'NEW'".
- Two Gold tests in `dlt-pipelines/tests/test_fact_quality_gates.py`: `test_action_type_is_a_stored_cat_action_type` and `test_error_roe_id_agrees_with_action_type`.
- A `cat_action_type` scheme in the ontology taxonomy, built by `scripts/build_taxonomy.py` from the new CSV. It replaces the `action_type` scheme that was read from the `CHECK` constraint and held `FRC`.

### Changed

- Corrections are held as current state (owner decision, 2026-12-17). `dlt_fact_cat_order_events.py`, `dlt_fact_cat_allocations.py` and `dlt_fact_cat_quotes.py` no longer append every row. Each now streams the Silver detail satellite, one row per submitted version, and maintains the fact with `dlt.apply_changes` (SCD type 1) on `(event_date, dim_party_sk, firm_roe_id)`: `NEW` inserts, `COR` and `RPR` replace the row, `DEL` removes it. Versions are ordered by the satellite's `load_date`. Earlier versions remain in Silver and in each fact's change data feed.
- The pipelines' quality gates now check the action type and the `error_roe_id` rules, and exempt delete instructions from the rules about fields a delete does not carry.
- `ddl/gold/05_etl_silver_to_gold.md` Section 3.1 describes the model, what Silver must supply, and the limits. The open points it listed are closed or moved to the limits.
- Generated ontology files regenerated: `ontology/extract/` and `ontology/taxonomy/`, and `ontology/ontology/cat-taxonomy.ttl`.

### Limits

- Not run on Databricks. `dlt.apply_changes` was emulated in the local test.
- The Silver tables the fact pipelines read are not defined in `ddl/dv2/`. The pipelines require `action_type`, `error_roe_id` and `load_date` on the detail satellites, one row per submitted version, and a `DEL` row that carries the firmROEID.
- A repair that changes the firmROEID or the event date is not matched to the record it repairs; matching on `errorROEID` is not implemented.
- The timing rules of Section 7.6 (T+3, T+4) and file deletion (Section 7.6.4) are not modelled.
- The option, multi-leg and CAIS facts are unchanged.

### Verification

- `FRC`: a search of the full text of the pinned PDF finds it on no page. The `actionType` values in the specification's JSON record examples are COR, DEL, NEW and RPR.
- All eight guardrail validators pass. Before the DDL fix, `validate_check_constraints.py` with the new mapping failed on the three equity files that held `FRC`.
- The three fact pipelines were run locally on PySpark 4.3.0 with a stubbed `dlt` module and fake Silver tables. Each was given 12 submitted versions of six records: a correction, a delete, a delete followed by reuse of the firmROEID, a repair, a correction that arrives before the original, and an untouched record. Each produced the five expected rows with the expected action type, value and `error_roe_id`, and every quality gate passed. A repair without an `error_roe_id`, a new record with one, and the action type `FRC` were each rejected by the intended gate.
- The emulated output was loaded into Gold tables built from the DDL, and the repository's own tests for action type, firmROEID format and uniqueness, surrogate keys and point-in-time correctness passed on it (62 tests).
- The ontology generators and their tests pass, `extract_model.py --check` is up to date, and `validate_ontology.py --strict` passes.
## [Unreleased] - Make the multi-leg lifecycle view resolve against the Gold dimensions

### Fixed

- `vw_multileg_option_lifecycle`, in `ddl/multileg/02_multileg_gold_delta.sql`, `04_multileg_fabric_warehouse.sql`, `05_multileg_gold_fabric_lakehouse.sql` and `06_multileg_gold_hive.sql`, joined and selected seven dimension columns the Gold DDL does not define. The same change is made in all four files:
  - the joins use the dimensions' keys: `h.party_sk = p.dim_party_sk`, `h.event_type_sk = et.dim_event_type_sk`, `l.instrument_sk = i.dim_instrument_sk`;
  - `p.party_bk` is `p.party_id_bk AS party_bk`, `et.event_code` is `et.cat_event_code AS event_code`, and `i.instrument_bk AS leg_instrument` is `i.instrument_id_bk AS leg_instrument`, so those three output columns keep their names;
  - `p.legal_name AS party_name` is removed, as in the Gold consumption views: `dim_party` has no name column.
- No table changed. The fact's own columns (`party_sk`, `event_type_sk`, `instrument_sk`) are as they were.

### Not changed

- `dlt_fact_multileg_option_events.py`. It was to be fixed with the view, but it cannot be made to run by a code change alone. It joins the dimensions on columns they do not have, produces 24 of the 76 columns of `fact_multileg_option_events` (12 of the 51 it leaves out are `NOT NULL` with no column in the Silver multi-leg tables to read them from), and reads a `multileg_event_sk` that nothing generates. The entry under "Known open issues" in `CLAUDE.md` now says this; it said only that the notebook used `dlt.read(...)`.
- Two things found on the way and added to "Known open issues": no pipeline generates a surrogate key, including the `dim_*_sk` keys the three CAT fact pipelines select; and the Gold facts for equity, options, multi-leg and CAIS declare foreign keys to dimension columns named `party_sk`, `event_type_sk` and `instrument_sk`, which the dimensions name `dim_party_sk`, `dim_event_type_sk` and `dim_instrument_sk`.

### Verification

- Run locally on PySpark 4.3.0. The Gold dimensions and the two multi-leg facts were created from the column lists in `ddl/gold/01_dim_tables.sql` and `ddl/multileg/02_multileg_gold_delta.sql`, with one party, one event type, two instruments, one event and two legs. Before the change the view from each of the four files failed on `p.party_sk`. After it, each is created and returns the two leg rows with the party key, event code, event name and instrument key expected.
- The view text of the Hive and Fabric Warehouse files was run as Spark SQL, with the `CREATE` line replaced. That shows the columns resolve; it does not show that Hive or T-SQL accept the statement. Not run on Databricks, Hive or Fabric.
- The column counts are from a script that compares the notebook's select list with the DDL's column list.
- All eight validators pass; `scripts/extract_model.py --check` reports `ontology/extract/` up to date.

## [Unreleased] - Correct the MEOJ "correction" comments and the documented merge key

### Fixed

- MEOJ was described as a correction. It is the Order Adjusted event, CAT IM Technical Specifications v4.1.0r15 Section 4.8: "Used to report simple order modifications including changes to the price or quantity of the order". Corrections are reported with the `actionType` field (Section 7.6): `RPR` repairs a record that drew a CAT error, `COR` is a firm initiated correction that must "assign the firmROEID equal to the firmROEID of the original submission", and `DEL` deletes a record. Corrected in:
  - `ddl/gold/02_fact_tables.sql`: the comments on `fact_cat_order_events.original_event_ref` and `correction_reason`. Comment text only; no column changed.
  - `ddl/gold/04_consumption_views.sql`: the header comment of `v_cat_order_reconstruction`.
  - `dlt-pipelines/fact_pipelines/dlt_fact_cat_order_events.py`: the comment above the target table, which said "CAT corrections are NEW events".
  - `diagrams/mermaid/trade_lifecycle_state.mmd` and `trade_lifecycle_sequence.mmd`: the label "MEOJ / MEOC correction" is now "COR / RPR / DEL record". MEOC is Order Cancelled (Section 4.9), also not a correction.
- `ddl/gold/05_etl_silver_to_gold.md` gave the fact merge key as `(firm_roe_id, cat_event_code, event_date)`. The specification's rule is that firmROEID is unique for the Event Date and CAT Reporter IMID (Section 2.3.3), whatever the event type. The documented key is now `(event_date, reporter IMID, firm_roe_id)`, with `dim_party_sk` standing for the reporter in the `MERGE`, in Sections 3.1 and 7. This matches `test_firm_roe_id_unique_per_event_date_and_reporter_imid`.

### Changed

- `ddl/gold/05_etl_silver_to_gold.md` Section 3.1 now explains the key, describes how the specification reports corrections, and lists what is still open.
- `CLAUDE.md`: the gap is added to "Known open issues".

### Not changed

- No table, column, constraint or pipeline logic. The `original_event_ref` and `correction_reason` columns stay; no CAT IM field corresponds to either, and their comments now say so.
- The model still cannot represent a correction: the three event facts have no `action_type` column, the fact pipelines are append-only and do not implement the documented `MERGE`, and the `WHEN MATCHED` condition compares `event_timestamp`, which a correction need not change. These are listed as open points in Section 3.1 and need a design decision.

### Verification

- Each statement about the specification was read from the pinned PDF in this change: Sections 2.3.3, 4.8, 4.9, 7.6, 7.6.1, 7.6.2 and 7.6.3, and the `actionType` row of the event field tables.
- All eight guardrail validators pass, `scripts/extract_model.py --check` reports the ontology extract up to date, and the two edited Mermaid diagrams render with mermaid-cli.
## [Unreleased] - Diagrams and seed registry brought in line with the DDL and the pipelines

### Fixed

- `diagrams/mermaid/reference_tables_er.mmd`, `diagrams/mermaid/regulatory_reporting_er.mmd` and `diagrams/drawio/regulatory_reporting.drawio` showed `ref_cat_event_type` with columns the DDL does not have. They now show the DDL's names: `cat_event_type_code`, `cat_event_type_name`, `phase` and `is_active` in place of `cat_event_code`, `event_name`, `event_phase` and `active_flag`. `submission_file_type` is not a column of `ref_cat_event_type` (it is on `dim_event_type`), so its place is taken by `category`, which is. `phase` and `category` are shown as STRING, as the DDL types them.
- `ref-data-pipelines/configs/source_registry.json`: ten entries gave a `seed_file` under `ingestion/seeds/`, a folder that is not in the repository. Each now says where its pipeline reads the rows from, in two new fields, `seed_source` and `seed_location`. Six are seed views in the pipeline code (`ref_order_type`, `ref_time_in_force`, `ref_handling_instruction`, `ref_day_count`, `ref_party_role`, `ref_instrument_type`). Four are folders read with Auto Loader (`ref_cfi_category`, `ref_settlement_venue`, `ref_regulator`, `ref_tax_jurisdiction`). The earlier note in `CLAUDE.md`, that all ten hold their rows inline, was wrong for those four. `seed_file` now always names a file that exists. Registry version 1.2.0.

### Changed

- `CLAUDE.md`: both items are removed from "Known open issues".

### Verification

- Every `seed_location` was checked against the code by script: the named seed view exists in the named pipeline file, or the named constant and subfolder are the path that file loads. Every remaining `seed_file` exists.
- All eight validators pass, including `validate_diagrams.py`. The Mermaid and draw.io files were not rendered.
- No code reads the registry, so nothing was run against it.

## [Unreleased] - Make the Gold consumption views resolve against the Gold DDL

### Fixed

- `ddl/gold/04_consumption_views.sql`: `v_cat_order_reconstruction` and `v_cat_best_execution_audit` selected `dim_party.legal_name`, a column `dim_party` does not have in either dialect and `dlt_dim_party.py` does not produce. The two output columns, `reporting_firm_name` and `executing_firm_name`, are removed. Nothing else in the repository reads them. The firm is still identified in both views by `cat_imid`, and in the first also by `party_id_bk`.
- The same file: `ROW_NUMBER OVER (` in `v_cat_order_reconstruction` had lost its call parentheses and did not parse. It is `ROW_NUMBER() OVER (` again.

### Not changed

- No name column is added to `dim_party`. Silver has one, `sat_party_details.party_name`, but bringing it to Gold is a DDL change in both dialects and a pipeline change, and `dim_party` also holds natural persons. That is an owner decision.
- `vw_multileg_option_lifecycle` in the four `ddl/multileg/` Gold files also selects `dim_party.legal_name`, and six more columns the Gold dimensions do not define. Removing one of seven would not make it work, so it is left as it is and recorded under "Known open issues" in `CLAUDE.md`.

### Verification

- Run locally on PySpark 4.3.0 against Gold tables created from the column lists in `ddl/gold/01_dim_tables.sql`, `02_fact_tables.sql` and `03_operational_tables.sql`. Before the change `v_cat_order_reconstruction` failed to parse and `v_cat_best_execution_audit` failed on `p.legal_name`. After it, all three views in the file are created.
- The Spark SQL dialect only. Not run on Databricks, Hive or Fabric; the file has no other dialect copy.

## [Unreleased] - Check that the reporting firm of a CAT event has a CAT IMID

### Added

- `dlt-pipelines/tests/test_referential_integrity.py::test_reporting_firm_has_cat_imid`, over the three event facts: every `dim_party_sk` on a fact must be a `dim_party` row with a `cat_imid`. It adds to `test_firm_roe_id_is_well_formed` (the entry below), which checks the identifier itself; the existing tests check that the firm resolves, not that it can be named to CAT.
- [VERIFIED] The CATReporterIMID "identifies the Industry Member whose data is represented in the CAT Event" (CAT IM Technical Specifications v4.1.0r15, Section 2.4.1.1, PDF page 43).
- [INFERRED] The rule follows from that section and from the model, where the fact's `dim_party_sk` is the reporting firm and `v_cat_order_reconstruction` reads the reporting IMID from `dim_party.cat_imid`. The specification does not state it in these words.
- `fact_cat_customer_records` is not in the test: it is a CAIS snapshot and its DDL does not say that `dim_party_sk` is the reporting firm.

### Changed

- `CLAUDE.md`, "Known open issues": two items added and not otherwise acted on. The event facts have no CAT Reporter IMID column, while Section 2.4.1 says most Industry Members have several IMIDs. The source of `fact_cat_customer_records.firm_roe_id` is not established: the pinned CAIS specification does not use the term `firmROEID`.

### Verification

- Run locally on PySpark 4.3.0 against Gold tables created from the column lists in `ddl/gold/01_dim_tables.sql`, `02_fact_tables.sql` and `03_operational_tables.sql`. The test passes on empty tables and on rows whose reporting firm has a `cat_imid`, and fails for all three facts on rows whose reporting firm has none.
- Not run on Databricks or Fabric.
- After `main` added the uniqueness test, the whole of `dlt-pipelines/tests/` on empty tables: 118 of 119 pass. The one failure is the 99-row seed check on an empty `dim_event_type`.

## [Unreleased] - Test firmROEID uniqueness per Event Date and CAT Reporter IMID

### Added

- `dlt-pipelines/tests/test_referential_integrity.py::test_firm_roe_id_unique_per_event_date_and_reporter_imid`. CAT IM Technical Specifications v4.1.0r15, Section 2.3.3: "The firmROEID must be unique for the Event Date and CAT Reporter IMID". The test fails if a `firm_roe_id` is used by more than one record for the same `event_date` and reporter IMID, and its message lists the first few offenders with the facts they sit in.
- The rule covers every record a reporter submits for a date, so `fact_cat_order_events`, `fact_cat_allocations` and `fact_cat_quotes` are checked together: one value used once in two different facts is a duplicate.
- The facts carry no reporter IMID column. The reporter is the party behind `dim_party_sk`, which each fact documents as its reporting or quoting firm, and its IMID is `dim_party.cat_imid`. Rows whose reporter has no `cat_imid` are grouped together, so a duplicate among them is still reported.
- `fact_cat_customer_records` is left out, as in the format test: its `firm_roe_id` is a CAIS submission identifier.

### Open points

- The merge key documented in `ddl/gold/05_etl_silver_to_gold.md`, `(firm_roe_id, cat_event_code, event_date)`, is looser than the specification's rule: it would admit one `firm_roe_id` under two event codes on the same date. The new test would report that. The merge key is not changed here.
- The option, multi-leg and equity Gold facts under `ddl/option/`, `ddl/multileg/` and `ddl/equity/` are not in this check. The test covers the same three facts as the rest of this test file.
- `ddl/gold/02_fact_tables.sql` and `05_etl_silver_to_gold.md` describe MEOJ as a correction. `primary-sources/cat_im_event_types.csv` lists MEOJ as Order Adjusted, Section 4.8. Those comments are not changed here.

### Verification

- Run locally on PySpark 4.3.0 against Gold tables built from the column lists in `ddl/gold/`. The test passes on empty tables, and when an identifier is reused by a different reporter or on a different date. It fails for a duplicate within one fact, for the same identifier in two facts, for the same identifier under two `dim_party` versions that share an IMID, and for a duplicate among reporters with no IMID. Not run on Databricks.

## [Unreleased] - Replace the firm_roe_id test that joined to dim_party

### Fixed

- `dlt-pipelines/tests/test_referential_integrity.py::test_firm_roe_id_registered_in_dim_party` joined the facts to `dim_party` on `firm_roe_id`. `dim_party` has no such column, in the DDL or in `dlt_dim_party.py`, so the test failed with an unresolved-column error for all four facts. The model is right and the test was wrong: firmROEID identifies a record, not a firm. CAT IM Technical Specifications v4.1.0r15, Section 2.3.3, calls it "the internal identifier assigned by the Industry Member to uniquely represent a record in CAT".

### Changed

- The test is replaced by `test_firm_roe_id_is_well_formed`, which checks what Section 2.3.3 and the event field tables state: the value is at most 64 characters (`Text (64)`), is formatted `<Event Date>_<firm ROE Identifier>`, and its date part is the date of the event ("Event Date must represent the date portion of the eventTimestamp reported in the record"). It runs on the three event facts. `fact_cat_customer_records` is left out because its `firm_roe_id` is a CAIS submission identifier.
- What the old test's comment asked for, that the reporting firm exists in `dim_party` and was effective on the event date, is already covered by `test_sk_resolves_to_dim` and `test_point_in_time_correctness` through `dim_party_sk`.

### Not covered

- The specification also requires firmROEID to be unique for the Event Date and CAT Reporter IMID. That is not tested: the facts carry no reporter IMID column, and `ddl/gold/05_etl_silver_to_gold.md` models corrections as new events, so how uniqueness should be expressed in Gold is a design question.

### Verification

- Run locally on PySpark 4.3.0 against Gold tables built from the column lists in `ddl/gold/`. The new test passes on empty tables and on valid rows, including a 64-character value, and fails for each of four bad rows: a date prefix that is not the event date, no date prefix, an empty identifier, and 65 characters. Not run on Databricks.

## [Unreleased] - Restore missing call parentheses in pipelines and tests

### Fixed

- 179 calls had lost their `()` and were references to a class or method instead of calls: 63 PySpark type constructors (`StringType`, `BooleanType`, `DateType`, `IntegerType`), 19 `F.current_date`, 55 `.count`, 16 `.distinct`, 21 `.isNull` / `.isNotNull`, 4 `.collect` and 1 `dict.items`. The files parsed, so `validate_python_syntax.py` passed, but they failed when run. Fixed in the five reference pipelines `dlt_ref_fix_enums.py`, `dlt_ref_firm_taxonomy.py`, `dlt_ref_isda_conventions.py`, `dlt_ref_industry.py` and `dlt_ref_iso_codes.py`, in the three files under `dlt-pipelines/tests/`, and in `dlt_dim_date.py` and `dlt_dim_instrument.py`. No other change was made to these files.

### Changed

- `ontology/ontology/cat-taxonomy.ttl`, `ontology/taxonomy/P2_TAXONOMY_REPORT.md` and `ontology/taxonomy/schemes.csv` regenerated with `scripts/build_taxonomy.py`. They record the SHA-256 of the pipeline files the seed lists are read from; only those six hash values changed.

### Verification

- The sites were found from the syntax tree (an attribute or type name that is not the function of a call), not by text search. After the fix the same scan finds none in `dlt-pipelines/` or `ref-data-pipelines/`.
- Run locally on PySpark 4.3.0 with a stubbed `dlt` module. Before the fix, three of the five reference pipelines failed on import and all 116 tests in `dlt-pipelines/tests/` failed. After it, all five load; the three seed-based pipelines build their views with the expected row counts (25, 8 and 3 FIX rows, 22 and 31 firm rows, 15 day-count rows); and the two feed-based pipelines build every view against an empty stand-in source, since Auto Loader is not available outside Databricks.
- `dlt-pipelines/tests/` run against empty Gold tables created from the column lists in `ddl/gold/`: 111 of 116 pass. One failure is the 99-row seed check on an empty `dim_event_type`. The other four are `test_firm_roe_id_registered_in_dim_party`, which reads a `dim_party.firm_roe_id` column that the DDL and the pipeline do not have; that is a separate defect and is not changed here.
- Not run on Databricks. The two dimension pipelines were not executed locally; their five fixes were checked by reading.

## [Unreleased] - Ontology P5: mapping

### Added

- `scripts/build_mappings.py` generates `ontology/mapping/cat-core-r2rml.ttl`, the physical mapping in W3C R2RML: 115 triples maps that place the 99 classes and 1,499 properties on 111 tables. The tables and columns come from the property list of the core module, the identifiers from the keys of P4.
- Identifiers are relative IRIs, resolved against the base IRI the processor is given. An entity is identified by its primary key (77), a subtype by its parent's identifier (6), a hub concept (7) or link (9) by its hash key.
- 1,313 properties are mapped as a column, 170 as a template on the key the column holds, 8 as a join to a reference table (every version of the code), and 8 as a join through a hub of the core Data Vault.
- `scripts/r2rml_lite.py`: an evaluator for the subset of R2RML the mapping uses, for the tests.
- `scripts/test_build_mappings.py`, 20 tests. The round trip turns the records of the two valid fixtures into table rows, runs them through the mapping and requires the fixtures back, for every property. It then breaks the mapping four ways and requires each break to be caught. What the mapping produces must satisfy the SHACL shapes.
- Three crosswalks, each read from a source file and checked:
  - `order_type_translation.csv`: the 25 order types of the firm as CAT `orderType` values. Four are stated by the specification, three are read from its wording, and 18 follow from the price rule alone. Six carry a CAT `handlingInstructions` code.
  - `class_cat_events.csv`: the CAT event types the entity catalog names for nine entities, 47 statements, checked against the 99 event types.
  - `fix_tags.csv`: the 73 rows of `docs/fix_tag_mappings.csv`, checked against the model's columns and the pinned FIX field names.
- `ontology/mapping/cat_spec_quotes.csv` and `order_type_to_cat.csv`, written by hand: nine passages of the pinned CAT IM specification with their PDF pages, and what they say about an order type. The generator fails if a quote is not on its page.
- `primary-sources/fix_field_names.csv` (6,205 fields of FIX Latest) and `fix42_field_names.csv` (405 fields of FIX 4.2): tag number and name, extracted from the two Orchestra files already pinned. No new download.
- `scripts/extract_model.py` writes `core_hubs.csv` (the 23 hubs of the core Data Vault: hash key, business key column and its comment) and keeps each hub column's name as the DDL writes it (`declared_name`); eight are in mixed case.

### Changed

- `.github/workflows/ontology-ci.yml` runs the mapping tests and fails if the mapping is stale. It now installs `pypdf`, which the specification quotes need, and also runs when a file under `ref-data-pipelines/` or `dlt-pipelines/` changes: the taxonomy and the mapping read those files, and a pipeline-only change could leave them stale unnoticed.
- `CLAUDE.md` records the P5 decisions.

### Verified against the pinned specification

- CAT IM Technical Specifications v4.1.0r15. `orderType` allows `CAB`, `LMT` and `MKT` (Appendix G, PDF page 471). A stop order is reported as `MKT` and a stop limit order as `LMT`, each with the handling instruction `STOP` (section 3.5.1, Table 14, PDF page 80). A price is required when `orderType` is `LMT` and must be blank when it is `MKT` (section 4.1, Table 16, field 19, PDF page 89). The handling instructions `MOC`, `LOC`, `MTL`, `PEG` and `ALG` are defined in Appendix G (PDF pages 462 and 464).

### Found, not changed

- The translation is not applied: `dlt_fact_cat_order_events.py` still copies the firm's order type into the column mapped to CAT `orderType`.
- `ddl/dv2/dv2_mapping.md` gives the business key of `hub_instrument`, `hub_venue` and `hub_party` as the entity's own key. The hub DDL comments give ISIN, MIC and LEI. Eight references in the mapping depend on which is right.
- The Gold pipelines read 40 Silver tables, 13 of which no DDL file defines, so a CAT field cannot be followed from Gold to a property.
- `docs/fix_tag_mappings.csv`: 25 of 73 rows name a column the model does not have, and three rows have the wrong tag number (704, 728, 751).
- `docs/entity_catalog_expanded.md` names three codes that are not CAT IM event types: `EOA`, `EOC`, `EOM`.

## [Unreleased] - Model: known mismatches corrected before P5

Comments and one pipeline list only. No column, type or constraint changed.

### Changed

- ISO 20022 names. The `legal_entity` comment said "ISO 20022 LegalEntity" and the `party_role` comment "ISO 20022 PartyRole". The ISO 20022 data dictionary (release 2026-09-04) has no business component of either name. They now say `Organisation` and `Role`, the components the second alignment pass found. Seven DDL files.
- Order type. The comments on `order_event.order_type` and `order_leg.leg_order_type` listed `MKT`, `LMT`, `STP` and others. The reference table that enforces the column, and the pipeline that loads it, hold `MARKET`, `LIMIT`, `STOP`. The comments now give the reference codes. Six DDL files. The Data Vault satellite comment said `PEG | MOC`; it now says `PEGGED | MARKET_ON_CLOSE`. Three DDL files.
- Settlement venue. The comment on `settlement_instruction.settlement_venue` said `FED` and `CDS (Canada)`; the reference table's codes are `FED_RESERVE` and `CDS_CANADA`. Six DDL files.
- Day count. The comment on `fixed_income_attributes.day_count_convention` said `ACT_365L`; the pipeline's code is `ACT_365_L`. Seven DDL files.
- Ten statements in reference-table comments named a column the model does not have. Six DDL files each.
  - `ref_cfi_category`: `instrument.cfi_code` is `instrument_classification.cfi_code`.
  - `ref_country`: `party.country_of_incorporation` is `legal_entity.incorporation_country`; `address.country_code` is `party_address.country_code`; `tax_jurisdiction.country_code` is `ref_tax_jurisdiction.country_code`.
  - `ref_credit_rating_scale`: `party.credit_rating` is `party_credit_rating.rating`; `instrument.credit_rating` is `fixed_income_attributes.credit_rating`.
  - `ref_entity_legal_form`: `party.legal_form_elf_code` is `legal_entity.entity_legal_form`.
  - `ref_regulator`: `regulatory_report.regulator_code` is `party_regulatory_status.regulator_code`, whose own comment states the foreign key.
  - Removed, because the model has no column of that meaning: `order_request.requested_order_type` (from `ref_order_type`) and `party.tax_jurisdiction_code` (from `ref_tax_jurisdiction`, which now says that no column refers to it yet).
- `ref-data-pipelines/ingestion/dlt_ref_isda_conventions.py`: the FpML code of `ACT_365_L` was `ACT/365.L`, a typo for `ACT/365L` in the pinned FpML scheme. Four rows carried an FpML code the scheme does not have (`ACT/365.25`, `30U/360`, `NL/365`, `SIMPLE`); their FpML code is now empty. Every FpML code the rows carry is in the pinned scheme: 11 of 11, where it was 10 of 15.
- `scripts/build_taxonomy.py` reports a row with no standard value as "no equivalent in the standard", apart from a value that is not in the standard.
- FIX versions of the order types. Eight of the 25 order types carry a FIX tag 40 value that FIX 4.4 does not have. Two more Orchestra files are pinned and extracted, `primary-sources/fix42_code_sets.csv` (29 codes) and `fixlatest_code_sets.csv` (43 codes), and each value is looked up in them. Six are FIX 4.2 values that FIX 4.4 dropped (`5`, `A`, `B`, `C`, `F`, `H`; FIX Latest marks each deprecated since FIX 4.3). One, `Q`, is only in FIX Latest. One, `Z`, is in none.
- By the owner's decision of 2026-12-14, the order type `ALGO` carries no FIX value, where it carried `Z`. It is the firm's own order type, and no FIX version has a tag 40 value for it.
- By the owner's decision of 2026-12-14, the comment on `instrument.instrument_type` gives instrument types of `ref_instrument_type` (`COMMON_STOCK`, `ETF`, `CORPORATE_BOND` and others), where it listed eight asset classes of which six are not in the list. Seven DDL files.
- `dlt_ref_fix_enums.py`: each order-type row now carries the FIX version that has its value (17 FIX 4.4, 6 FIX 4.2, 1 FIX Latest; `ALGO` has none), and `ref_order_type.source_version` is set from it, where it was "FIX 4.4 SP2" for every row. `build_taxonomy.py` fails if a row's version is not the one the pinned files give. The comment on `ref_order_type.fix_tag_40_value` no longer says every value is FIX 4.4. Six DDL files.
- `ontology/alignment/second_pass/standards_alignment.csv`: the two rationales that said the DDL named a component that does not exist.

### Verified against the pinned specification

- The CAT field `orderType` allows `CAB`, `LMT` and `MKT` (CAT IM Technical Specifications v4.1.0r15, data dictionary entry for `orderType`; section 3.5.1 requires `MKT` for a stop order and `LMT` for a stop limit order). The Silver column `order_event.order_type` is not that field: it holds the firm's order type, which has stop, pegged and algorithmic types that CAT reports through `handlingInstructions`. So the specification does not decide between the two sets of firm codes, and the comment was changed to match the reference table.

### Still open: needs an owner

- `party_role.role_type`: its comment names nine roles that the pipeline's party-role list does not have. Left as it is for now, by the owner's decision.
- Gold `order_type` is mapped to the CAT field `orderType` in `ddl/gold/06_cat_field_mapping.csv`, and `dlt_fact_cat_order_events.py` copies the Silver value into it unchanged. The Silver value is the firm's code (`MARKET`), not a CAT value (`MKT`). The owner decided on 2026-12-14 that P5 Mapping adds the translation.
- `FIX_VERSION` in `dlt_ref_fix_enums.py` and three entries of `ref-data-pipelines/configs/source_registry.json` say "FIX 4.4 SP2". The pinned file is FIX 4.4; whether a service pack 2 of FIX 4.4 exists was not checked against a source, so the text is unchanged.

## [Unreleased] - Ontology: keys and lists closed before P5

### Added

- Every class that needed a key has one. The shapes go from 80 key shapes to 84:
  - `venue_asset_class` is keyed on `(venue_id, asset_class, effective_date)`, by the owner's decision of 2026-12-14. A violation, like every key the entity catalog states.
  - `cais_large_trader` is keyed on `large_trader_id`, by the owner's decision of 2026-12-14. A warning, like every hub business key.
  - `cais_customer` is keyed on its record ID and CAT Reporter CRD. The `--` comment on the record ID column already said "unique per CAT Reporter CRD".
  - `multileg_leg` is keyed on its parent order and `leg_seq`. The `--` comment on the hub's hash key already said what it is built from.
- `scripts/extract_model.py` keeps the `--` comment that follows a hub column (`inline_comment` in `hub_concept_attributes.csv`) and writes `hub_concept_references.csv`: the foreign keys one hub declares to another. There is one, from `hub_multileg_leg` to `hub_multileg_order`.
- `cat-core.ttl` (version 0.3.1) has one more object property, `MultilegLeg.multilegOrderHk`, built from that declared foreign key: 186 object properties.
- The `regulator` and `settlement_venue` code lists have values: the 21 and 16 codes that DDL comments name. A new status, `ddl_comment`, and a hand-written table, `ontology/taxonomy/comment_values.csv`, in which every quote is checked against the comment it is said to be in. The taxonomy has 3,906 concepts. Both lists are checked as warnings: `regulatory_hold.regulator_code` and `settlement_instruction.settlement_venue` are no longer unchecked.
- `ontology/constraints/hub_keys.csv` has a `quote_column` column: a key may quote the comment on one column of the hub instead of the table comment.
- Tests: 19 for the extract (2 more), 17 for the taxonomy (1 more), 18 for the core module (1 more), 23 for the shapes (2 more).

### Changed

- `docs/entity_catalog_expanded.md`: the primary key of `venue_asset_class` is `(venue_id, asset_class, effective_date)`, where it was `-`.
- DDL comments only, no column or type changed. The `venue_asset_class` table comment states the primary key, in all four dialect files and both split files. The `hub_cais_large_trader` comment states the business key in `ddl/cais/01_cais_silver_delta.sql`; the Hive, Fabric Lakehouse and Fabric Warehouse files say the same in a comment on `large_trader_id`.
- The evidence for a key read from the entity catalog names the right file, `docs/entity_catalog_expanded.md`.

### Corrected

- The P4 entry below gives 19 lists of allowed values. The shapes file held 21. It now holds 23.

### Still open

- The regulator and settlement venue lists are incomplete: the entity catalog gives each about 30 rows. They fill when `regulators.csv` and `settlement_venues.csv`, which the pipeline reads from storage outside the repository, are committed. The same holds for the three lists that are still empty: CFI category, credit rating scale and tax jurisdiction.

## [Unreleased] - Ontology P4: constraints (SHACL shapes)

### Added

- `scripts/build_shapes.py` generates `ontology/shapes/cat-core-shapes.ttl` from the core module's property list, the extract and the code lists: 99 node shapes (one per class), 1,498 property shapes (one per property), 80 key shapes and 19 lists of allowed values. Every constraint restates the DDL.
- Violations, for what the DDL declares: the type of every column (1,313 `sh:datatype`, among them the 212 DATE columns that have no OWL range), the class a foreign key refers to (185 `sh:class`), `NOT NULL` (751 `sh:minCount`), one value per column (1,410 `sh:maxCount`), the range of `INT`, `BIGINT` and `DECIMAL(p,s)` columns (194), the values of `CHECK` constraints (12 `sh:in`), and the uniqueness of each stated primary key (76 SPARQL constraints).
- Warnings, for what a DDL comment says: the value is a code of the list the comment names (42 property shapes), a length the comment states (3, in `ontology/constraints/format_constraints.csv`), and a hub's business key (4, in `ontology/constraints/hub_keys.csv`). The generator checks each quoted comment against the DDL.
- The country, currency and market code lists are read from the vendored LCC and FIBO files (249, 163 and 2,883 codes) and checked as warnings, because they are snapshots.
- `ontology/constraints/`: `property_shapes.csv`, `keys.csv`, `value_lists.csv`, `fixtures.csv`, `P4_CONSTRAINTS_REPORT.md`, and a README with the rules and the P4 gate.
- Eleven generated fixtures in `ontology/validation/sample_data/`: two valid data sets with one record of every class (required columns only, and every column), seven invalid fixtures and two warning fixtures, each breaking one kind of constraint.
- `scripts/test_build_shapes.py`, 21 tests. Each fixture must raise exactly the constraint, record and property it promises. Four bulk tests break every constraint of one kind at once and compare the violations with the list of shapes, so a shape that enforced nothing would be found.

### Changed

- `scripts/validate_ontology.py`, SHACL step:
  - No RDFS inference. With it, an `rdfs:range` made whatever a property pointed at a member of the expected class, so a reference to the wrong class could never fail.
  - Results are judged by severity. A `valid*` fixture must raise nothing, an `invalid*` fixture must raise a violation, and a new `warning*` fixture must raise a warning and no violation. Results nested as `sh:detail` are not counted.
  - The shapes are checked against the SHACL shapes for SHACL once, not once per fixture. A long `sh:in` list is checked in one pass and shortened in the copy given to that check, which is quadratic in the length of a list and did not finish on lists of 3,000 codes.
- `scripts/test_validate_ontology.py`: five more tests, for the warning rules, a wrong reference where the ontology states a range, and long and malformed value lists.
- The hand-written starter shapes and the four hand-written fixtures are replaced by the generated ones.
- `.github/workflows/ontology-ci.yml` runs the shape tests and fails if the shapes, reports or fixtures are stale. `CLAUDE.md` records the P4 decisions.

### Rules worth knowing

- A column that comes from a Data Vault satellite gets a type and a value list but no "required" or "one value", even when the satellite says `NOT NULL`: a hub may have no row in a satellite, or several. 88 property shapes are of this kind.
- A key has a shape of its own, because SHACL takes severity from the shape, not from the constraint.

### Not expressed

- The scale of a DECIMAL; the values behind a foreign key to a reference table; columns tied to the two lists that have no values (`regulator`, `settlement_venue`).
- Nineteen classes have no key. Four of them need an owner: `venue_asset_class`, and the hubs `cais_customer`, `cais_large_trader` and `multileg_leg`.

## [Unreleased] - Ontology: open gate items closed before P4

### Added

- Data Vault links as relationship classes. `scripts/extract_model.py` now writes `hub_link_references.csv` and `hub_link_attributes.csv`, and `scripts/build_ontology.py` gives each of the nine links a class, an object property for each key column that names a hub (22), and datatype properties for its own columns (46). The core module has 99 classes, 1,313 datatype properties and 185 object properties, and its version IRI is `https://w3id.org/cat-tlc/0.3.0/`.
- Code lists on columns. 64 properties now name the concept scheme their values come from, each with its evidence: 8 stated foreign keys, 12 `CHECK` constraints (which also name the collection of values the column allows), and 44 read from DDL comments. `ontology/core/code_column_links.csv` is written by hand and quotes the words in the DDL comment that support each of the 44; the generator rejects a quote it cannot find, and fails if a column whose comment names a standard has no decision.
- `ontology/core/name_overrides.csv`: an owner can rename a class without changing the generator. It is empty; names stay mechanical.
- Pinned code lists. `scripts/extract_code_lists.py` and `primary-sources/code_list_pins.json` pin three published lists by URL and SHA-256 and extract them: `iso20275_elf_codes.csv` (3,599 ISO 20275 codes, GLEIF list v1.6), `fpml_day_count_fraction.csv` (13 codes, FpML scheme 2-3) and `fix44_code_sets.csv` (28 codes of FIX 4.4 tags 21, 40 and 59). The published files are not redistributed.
- Seven more code lists have values, taking the taxonomy to 3,869 concepts: entity legal form from the pinned ISO 20275 list; instrument type, party role, order type, time in force, handling instruction and day count from the rows in the reference pipeline's code. Each FIX and FpML value a pipeline row records is checked against the pinned standard and written on the concept as verified or not.
- Second alignment pass, to FINOS CDM 7.13.0 and the ISO 20022 e-Repository of 2026-09-04, in `ontology/alignment/second_pass/`. `standards_alignment.csv` is written by hand: one row per concept and standard, with the match (`close`, `broader`, `related` or `none`), the target and the reason. `scripts/align_standards.py` checks every target against an index of the pinned release and writes the resolved table and a report. CDM: 27 close, 6 broader, 13 related, 44 none. ISO 20022: 42 close, 11 broader, 13 related, 24 none.
- `ontology/alignment/second_pass/sources.json` pins the 66 CDM Rosetta files and the ISO 20022 archive by SHA-256. `cdm_types.csv` (1,059 declarations) and `iso20022_components.csv` (2,253 entries) are indexes of names and structure; neither standard is redistributed and no definition is copied.
- The core module records each close or broader match on the class as an annotation: `cat:cdmCloseMatch` (27 classes), `cat:cdmBroadMatch` (6), `cat:iso20022CloseMatch` (42), `cat:iso20022BroadMatch` (11). The value is the target's name; no subclass axiom is asserted.
- Tests: 17 for the ontology generator, 16 for the taxonomy generator, 17 for the extractor, 14 for the second alignment pass.

### Changed

- `docs/relationship_matrix.csv`: removed the row `desk.legal_entity_id` to `legal_entity.party_id`. The DDL comment states that foreign key to `party.party_id`, and the matrix already has that row. No relationship is now stated only in the matrix.
- `ontology/taxonomy/reference_schemes.csv` has a new status, `pipeline_seed`, and names the source of each list.
- The gate notes in `ontology/alignment/`, `ontology/taxonomy/` and `ontology/core/` record how each open item was closed. `CLAUDE.md` records the decisions.
- `THIRD_PARTY_LICENSES.md`, `NOTICE` and `primary-sources/SOURCES.md` record the three code lists. `THIRD_PARTY_LICENSES.md` has a new section 7 for FINOS CDM and ISO 20022, and `NOTICE` attributes both.
- `.github/workflows/ontology-ci.yml` checks the extracted code lists against their recorded checksums, runs the second-pass tests, and fails if the crosswalk is stale or names a target that is not in a pinned release.

### Found, not changed

- 8 of the 25 order types in `dlt_ref_fix_enums.py` carry a FIX tag 40 value that is not in the FIX 4.4 code set (`5`, `A`, `B`, `C`, `F`, `H`, `Q`, `Z`), although the DDL describes the column as FIX 4.4.
- 5 of the 15 day-count rows in `dlt_ref_isda_conventions.py` carry an FpML code that is not in the FpML day-count-fraction scheme (`ACT/365.25`, `30U/360`, `ACT/365.L`, `NL/365`, `SIMPLE`).
- Ten statements in reference-table comments say the table enforces a column that does not exist, for example `party.country_of_incorporation` and `instrument.cfi_code`. `ontology/core/P3_ONTOLOGY_REPORT.md` lists them.
- The comment on `order_event.order_type` lists codes (`MKT`, `LMT`, `STP`) that are not the codes the reference pipeline loads (`MARKET`, `LIMIT`, `STOP`).
- The DDL describes `legal_entity` as "ISO 20022 LegalEntity" and `party_role` as "ISO 20022 PartyRole". The ISO 20022 data dictionary has no business component of either name; the nearest are `Organisation` and `Role`.
- FINOS CDM has no type for an order, a quote or a venue: it begins at execution. 20 concepts therefore have no CDM match.
- Ten concepts have no match in FIBO, OMG Commons, CDM or ISO 20022. `ontology/alignment/second_pass/STANDARDS_ALIGNMENT_REPORT.md` lists them.

### Still empty

- Five code lists have no values because no source for them is in any repository: CFI category, credit rating scale, regulator, settlement venue and tax jurisdiction.

## [Unreleased] - Ontology P3: the core module, generated

### Added

- `scripts/build_ontology.py`: generates `ontology/ontology/cat-core.ttl` from the P0 extract, the P1 alignment and the P2 schemes: 90 classes, 1,267 datatype properties, 163 object properties and 8 shared parent properties. `--check` fails when the committed files are stale; `--probe` validates the module together with all 21 FIBO and Commons parent ontologies imported in full.
- `ontology/core/`: the generated class list, property list, report and list of columns that look coded but state no reference table, plus a hand-written `README.md` with the rules and the five items for review before P4.
- `scripts/test_build_ontology.py` (12 tests): the module is read back and checked rule by rule against the extract, the alignment and the schemes.
- `.github/workflows/ontology-ci.yml`: runs the tests, the staleness check and the full-import probe.

### Changed

- `ontology/ontology/cat-core.ttl` is now generated. It replaces the hand-written seed of three classes, and its version IRI is `https://w3id.org/cat-tlc/0.2.0/`.
- The core module no longer imports any FIBO or Commons ontology. The 29 parent classes are named by IRI and declared. Local validation reasons over the module and the taxonomy in a few seconds.
- Property names are per table: `cat:partyId`, `cat:entityName` and `cat:lei` are now `cat:Party.partyId`, `cat:LegalEntity.entityName` and `cat:LegalEntity.lei`. The starter shapes and the four fixtures use the new names.
- `.github/workflows/ontology-ci.yml`: the P1 alignment probe step is replaced by the P3 probe, which asserts the same parents and also the properties.
- `CLAUDE.md` decisions log: the P1 gate decisions and the P3 modelling rules.

### Verification

- The module is within the OWL 2 DL profile and consistent under ELK and HermiT on its own.
- With all 21 parent ontologies imported (95 vendored ontologies in the closure), ELK, HermiT on the schema axioms and Konclude find it consistent with no unsatisfiable class. Konclude was run locally in an emulated Linux container; CI runs it natively.

### Not modelled

- The nine Data Vault links between the hub concepts.
- 62 columns whose comments name a standard such as ISO 4217 but state no foreign key: they are plain values, listed in `ontology/core/code_column_candidates.csv`.
- 211 datatype properties have no `rdfs:range`: 207 DATE columns, because `xsd:date` is outside the OWL 2 datatype map, and 4 ARRAY columns.
- `NOT NULL`, keys and allowed values, which are SHACL and belong to P4.

## [Unreleased] - Ontology P2: code lists as SKOS concept schemes

### Added

- `ontology/ontology/cat-taxonomy.ttl`: generated SKOS module with 31 concept schemes, 166 concepts and 52 collections. The 99 CAT event types and the 53 values of the eleven CAIS enumerated fields are read from the pinned CSVs under `primary-sources/`; 14 more values come from `CHECK` constraints on columns that have no primary-source list.
- `scripts/build_taxonomy.py` and `ontology/taxonomy/`: the generator, the hand-written table saying where each reference entity's values come from, the generated scheme list and the report. `--check` fails when the committed files are stale.
- `scripts/test_build_taxonomy.py` (12 tests): the module is read back and compared with the CSVs and the `CHECK` constraints it was built from.
- `ontology/imports/external/www.w3.org/2009/08/skos-reference/skos-owl1-dl.rdf`: W3C's OWL 1 DL sub-set of SKOS, vendored unmodified so the taxonomy module can import it. The vendored set is now 187 ontologies. `NOTICE` and `THIRD_PARTY_LICENSES.md` record it under the W3C Document License.
- `ontology/taxonomy/README.md`: the naming rules and the four items for review before P3.
- `.github/workflows/ontology-ci.yml`: runs the taxonomy tests and the staleness check.

### Changed

- `CLAUDE.md` decisions log: a code list has its values modelled only where a source is pinned in the repository; the concept IRI pattern; country, currency and MIC point at the vendored FIBO and LCC individuals without importing them.
- `ontology/w3id/htaccess.draft`: the taxonomy module and every `code/` and `collection/` IRI resolve to the taxonomy file.
- `ontology/alignment/P1_ALIGN_REPORT.md`: regenerated, because the count of vendored ontologies it quotes is now 187.

### Fixed

- `scripts/extract_model.py` read a `CHECK` constraint that was only described in a column comment (`risk_framework` on `instrument_risk_classification`) as a real constraint, and produced a stray value from its doubled quotes. Text inside a string literal is no longer read as a constraint. The extract now reports 32 constrained columns and 245 values, down from 33 and 249.

### Not modelled

- Twelve reference entities have a scheme with no values, because no source for their values is pinned: the three FIX enumerations, CFI, entity legal form, day count, rating scale, regulator, settlement venue, tax jurisdiction, instrument type and party role.
- The category and phase groupings of CAT event types are the repository's own; those labels do not appear in the specification text.

## [Unreleased] - Ontology P1: alignment to FIBO and OMG Commons

### Added

- `ontology/alignment/concept_alignment.csv`: for each of the 90 concepts in scope, the FIBO or OMG Commons class it is aligned to, the kind of match and the reason. 35 are subclass matches, 35 are close matches and 20 have no match. The choices are judgements, labelled `[INFERRED]`.
- `scripts/align_concepts.py`: checks the table against the vendored ontologies and refuses a target that is not a class defined in a vendored file. Writes `alignment_resolved.csv`, with each target's label, definition, version and file copied from the vendored copy, and `P1_ALIGN_REPORT.md`. `--probe` asserts every subclass match at once, with the subtype links the DDL states, and runs the ontology validator on the result.
- `scripts/test_align_concepts.py` (10 tests), including one that shows the probe rejects an alignment that puts a role under a party.
- `ontology/alignment/README.md`: how to read the files, and the four items for review before P2.
- `.github/workflows/ontology-ci.yml`: runs the alignment tests, the staleness check and the probe in strict mode.

### Verification

- All 56 distinct target classes are defined in the vendored files.
- The probe passed on 2026-12-14 under ELK, HermiT (schema axioms) and Konclude: the 35 subclass matches are consistent together and leave no class unsatisfiable. Konclude was run locally in an emulated Linux container; CI runs it natively.

### Not covered

- FINOS CDM and ISO 20022 are not vendored, so nothing is aligned to them yet.

## [Unreleased] - Ontology decisions before P1 Align

### Changed

- `CLAUDE.md`, ontology section: the phases are run with scripts under `scripts/`, not with the skills named in earlier versions, which are not installed. The decisions log records four decisions made on 2026-12-14: P1 aligns to FIBO and the OMG Commons ontologies first, with FINOS CDM and ISO 20022 in a second pass; the format of a P1 result; relationships are built from foreign keys that the DDL states and that resolve; and an entity with no stated key that exists gets no key until an owner supplies one.
- `README.md`: the model is described as 83 transactional entities in thirteen subject areas, plus seven business concepts that exist only as Data Vault and Gold structures. It said "about 93 entities" and listed Multi-Leg and CAIS as subject areas.
- `docs/entity_catalog_expanded.md`: the primary key cell for `venue_asset_class` is `-`. It named `venue_asset_class_id`, a column that entity does not have, and the DDL states no key for it.
- `scripts/extract_model.py`: reads the entity count from the README's new wording, and reports "not stated" when the README gives none.
- `ontology/extract/`: regenerated. The README and the DDL now agree on 83 entities, and `venue_asset_class` is listed as the one entity with no key stated anywhere. `ontology/extract/README.md` marks all four P0 gate items as settled.

## [Unreleased] - Post-audit housekeeping: docs cleanup and .gitignore

### Changed

- `CHANGELOG.md`: Tier 10 through Tier 12 entries rewritten in plain Keep-a-Changelog prose to match the Tier 13 through Tier 18.4 style. Removes the recurring Why / Coverage / Audit-finding-closure subsections and the checkmark-in-table style. Content is preserved; formatting is flatter.
- `guardrails/README.md`: rewritten to remove the table-heavy style, drop em dashes, and shift from bullet lists to prose where the prose reads better. Content coverage is unchanged.
- `docs/ROOT_CAUSE_AUDIT.md`, `docs/cais_state_machines.md`, `guardrails/VERIFICATION_PROTOCOL.md`: light em-dash sweep. Replaced 12 em dashes with semicolons, colons, or hyphens depending on context. No content change.

### Added

- `.gitignore`: added patterns for the local `push_*.sh` and `cleanup_stale_branches.sh` per-tier helper scripts so they no longer show as untracked in `git status`.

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
- `ontology/extract/`: regenerated from the corrected documents. The catalog and the DDL now list the same 83 entities, and stated foreign keys that do not resolve fall from 29 to 1. `ontology/extract/README.md` records items 2 and 3 of the P0 gate accordingly.

### Removed

- `docs/relationship_matrix.csv`: 28 rows whose source entity or source column does not exist in the DDL. 20 used the 14 entity names above; 8 named a column the entity does not have (`party_relationship.parent_party_id` and `.child_party_id`, `account.party_id`, `instrument_leg.parent_instrument_id` and `.underlying_instrument_id`, `order_event.party_role_id` and `.account_id`, `order_leg.instrument_leg_id`).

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

- `guardrails/validate_event_coverage.py`: new eighth guardrail. For every code in `primary-sources/cat_im_event_types.csv`, confirms at least one row in `ddl/gold/06_cat_field_mapping.csv` references it via the `cat_event_codes` column. Uncovered codes are errors unless allowlisted. Has a `--report` flag for the coverage-depth distribution.
- `guardrails/known_uncovered_events.csv`: 8 documented backlog rows covering MEOF, MEOFS, MEFA (Order Fulfillment family, section 4.12.x) and MONQ, MORQ, MOQR, MOQC, MOQM (option quote events, section 5.1.10.x). Each row carries a target Gold table, a written reason, and the audit finding tag.
- `docs/event_coverage_status.md`: 99-event coverage status table with per-code deferral rationale.

### Changed

- `.github/workflows/validate-taxonomy.yml`: added the eighth validation step.
- `guardrails/pre-commit`: eighth validator wired in.

Closes audit finding F4.1. The 8 uncovered codes need per-section field-table reconciliation from the spec PDF that can't be done safely from raw text extraction; explicit deferral with rationale is more honest than a partial extension of MEOT / MOOF mapping rows.

## [Unreleased] - Tier 11: F5.1 / F7.3 / F7.4 quick-win burndown + I1

### Changed

- `ddl/cais/06_cais_gold_hive.sql`: dropped `last_refresh_date DATE` from Hive Gold `fact_cais_fdid`. Tier 9.3 placed it on Gold by mistake; the column belongs on the Silver SCD2 satellite (`sat_cais_fdid_state`) only. Closes F5.1.
- `diagrams/mermaid/dv2_hub_link_er.mmd`: renamed three classes to match the DV2 DDL (`link_order_execution` to `link_execution_order`, `link_execution_allocation` to `link_allocation_execution`, `link_order_route_venue` to `link_order_venue`) and removed `class hub_position` (position lives in `ddl/expanded-model/`, not DV2). Closes F7.4.
- `docs/cais_state_machines.md`: backlog table reformatted; the four items closed by Tier 9.3 are now marked closed with a footnote about the Hive over-eager fix that Tier 11 corrected. Closes F7.3.
- `.github/workflows/validate-taxonomy.yml`: switched from an inline `pip install pypdf` to `pip install -r requirements.txt`.
- `guardrails/known_parity_gaps.csv`: 13 to 12 rows (F5.1 cleared).
- `guardrails/known_diagram_gaps.csv`: 12 to 8 rows (F7.4 cleared).

### Added

- `requirements.txt`: pins `pypdf>=4.0,<6.0`. Single source of truth for Python deps across CI and local dev. Older pypdf 3.x emitted a CryptographyDeprecationWarning under cryptography 45+; this closes I1.

## [Unreleased] - Tier 10.7: Cross-dialect parity guardrail (close audit F8.4)

### Added

- `guardrails/validate_cross_dialect_parity.py`: new seventh guardrail. For each table that appears in 2 or more dialects within `ddl/option/`, `ddl/multileg/`, or `ddl/cais/`, validates that the column set matches across all dialects. Diffs not in the allowlist are errors.
- `guardrails/known_parity_gaps.csv`: 13 documented backlog rows across F5.1 (1: `fact_cais_fdid.last_refresh_date` Hive-only), F5.2 (4: `link_*_event` partition-strategy diffs), and F5.3 (8: `sat_cais_fdid_state` `_array` vs `_json` naming for the 4 array columns).

### Changed

- `.github/workflows/validate-taxonomy.yml`: seventh validation step.
- `guardrails/pre-commit`: seventh validator wired in.

Scope is limited to the 4-dialect-parallel families (`ddl/option/`, `ddl/multileg/`, `ddl/cais/`). Out-of-scope directories (`ddl/gold/`, `ddl/dv2/`, `ddl/expanded-model*/`, top-level consolidated files) are dialect-partial by design and not audited for parity. Closes F8.4.

## [Unreleased] - Tier 10.6: CHECK constraint enum lint (close audit F8.5)

### Added

- `guardrails/validate_check_constraints.py`: new sixth guardrail. Walks every DDL file, extracts `CHECK (col IN ('a','b','c'))` constraints (including the `IS NULL OR ... IN` variant), and validates each value against the appropriate primary source: `cat_im_event_types.csv` for `cat_event_code` / `event_code` / `quote_event_code`; `cais_enumerations.csv` for the 10 CAIS enum columns.

### Changed

- `.github/workflows/validate-taxonomy.yml`: sixth validation step.
- `guardrails/pre-commit`: sixth validator wired in.

13 columns are mapped to primary-source enumerations and validated. 4 columns are operational or internal enums not in primary sources (`severity`, `affected_record_type`, `leg_side`, `risk_framework`); those live in `KNOWN_UNMAPPED_COLUMNS` and are skipped silently. Hive `COMMENT 'CHECK in (X, Y, Z)'` documentation markers are not validated; the SQL `CHECK` in the enforced-constraint dialects (Delta, Fabric Warehouse, Fabric Lakehouse) is canonical. Closes F8.5.

## [Unreleased] - Tier 10.5: Diagram-lint guardrail (close audit F7.1, F7.2, F8.3)

### Added

- `guardrails/validate_diagrams.py`: new validator. Walks every `diagrams/mermaid/*.mmd` and confirms entity tokens matching `(hub|sat|link|fact|dim|pit|bridge)_*` resolve to a `CREATE TABLE` somewhere in `ddl/`. Phantom entities (referenced in a diagram but absent from DDL) are errors unless allowlisted.
- `guardrails/known_diagram_gaps.csv`: 12 documented backlog rows covering F7.1 (5: `medallion_flowchart.mmd`), F7.2 (3: `gold_star_schema_er.mmd`), and F7.4 (4: `dv2_hub_link_er.mmd` naming drift).

### Changed

- `.github/workflows/validate-taxonomy.yml`: fifth validation step.
- `guardrails/pre-commit`: extended `TRIGGER_PATHS` to include `ddl/`, `diagrams/`, and `guardrails/`; now triggers all five validators when any DDL or diagram file is staged.

The parser handles three Mermaid diagram types: `classDiagram` (namespaces are transparent, inner classes are entity declarations), `erDiagram` (member blocks are skipped), and `flowchart` (every entity-prefix token on a relationship line is a reference). Tokens ending in `_sk` whose prefix is a real DDL table are filtered out as FK column references. Closes F7.1, F7.2, F8.3.

## [Unreleased] - Tier 10: DDL introspection in the field-mapping validator (close audit F3.1, F3.2, F8.1, F8.2)

### Added

- `guardrails/known_field_mapping_gaps.csv`: 212 documented backlog rows. 120 phantom-table rows (F3.1: `fact_order_events`, `fact_quotes`, `fact_allocations`, `fact_execution_events`) and 92 missing-column rows (F3.2). Each row carries the audit-finding tag and source line number.

### Changed

- `guardrails/validate_field_specifications.py` Check 3 rewritten:
  - Before: hardcoded `known_gold_tables` set; unknown tables emitted warnings only.
  - After: introspects `ddl/**/*.sql`, merges column sets across dialects; tables and columns not in DDL emit ERRORS unless allowlisted.

The forensic audit dated 2026-05-04 found that the field-mapping validator passed 257 of 257 rows because it accepted any table whose name was on a hardcoded list, without checking DDL existence. 120 of 257 rows (47%) referenced tables with no `CREATE TABLE` anywhere in the repo. 92 rows referenced columns that don't exist on existing tables. Tier 10 applies the anti-fabrication pattern from the v2.0.0 remediation (replace hardcoded reference lists with primary-source introspection) to this artefact class. Closes F3.1, F3.2, F8.1, F8.2.

The backlog burndown plan is documented in `AUDIT_2026_05_04.md` Workstream 2. Final target: empty allowlist.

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
