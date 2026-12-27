# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Multi-leg Gold: dim_rfq, the order-event fact and the quote-event fact, and the legs of each.

Orders and quotes are separate processes with separate keys (CAT IM Tech Specs
v4.1.0r15, Section 5.2), so each has its own fact; the request for quote is
what links them. The quote events were retired by v4.2.0 from 7 December
2026: the quote fact and its legs hold history and refuse a later Event Date
(see QUOTE_RETIRED). Reads the Silver multi-leg hubs, links and satellites and the
Gold dimensions.

The column lists and the *_REQUIRED rules below are generated from the Gold
DDL, which is generated from primary-sources/cat_im_multileg_field_requirements.csv.
dlt-pipelines/tests/test_multileg_pipeline.py fails if they differ from the DDL.

What Gold holds is each record as it stands (CAT IM Tech Specs v4.2.0r4,
Section 7.6), as the equity and option notebooks hold theirs. The Silver
satellite keeps every version of a record:
  COR  a firm initiated correction reuses the firmROEID of the original, so it
       is a new row for the same record, and the current row is loaded
  RPR  a repair quotes the errorROEID CAT gave the record in error. Where it
       has another firmROEID or Event Date than that record, the record it
       replaces is left out (see "Repairs" below)
  DEL  a delete instruction names a record by its firmROEID or by the
       errorROEID CAT gave it, and has no event type. Silver keeps the
       instructions in link_cat_delete_instruction, and the record each one
       names is left out (see "Delete instructions" below). A record whose
       current satellite row is a delete is left out as well
The legs of a record that is left out go with it: both leg facts are built
from the events that stand.
"""
import dlt
from pyspark.sql import functions as F

SILVER_DB = spark.conf.get("silver_database", "silver")
GOLD_DB = spark.conf.get("gold_database", "gold")

KEY_SEPARATOR = "\u001f"

ORDER_EVENT_CODES = [
 'MLNO', 'MLOR', 'MLMR', 'MLCR', 'MLOA', 'MLIR',
 'MLIM', 'MLIC', 'MLIMR', 'MLICR', 'MLCO', 'MLCOM',
 'MLCOC', 'MLOM', 'MLOMR', 'MLOC', 'MLOCR', 'MLOS',
 'MLOE',
]

QUOTE_EVENT_CODES = [
 'MLNQ', 'MLRQ', 'MLQS', 'MLQR', 'MLQC', 'MLQM',
]

# The order events whose field table has legDetails. The others carry no legs.
ORDER_EVENT_CODES_WITH_LEGS = [
 'MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM',
 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOS',
 'MLOE',
]

# CAT fields read from the event satellites under the same names.
ORDER_CAT_COLUMNS = [
 'action_type', 'error_roe_id', 'underlying', 'manual_flag',
 'manual_order_key_date', 'manual_order_id', 'electronic_dup_flag', 'electronic_timestamp',
 'dept_type', 'price', 'quantity', 'min_qty',
 'order_type', 'time_in_force', 'trading_session', 'handling_instructions',
 'firm_designated_id', 'account_holder_type', 'affiliate_flag', 'representative_ind',
 'solicitation_flag', 'rfq_id', 'number_of_legs', 'price_type',
 'sender_imid', 'destination', 'destination_type', 'routed_order_id',
 'session', 'route_rejected_flag', 'exch_origin_code', 'paired_order_id',
 'originating_imid', 'prior_routed_order_id', 'dup_roid_cond', 'cancel_qty',
 'receiver_imid', 'sender_type', 'parent_order_key_date', 'parent_order_id',
 'receiving_desk_type', 'desk_order_id', 'prior_order_key_date', 'prior_order_id',
 'initiator', 'leaves_qty', 'request_timestamp', 'prior_desk_order_id',
 'trigger_price',
]

QUOTE_CAT_COLUMNS = [
 'action_type', 'error_roe_id', 'underlying', 'only_one_quote_flag',
 'bid_price', 'bid_qty', 'ask_price', 'ask_qty',
 'firm_designated_id', 'account_holder_type', 'number_of_legs', 'rfq_id',
 'rfq_flag', 'quote_price_type', 'valid_until_duration', 'sender_imid',
 'destination', 'routed_quote_id', 'dup_roid_cond', 'quote_rejected_flag',
 'destination_type', 'received_quote_id', 'receiver_imid', 'sender_type',
 'prior_quote_key_date', 'prior_quote_id',
]

# Column order of each Gold table, as the DDL declares it.
DIM_RFQ_COLUMNS = [
 'dim_rfq_sk', 'rfq_id', 'dv2_source_hk', 'load_dts',
 'record_source',
]

FACT_MULTILEG_ORDER_EVENTS_COLUMNS = [
 'multileg_order_event_sk', 'event_date', 'event_timestamp', 'date_sk',
 'party_sk', 'cat_reporter_sk', 'venue_sk', 'event_type_sk', 'instrument_sk',
 'trader_sk', 'desk_sk', 'account_sk', 'multileg_strategy_sk',
 'rfq_sk', 'firm_roe_id', 'action_type', 'error_roe_id',
 'cat_event_code', 'cat_reporter_imid', 'order_key_date', 'cat_order_id',
 'underlying', 'manual_flag', 'manual_order_key_date', 'manual_order_id',
 'electronic_dup_flag', 'electronic_timestamp', 'dept_type', 'price',
 'quantity', 'min_qty', 'order_type', 'time_in_force',
 'trading_session', 'handling_instructions', 'firm_designated_id', 'account_holder_type',
 'affiliate_flag', 'representative_ind', 'solicitation_flag', 'rfq_id',
 'number_of_legs', 'price_type', 'sender_imid', 'destination',
 'destination_type', 'routed_order_id', 'session', 'route_rejected_flag',
 'exch_origin_code', 'paired_order_id', 'originating_imid', 'prior_routed_order_id',
 'dup_roid_cond', 'cancel_qty', 'receiver_imid', 'sender_type',
 'parent_order_key_date', 'parent_order_id', 'receiving_desk_type', 'desk_order_id',
 'prior_order_key_date', 'prior_order_id', 'initiator', 'leaves_qty',
 'request_timestamp', 'prior_desk_order_id', 'trigger_price', 'aggregated_orders_json',
 'source_file', 'source_batch_id', 'dv2_source_hk', 'quality_outcome',
]

FACT_MULTILEG_ORDER_LEGS_COLUMNS = [
 'multileg_order_leg_sk', 'multileg_order_event_sk', 'leg_seq', 'instrument_sk',
 'leg_ref_id', 'leg_symbol', 'leg_option_id', 'leg_open_close_indicator',
 'leg_side', 'leg_ratio_quantity', 'leg_quantity', 'leg_price',
 'leg_status', 'source_file', 'source_batch_id',
]

FACT_MULTILEG_QUOTE_EVENTS_COLUMNS = [
 'multileg_quote_event_sk', 'event_date', 'event_timestamp', 'date_sk',
 'party_sk', 'cat_reporter_sk', 'venue_sk', 'event_type_sk', 'rfq_sk',
 'firm_roe_id', 'action_type', 'error_roe_id', 'cat_event_code',
 'cat_reporter_imid', 'quote_key_date', 'quote_id', 'underlying',
 'only_one_quote_flag', 'bid_price', 'bid_qty', 'ask_price',
 'ask_qty', 'firm_designated_id', 'account_holder_type', 'number_of_legs',
 'rfq_id', 'rfq_flag', 'quote_price_type', 'valid_until_duration',
 'sender_imid', 'destination', 'routed_quote_id', 'dup_roid_cond',
 'quote_rejected_flag', 'destination_type', 'received_quote_id', 'receiver_imid',
 'sender_type', 'prior_quote_key_date', 'prior_quote_id', 'source_file',
 'source_batch_id', 'dv2_source_hk', 'quality_outcome',
]

FACT_MULTILEG_QUOTE_LEGS_COLUMNS = [
 'multileg_quote_leg_sk', 'multileg_quote_event_sk', 'leg_seq', 'instrument_sk',
 'leg_ref_id', 'leg_symbol', 'leg_option_id', 'leg_side',
 'leg_ratio_quantity', 'source_file', 'source_batch_id',
]

# A field that only some events must carry: the events are named in the rule.
# These are the CHECK constraints of the Gold DDL. Delta enforces those; Hive
# and Fabric Warehouse do not, so the pipeline enforces them everywhere.
ORDER_REQUIRED = {
 'manual_flag_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLCR', 'MLOA', 'MLIR', 'MLIM', 'MLIC', 'MLIMR', 'MLICR', 'MLOM', 'MLOMR', 'MLOC', 'MLOCR', 'MLOS') OR manual_flag IS NOT NULL",
 'electronic_dup_flag_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLOA', 'MLOM') OR electronic_dup_flag IS NOT NULL",
 'dept_type_required':
  "cat_event_code NOT IN ('MLNO', 'MLOA', 'MLIR', 'MLIM', 'MLIMR') OR dept_type IS NOT NULL",
 'quantity_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR quantity IS NOT NULL",
 'order_type_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR order_type IS NOT NULL",
 'time_in_force_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR time_in_force IS NOT NULL",
 'trading_session_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR trading_session IS NOT NULL",
 'firm_designated_id_required':
  "cat_event_code NOT IN ('MLNO') OR firm_designated_id IS NOT NULL",
 'account_holder_type_required':
  "cat_event_code NOT IN ('MLNO') OR account_holder_type IS NOT NULL",
 'affiliate_flag_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA') OR affiliate_flag IS NOT NULL",
 'representative_ind_required':
  "cat_event_code NOT IN ('MLNO', 'MLOM') OR representative_ind IS NOT NULL",
 'solicitation_flag_required':
  "cat_event_code NOT IN ('MLNO', 'MLOA') OR solicitation_flag IS NOT NULL",
 'number_of_legs_required':
  "cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR number_of_legs IS NOT NULL",
 'sender_imid_required':
  "cat_event_code NOT IN ('MLOA') OR sender_imid IS NOT NULL",
 'destination_type_required':
  "cat_event_code NOT IN ('MLOR', 'MLMR', 'MLCR') OR destination_type IS NOT NULL",
 'route_rejected_flag_required':
  "cat_event_code NOT IN ('MLOR', 'MLMR', 'MLCR', 'MLOS') OR route_rejected_flag IS NOT NULL",
 'dup_roid_cond_required':
  "cat_event_code NOT IN ('MLMR') OR dup_roid_cond IS NOT NULL",
 'cancel_qty_required':
  "cat_event_code NOT IN ('MLCR', 'MLIC', 'MLICR', 'MLCOC', 'MLOC', 'MLOCR') OR cancel_qty IS NOT NULL",
 'receiver_imid_required':
  "cat_event_code NOT IN ('MLOA') OR receiver_imid IS NOT NULL",
 'sender_type_required':
  "cat_event_code NOT IN ('MLOA') OR sender_type IS NOT NULL",
 'parent_order_key_date_required':
  "cat_event_code NOT IN ('MLCO') OR parent_order_key_date IS NOT NULL",
 'parent_order_id_required':
  "cat_event_code NOT IN ('MLCO') OR parent_order_id IS NOT NULL",
 'receiving_desk_type_required':
  "cat_event_code NOT IN ('MLIR', 'MLIM', 'MLIMR') OR receiving_desk_type IS NOT NULL",
 'initiator_required':
  "cat_event_code NOT IN ('MLIM', 'MLIC', 'MLOM', 'MLOC') OR initiator IS NOT NULL",
 'leaves_qty_required':
  "cat_event_code NOT IN ('MLIM', 'MLIC', 'MLCOM', 'MLCOC', 'MLOM', 'MLOC') OR leaves_qty IS NOT NULL",
}

QUOTE_REQUIRED = {
 'only_one_quote_flag_required':
  "cat_event_code NOT IN ('MLNQ', 'MLQR') OR only_one_quote_flag IS NOT NULL",
 'firm_designated_id_required':
  "cat_event_code NOT IN ('MLNQ') OR firm_designated_id IS NOT NULL",
 'account_holder_type_required':
  "cat_event_code NOT IN ('MLNQ') OR account_holder_type IS NOT NULL",
 'number_of_legs_required':
  "cat_event_code NOT IN ('MLNQ', 'MLRQ', 'MLQR', 'MLQM') OR number_of_legs IS NOT NULL",
 'rfq_flag_required':
  "cat_event_code NOT IN ('MLNQ', 'MLQR') OR rfq_flag IS NOT NULL",
 'sender_imid_required':
  "cat_event_code NOT IN ('MLRQ') OR sender_imid IS NOT NULL",
 'routed_quote_id_required':
  "cat_event_code NOT IN ('MLRQ', 'MLQM') OR routed_quote_id IS NOT NULL",
 'dup_roid_cond_required':
  "cat_event_code NOT IN ('MLRQ', 'MLQR') OR dup_roid_cond IS NOT NULL",
 'quote_rejected_flag_required':
  "cat_event_code NOT IN ('MLRQ', 'MLQS') OR quote_rejected_flag IS NOT NULL",
 'destination_type_required':
  "cat_event_code NOT IN ('MLRQ') OR destination_type IS NOT NULL",
 'received_quote_id_required':
  "cat_event_code NOT IN ('MLQR') OR received_quote_id IS NOT NULL",
 'receiver_imid_required':
  "cat_event_code NOT IN ('MLQR') OR receiver_imid IS NOT NULL",
 'sender_type_required':
  "cat_event_code NOT IN ('MLQR') OR sender_type IS NOT NULL",
}

# The six multi-leg quote events were retired by CAT IM Tech Specs v4.2.0: the removal of the "Not
# Immediately Actionable" electronic RFQ reporting requirements, deployed to production on 7 December 2026
# (CAT newsletter of 17 December 2026, p.4; the v4.2.0 r4 revision history, PDF p.37, had planned 14 December). A quote event of that or a later Event Date is refused. The
# records of an earlier Event Date are history, and load as they always did.
QUOTE_EVENTS_RETIRED_FROM = "2026-12-07"
QUOTE_RETIRED = {
 "quote_events_retired": "event_date < DATE '2026-12-07'",
}

RECORD_RULES = {
 "row_key_not_null": "{key} IS NOT NULL",
 "firm_roe_id_not_null": "firm_roe_id IS NOT NULL",
 "event_timestamp_not_null": "event_timestamp IS NOT NULL",
 "reporter_imid_not_null": "cat_reporter_imid IS NOT NULL",
 "reporter_resolved": "cat_reporter_sk IS NOT NULL",
 "reporting_party_resolved": "party_sk IS NOT NULL",
 "event_type_resolved": "event_type_sk IS NOT NULL",
 "action_type_valid": "action_type IN ('NEW','COR','RPR')",
 "repair_has_error_roe_id": "action_type <> 'RPR' OR error_roe_id IS NOT NULL",
 "new_has_no_error_roe_id": "action_type <> 'NEW' OR error_roe_id IS NULL",
}


def _rules(key, codes, required):
 rules = {name: rule.format(key=key) for name, rule in RECORD_RULES.items()}
 rules["event_code_valid"] = "cat_event_code IN (" + ", ".join(repr(c) for c in codes) + ")"
 rules.update(required)
 return rules


# ---------------------------------------------------------------------------
# Row keys. Deterministic: the same parts give the same key on every run and
# after a full rebuild, so a leg can work out its event's key and a fact its
# RFQ's key without looking either up. A missing part gives no key, and the
# NOT NULL rule on the key then stops the pipeline.
# ---------------------------------------------------------------------------
def row_key(*parts):
 """64-bit xxHash of the parts joined by the unit separator. NULL if any part is NULL."""
 columns = [F.col(p) if isinstance(p, str) else p for p in parts]
 present = F.lit(True)
 for column in columns:
  present = present & column.isNotNull()
 return F.when(present, F.xxhash64(F.concat_ws(KEY_SEPARATOR, *[c.cast("string") for c in columns])))


def event_key():
 """Key of an event: firmROEID is unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)."""
 return row_key("event_date", "cat_reporter_imid", "firm_roe_id")


def _current(table):
 """Current rows of a Silver satellite."""
 return spark.table(f"{SILVER_DB}.{table}").filter("load_end_dts IS NULL")


def _with_dimensions(events):
 """Resolve the reporter, the reporting firm, the event type and the venue of each event.

 The reporter is the CAT Reporter IMID the event was reported under, in the
 version of dim_cat_reporter effective on the event date. The reporting firm
 is the party that IMID belonged to then, in the version of dim_party
 effective on the event date. A firm can report under several IMIDs, so the
 firm is found through the IMID and never the other way round.
 """
 reporter = spark.table(f"{GOLD_DB}.dim_cat_reporter").select(
  F.col("dim_cat_reporter_sk").alias("cat_reporter_sk"), F.col("cat_reporter_imid").alias("_reporter_imid"),
  F.col("party_id_bk").alias("_reporter_party"),
  F.col("effective_start_date").alias("_reporter_from"), F.col("effective_end_date").alias("_reporter_to"))
 party = spark.table(f"{GOLD_DB}.dim_party").select(
  F.col("dim_party_sk").alias("party_sk"), F.col("party_id_bk").alias("_party_bk"),
  F.col("effective_start_date").alias("_party_from"), F.col("effective_end_date").alias("_party_to"))
 event_type = spark.table(f"{GOLD_DB}.dim_event_type").select(
  F.col("dim_event_type_sk").alias("event_type_sk"), F.col("cat_event_code").alias("_type_code"))
 venue = spark.table(f"{GOLD_DB}.dim_venue").select(
  F.col("dim_venue_sk").alias("venue_sk"), F.col("dv2_source_hk").alias("_venue_hk"),
  F.col("effective_start_date").alias("_venue_from"), F.col("effective_end_date").alias("_venue_to"))
 return (
  events
  .join(reporter, (F.col("cat_reporter_imid") == F.col("_reporter_imid"))
        & F.col("event_date").between(F.col("_reporter_from"), F.col("_reporter_to")), "left")
  .join(party, (F.col("_reporter_party") == F.col("_party_bk"))
        & F.col("event_date").between(F.col("_party_from"), F.col("_party_to")), "left")
  .join(event_type, F.col("cat_event_code") == F.col("_type_code"), "left")
  .join(venue, (F.col("venue_hk") == F.col("_venue_hk"))
        & F.col("event_date").between(F.col("_venue_from"), F.col("_venue_to")), "left")
  .withColumn("date_sk", F.date_format(F.col("event_date"), "yyyyMMdd").cast("int"))
 )


def _lineage(events):
 return (
  events
  .withColumn("source_file", F.col("_link_record_source"))
  .withColumn("source_batch_id", F.col("_link_source_hk"))
  .withColumn("quality_outcome", F.lit("PASS"))
 )


# ---------------------------------------------------------------------------
# The key of a multi-leg record. A record is named by its Event Date, its CAT
# Reporter IMID and its firmROEID (CAT IM 2.3.3). The multi-leg links do not
# hold all three, as the equity and option links do:
#   the CAT Reporter IMID is the one in the key of the order or the quote, in
#     its hub (multileg_order_bk_imid, multileg_quote_bk_imid);
#   link_multileg_event has no event_date: it is the date of event_timestamp
#     in Eastern Time (see eastern_date below). link_multileg_quote_event has
#     the column.
# ---------------------------------------------------------------------------
REPLACED_KEY = ["event_date", "cat_reporter_imid", "firm_roe_id"]

# The Event Date. "Event Date must represent the date portion of the
# eventTimestamp reported in the record" (CAT IM Tech Specs v4.2.0r4, Section
# 2.3.3, of the firmROEID, PDF p.43), and a timestamp is reported in Eastern
# Time: "All timestamps submitted in STRING format must be in Eastern Time
# (ET)" (Table 3, PDF p.55). A Silver TIMESTAMP is an instant, so
# its date depends on the time zone it is read in. Read in the session's time
# zone, as it was until 2026-12-26, an order of 8 PM Eastern got the next
# day's date on a session in UTC: the date in its row key and its partition
# was then not the date CAT's error feedback holds for the record, and a repair
# of it under another firmROEID did not find it. The date is the same now
# whatever the session's time zone.
CAT_TIME_ZONE = "America/New_York"


def eastern_date(timestamp_column):
 """The date of a TIMESTAMP column in Eastern Time, whatever the session's time zone."""
 return F.to_date(F.expr(f"convert_timezone('{CAT_TIME_ZONE}', {timestamp_column})"))


# The key dates. orderKeyDate and quoteKeyDate are Timestamps, and Gold holds
# them as TIMESTAMP; the Silver hubs hold a DATE (multileg_order_bk_keyDate,
# multileg_quote_bk_keyDate). The instant written is midnight in Eastern Time
# on that date. Cast to a timestamp, as it was until 2026-12-26, a date became
# midnight in the session's time zone: on a session in UTC the key date of 16
# November was the instant 20261115T190000 Eastern, and the submission
# generator, which writes Eastern Time, sent the day before.
# OPEN: the time of day. Silver keeps the date of the key only, so the time is
# always midnight, where CAT's orderKeyDate carries the time the order was
# assigned its ID. Keeping it would be a change to the Silver hubs.
def eastern_midnight(date_column):
 """Midnight in Eastern Time on the date of a DATE column, as an instant, whatever the session's time zone."""
 return F.expr(f"make_timestamp(year({date_column}), month({date_column}), day({date_column}), 0, 0, 0, '{CAT_TIME_ZONE}')")
# family: (event link, its hash key, hub, the hub's hash key, the hub column that holds the IMID, the event satellite)
FAMILY_TABLES = {
 "order": ("link_multileg_event", "multileg_event_hk", "hub_multileg_order", "multileg_order_hk",
           "multileg_order_bk_imid", "sat_multileg_event_state"),
 "quote": ("link_multileg_quote_event", "multileg_quote_event_hk", "hub_multileg_quote", "multileg_quote_hk",
           "multileg_quote_bk_imid", "sat_multileg_quote_event_state"),
}


def _keyed_links(family):
 """Each event of a family with the key of its record: event_date, cat_reporter_imid, firm_roe_id."""
 link_table, event_hk, hub_table, hub_hk, imid, _satellite = FAMILY_TABLES[family]
 link = spark.table(f"{SILVER_DB}.{link_table}")
 event_date = F.col("event_date") if "event_date" in link.columns else eastern_date("event_timestamp")
 hub = spark.table(f"{SILVER_DB}.{hub_table}").select(hub_hk, F.col(imid).alias("cat_reporter_imid"))
 return link.select(event_hk, hub_hk, "firm_roe_id", event_date.alias("event_date")).join(hub, hub_hk).select(event_hk, *REPLACED_KEY)


# ---------------------------------------------------------------------------
# Repairs. A repair must quote the errorROEID that CAT provided in its error
# feedback, and a repair processed in time eliminates the previously
# submitted record (CAT IM Tech Specs v4.2.0r4, Section 7.6.1, PDF p.362,
# rules 2 and 7). A repair must be used when the error was in the firmROEID or
# the eventTimestamp (rule 4), so the repaired record can have a different key
# from the one it replaces, and then the two are different rows in Silver.
# CAT's error feedback pairs each errorROEID with the record in error, and
# cat_feedback_error holds that pairing. This gives the key of every record a
# repair replaced under another key. Each family leaves those records out.
#
# A firmROEID is unique for the Event Date and CAT Reporter IMID across all
# events, so the keys are looked for in both families, whichever family the
# repair is in. The record in error is taken to have been reported under the
# CAT Reporter IMID of the repair. Every version of a repair counts, not only
# its current one: once a repair is processed the record it replaced is gone,
# whatever happens to the repair later. A repair whose errorROEID is not in
# cat_feedback_error replaces nothing, and the record in error stays.
# ---------------------------------------------------------------------------
def _replaced_by_repairs():
 """Key of each record that a repair replaced under a different firmROEID or Event Date."""
 in_error = (
  spark.table(f"{GOLD_DB}.cat_feedback_error").filter(F.col("error_roe_id").isNotNull()).select(
   F.col("error_roe_id").alias("_error_roe_id"),
   F.col("event_date").alias("_error_event_date"),
   F.col("firm_roe_id").alias("_error_firm_roe_id"),
  ).distinct()
 )
 repairs = None
 for family, (_link, event_hk, _hub, _hub_hk, _imid, satellite) in FAMILY_TABLES.items():
  versions = (
   spark.table(f"{SILVER_DB}.{satellite}")
   .filter((F.col("action_type") == "RPR") & F.col("error_roe_id").isNotNull())
   .select(event_hk, "error_roe_id")
  )
  of_family = _keyed_links(family).join(versions, event_hk).select(*REPLACED_KEY, "error_roe_id")
  repairs = of_family if repairs is None else repairs.unionByName(of_family)
 return (
  repairs.join(in_error, F.col("error_roe_id") == F.col("_error_roe_id"))
  .filter((F.col("_error_event_date") != F.col("event_date")) | (F.col("_error_firm_roe_id") != F.col("firm_roe_id")))
  .select(
   F.col("_error_event_date").alias("event_date"),
   F.col("cat_reporter_imid"),
   F.col("_error_firm_roe_id").alias("firm_roe_id"),
  )
  .distinct()
 )


dlt.view(
 name="v_multileg_replaced_records",
 comment="Keys of the multi-leg records a repair replaced under another firmROEID or Event Date.",
)(_replaced_by_repairs)


# ---------------------------------------------------------------------------
# Delete instructions. A delete instruction has three fields: actionType,
# errorROEID and firmROEID (CAT IM Tech Specs v4.2.0r4, Section 7.6.3, PDF
# p.365). It has no type, so it belongs to no event family, and Silver keeps
# it as received in link_cat_delete_instruction, with the CAT Reporter IMID of
# the file it came in. One for a record that drew no CAT error gives the
# firmROEID. One for a record whose error was in the firmROEID or the
# eventTimestamp must give the errorROEID alone, and the record it names is
# then the one CAT's error feedback pairs with that errorROEID, which
# cat_feedback_error holds.
#
# A record is named by its CAT Reporter IMID and firmROEID: the firmROEID
# begins with the Event Date. "A firmROEID used in a CAT record for which
# received a Delete instruction was reported may be re-used after the Delete
# instruction is processed", so an instruction removes only what was loaded
# before it: a record whose current version is later stands.
#
# An instruction that names no record - its errorROEID is not in
# cat_feedback_error, or it gives neither identifier - stops the pipeline. A
# delete that cannot be applied is not dropped. A firm learns an errorROEID
# from the feedback, so this happens only while the feedback is not loaded.
# The instructions are not multi-leg instructions: nothing in one says what it
# deletes, so every instruction is read, and one that names a record of
# another product finds no multi-leg record and removes nothing.
# ---------------------------------------------------------------------------
def _delete_instructions():
 """For each record a delete instruction names: its CAT Reporter IMID and firmROEID, and when the last instruction was loaded."""
 in_error = (
  spark.table(f"{GOLD_DB}.cat_feedback_error").filter(F.col("error_roe_id").isNotNull()).select(
   F.col("error_roe_id").alias("_error_roe_id"),
   F.col("firm_roe_id").alias("_error_firm_roe_id"),
  ).distinct()
 )
 instructions = spark.table(f"{SILVER_DB}.link_cat_delete_instruction").select(
  "cat_reporter_imid", "error_roe_id", "firm_roe_id", "load_date")
 by_error_only = F.col("firm_roe_id").isNull() & (F.col("error_roe_id") == F.col("_error_roe_id"))
 return (
  instructions.join(in_error, by_error_only, "left")
  .withColumn("firm_roe_id", F.coalesce(F.col("firm_roe_id"), F.col("_error_firm_roe_id")))
  .groupBy("cat_reporter_imid", "firm_roe_id")
  .agg(F.max("load_date").alias("deleted_at"), F.count(F.lit(1)).alias("instructions"))
 )


dlt.expect_all_or_fail({"delete_names_a_record": "firm_roe_id IS NOT NULL"})(
 dlt.view(
  name="v_multileg_delete_instructions",
  comment="The records delete instructions name, by CAT Reporter IMID and firmROEID, and when each was last deleted.",
 )(_delete_instructions)
)


def _standing(events):
 """The events that stand: not deleted by an instruction, and not replaced by a repair under another key."""
 deleted = dlt.read("v_multileg_delete_instructions").select(
  F.col("cat_reporter_imid").alias("_deleted_imid"), F.col("firm_roe_id").alias("_deleted_roe_id"), "deleted_at")
 return (
  events
  .join(deleted, (F.col("cat_reporter_imid") == F.col("_deleted_imid")) & (F.col("firm_roe_id") == F.col("_deleted_roe_id")), "left")
  # A version loaded after the instruction is a firmROEID used again, and stands.
  .filter(F.col("deleted_at").isNull() | (F.col("_version_loaded") > F.col("deleted_at")))
  .join(dlt.read("v_multileg_replaced_records"), REPLACED_KEY, "left_anti")
 )


# ---------------------------------------------------------------------------
# dim_rfq - one row per RFQID as reported
# ---------------------------------------------------------------------------
@dlt.expect_all_or_fail({"dim_rfq_sk_not_null": "dim_rfq_sk IS NOT NULL", "rfq_id_not_null": "rfq_id IS NOT NULL"})
@dlt.table(name="dim_rfq", comment="Requests for quote: what links multi-leg quotes to multi-leg orders.")
def dim_rfq():
 hub = spark.table(f"{SILVER_DB}.hub_rfq")
 return hub.select(
  row_key("rfq_bk").alias("dim_rfq_sk"),
  F.col("rfq_bk").alias("rfq_id"),
  F.col("rfq_hk").alias("dv2_source_hk"),
  F.col("load_dts"),
  F.col("record_source"),
 ).select(*DIM_RFQ_COLUMNS)


# ---------------------------------------------------------------------------
# Order events
# ---------------------------------------------------------------------------
@dlt.view(name="v_multileg_order_events", comment="The current version of each multi-leg order event, with its keys.")
def v_multileg_order_events():
 link = spark.table(f"{SILVER_DB}.link_multileg_event").select(
  "multileg_event_hk", "multileg_order_hk", "firm_roe_id", "event_timestamp", "venue_hk",
  F.col("event_code").alias("cat_event_code"),
  eastern_date("event_timestamp").alias("event_date"),
  F.col("record_source").alias("_link_record_source"), F.col("dv2_source_hk").alias("_link_source_hk"))
 hub = spark.table(f"{SILVER_DB}.hub_multileg_order").select(
  "multileg_order_hk",
  F.col("multileg_order_bk_imid").alias("cat_reporter_imid"),
  eastern_midnight("multileg_order_bk_keyDate").alias("order_key_date"),
  F.col("multileg_order_bk_orderID").alias("cat_order_id"))
 sat = _current("sat_multileg_event_state").select(
  "multileg_event_hk", F.col("load_dts").alias("_version_loaded"), *ORDER_CAT_COLUMNS, "aggregated_orders_json")
 events = _standing(
  link.join(hub, "multileg_order_hk")
  .join(sat, "multileg_event_hk", "left")
  # A delete instruction removes the record; Gold holds what stands.
  .filter(F.col("action_type").isNull() | (F.col("action_type") != "DEL"))
 )
 return (
  _lineage(_with_dimensions(events))
  .withColumn("multileg_order_event_sk", event_key())
  .withColumn("rfq_sk", row_key("rfq_id"))
  .withColumn("dv2_source_hk", F.col("multileg_event_hk"))
  .withColumn("instrument_sk", F.lit(None).cast("bigint"))
  .withColumn("trader_sk", F.lit(None).cast("bigint"))
  .withColumn("desk_sk", F.lit(None).cast("bigint"))
  .withColumn("account_sk", F.lit(None).cast("bigint"))
  .withColumn("multileg_strategy_sk", F.lit(None).cast("bigint"))
 )


@dlt.expect_all_or_fail(_rules("multileg_order_event_sk", ORDER_EVENT_CODES, ORDER_REQUIRED))
@dlt.table(
 name="fact_multileg_order_events",
 comment="One row per multi-leg order event, as held after corrections (CAT IM Tech Specs, Section 5.2).",
 partition_cols=["event_date"],
)
def fact_multileg_order_events():
 return dlt.read("v_multileg_order_events").select(*FACT_MULTILEG_ORDER_EVENTS_COLUMNS)


@dlt.expect_all_or_fail({
 "leg_key_not_null": "multileg_order_leg_sk IS NOT NULL",
 "event_key_not_null": "multileg_order_event_sk IS NOT NULL",
 "leg_side_not_null": "leg_side IS NOT NULL",
 "leg_ratio_quantity_not_null": "leg_ratio_quantity IS NOT NULL",
})
@dlt.table(name="fact_multileg_order_legs", comment="The legs of a multi-leg order event, one row per leg.")
def fact_multileg_order_legs():
 events = dlt.read("v_multileg_order_events").filter(F.col("cat_event_code").isin(ORDER_EVENT_CODES_WITH_LEGS)).select(
  "multileg_order_hk", "multileg_order_event_sk", "event_date", "cat_reporter_imid", "firm_roe_id", "source_file", "source_batch_id")
 link = spark.table(f"{SILVER_DB}.link_multileg_order_leg").select(
  "multileg_order_hk", "multileg_leg_hk", "instrument_hk", "leg_side", "leg_open_close_indicator",
  F.col("leg_ratio").cast("decimal(38,18)").alias("leg_ratio_quantity"))
 leg = spark.table(f"{SILVER_DB}.hub_multileg_leg").select("multileg_leg_hk", "leg_seq")
 state = _current("sat_multileg_leg_state").select(
  "multileg_leg_hk", "leg_ref_id", "leg_symbol", "leg_option_id", "leg_quantity", "leg_price", "leg_status")
 instrument = spark.table(f"{GOLD_DB}.dim_instrument").select(
  F.col("dim_instrument_sk").alias("instrument_sk"), F.col("dv2_source_hk").alias("_instrument_hk"),
  F.col("effective_start_date").alias("_instrument_from"), F.col("effective_end_date").alias("_instrument_to"))
 return (
  events.join(link, "multileg_order_hk").join(leg, "multileg_leg_hk").join(state, "multileg_leg_hk", "left")
  .join(instrument, (F.col("instrument_hk") == F.col("_instrument_hk"))
        & F.col("event_date").between(F.col("_instrument_from"), F.col("_instrument_to")), "left")
  .withColumn("multileg_order_leg_sk", row_key("event_date", "cat_reporter_imid", "firm_roe_id", "leg_seq"))
  .select(*FACT_MULTILEG_ORDER_LEGS_COLUMNS)
 )


# ---------------------------------------------------------------------------
# Quote events
# ---------------------------------------------------------------------------
@dlt.view(name="v_multileg_quote_events", comment="The current version of each multi-leg quote event, with its keys.")
def v_multileg_quote_events():
 link = spark.table(f"{SILVER_DB}.link_multileg_quote_event").select(
  "multileg_quote_event_hk", "multileg_quote_hk", "firm_roe_id", "event_timestamp", "event_date", "venue_hk",
  F.col("event_code").alias("cat_event_code"),
  F.col("record_source").alias("_link_record_source"), F.col("dv2_source_hk").alias("_link_source_hk"))
 hub = spark.table(f"{SILVER_DB}.hub_multileg_quote").select(
  "multileg_quote_hk",
  F.col("multileg_quote_bk_imid").alias("cat_reporter_imid"),
  eastern_midnight("multileg_quote_bk_keyDate").alias("quote_key_date"),
  F.col("multileg_quote_bk_quoteID").alias("quote_id"))
 sat = _current("sat_multileg_quote_event_state").select(
  "multileg_quote_event_hk", F.col("load_dts").alias("_version_loaded"), *QUOTE_CAT_COLUMNS)
 events = _standing(
  link.join(hub, "multileg_quote_hk")
  .join(sat, "multileg_quote_event_hk", "left")
  .filter(F.col("action_type").isNull() | (F.col("action_type") != "DEL"))
 )
 return (
  _lineage(_with_dimensions(events))
  .withColumn("multileg_quote_event_sk", event_key())
  .withColumn("rfq_sk", row_key("rfq_id"))
  .withColumn("dv2_source_hk", F.col("multileg_quote_event_hk"))
 )


@dlt.expect_all_or_fail({
 **_rules("multileg_quote_event_sk", QUOTE_EVENT_CODES, QUOTE_REQUIRED),
 **QUOTE_RETIRED,
 "rfq_resolved": "rfq_sk IS NOT NULL",
 "quote_key_not_null": "quote_key_date IS NOT NULL AND quote_id IS NOT NULL AND rfq_id IS NOT NULL",
})
@dlt.table(
 name="fact_multileg_quote_events",
 comment="One row per multi-leg quote event, as held after corrections (CAT IM Tech Specs, Section 5.2.8).",
 partition_cols=["event_date"],
)
def fact_multileg_quote_events():
 return dlt.read("v_multileg_quote_events").select(*FACT_MULTILEG_QUOTE_EVENTS_COLUMNS)


@dlt.expect_all_or_fail({
 "leg_key_not_null": "multileg_quote_leg_sk IS NOT NULL",
 "event_key_not_null": "multileg_quote_event_sk IS NOT NULL",
 "leg_side_not_null": "leg_side IS NOT NULL",
 "leg_ratio_quantity_not_null": "leg_ratio_quantity IS NOT NULL",
})
@dlt.table(name="fact_multileg_quote_legs", comment="The legs of a multi-leg quote event, one row per leg.")
def fact_multileg_quote_legs():
 events = dlt.read("v_multileg_quote_events").select(
  "multileg_quote_event_hk", "multileg_quote_event_sk", "event_date", "cat_reporter_imid", "firm_roe_id",
  "source_file", "source_batch_id")
 legs = _current("sat_multileg_quote_leg").select(
  "multileg_quote_event_hk", "leg_seq", "leg_ref_id", "leg_symbol", "leg_option_id", "leg_side", "leg_ratio_quantity")
 return (
  events.join(legs, "multileg_quote_event_hk")
  .withColumn("multileg_quote_leg_sk", row_key("event_date", "cat_reporter_imid", "firm_roe_id", "leg_seq"))
  # The Silver quote legs hold the symbol or option ID, not a link to an instrument.
  .withColumn("instrument_sk", F.lit(None).cast("bigint"))
  .select(*FACT_MULTILEG_QUOTE_LEGS_COLUMNS)
 )
