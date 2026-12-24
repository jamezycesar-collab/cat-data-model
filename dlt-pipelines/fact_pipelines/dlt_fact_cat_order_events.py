# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-pretrade-data-model contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""DLT fact pipeline for CAT order events. Reads the relevant Silver links and sats, joins the needed dims via PIT, applies quality gates, writes fact_cat_order_events."""
import dlt
from pyspark.sql import functions as F

SILVER_DB = spark.conf.get("silver_database", "silver")
GOLD_DB = spark.conf.get("gold_database", "gold")

# ---------------------------------------------------------------------------
# Corrections (CAT IM Tech Specs v4.1.0r15, Section 7.6)
#
# Gold holds the current state: one row per record. Each version a firm
# submits is a row of the Silver detail satellite carrying the CAT actionType:
#   NEW  a new record
#   COR  firm initiated correction; reuses the firmROEID of the original
#   RPR  repair of a record CAT returned an error for; quotes the errorROEID
#   DEL  delete instruction; carries only the firmROEID (or errorROEID)
# The stream is therefore driven by the satellite, so a later version reaches
# Gold, and the target is maintained with apply_changes on the key
# (event_date, cat_reporter_imid, firm_roe_id): NEW inserts, COR and RPR replace
# the row, DEL removes it. Versions are ordered by the satellite's load_date.
# Replaced and removed rows remain in Silver and in the table's change feed.
#
# Silver must supply action_type, error_roe_id, load_date and cat_reporter_imid
# on the detail satellite, and a DEL row must carry the firmROEID of the record
# it deletes.
#
# The reporter. cat_reporter_imid is the CAT Reporter IMID the record was
# reported under. The specification has CATReporterIMID "populated in file
# names and optionally on CAT Events" (CAT IM 2.4.1.1), so Silver must give the
# IMID from the record where it is there and from the file it arrived in
# otherwise, on every row, deletes included. A firm reports under several
# IMIDs, so the IMID is not read from the party.
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Source view - curate CAT-shaped rows from Silver sat + link
# ---------------------------------------------------------------------------
@dlt.view(
 name="v_order_events_curated",
 comment="Curated Silver view producing CAT-event-shaped rows for the fact",
)
def v_order_events_curated():
 sat = spark.readStream.table(f"{SILVER_DB}.sat_order_event_details")
 lnk = spark.table(f"{SILVER_DB}.link_order_event")

 # Stream the satellite (one row per submitted version) and look up its link
 return (
 sat.alias("s").join(
 lnk.alias("l"),
 F.col("l.event_link_hk") == F.col("s.event_link_hk"),
).select(
 F.col("s.firm_roe_id").alias("firm_roe_id"),
 F.col("s.cat_reporter_imid").alias("cat_reporter_imid"),
 F.col("s.action_type").alias("action_type"),
 F.col("s.error_roe_id").alias("error_roe_id"),
 F.col("s.cat_order_id").alias("cat_order_id"),
 F.col("s.cat_event_code").alias("cat_event_code"),
 F.col("l.party_id_bk").alias("party_id_bk"),
 F.col("l.instrument_id_bk").alias("instrument_id_bk"),
 F.col("l.venue_id_bk").alias("venue_id_bk"),
 F.col("l.account_id_bk").alias("account_id_bk"),
 F.col("l.desk_id_bk").alias("desk_id_bk"),
 F.col("l.trader_id_bk").alias("trader_id_bk"),
 F.col("l.counterparty_party_id_bk").alias("counterparty_party_id_bk"),
 F.col("s.event_timestamp").alias("event_timestamp"),
 # A DEL instruction has no timestamp; its Event Date is the prefix of the
 # firmROEID, <Event Date>_<firm ROE Identifier> (CAT IM 2.3.3).
 F.coalesce(
 F.to_date("s.event_timestamp"),
 F.expr("CAST(try_to_timestamp(substring(s.firm_roe_id, 1, 8), 'yyyyMMdd') AS DATE)"),
 ).alias("event_date"),
 F.col("s.event_nanos").alias("event_nanos"),
 F.col("s.received_timestamp").alias("received_timestamp"),
 F.col("s.route_timestamp").alias("route_timestamp"),
 F.col("s.side").alias("side"),
 F.col("s.order_type").alias("order_type"),
 F.col("s.order_capacity").alias("order_capacity"),
 F.col("s.time_in_force").alias("time_in_force"),
 F.col("s.quantity").alias("quantity"),
 F.col("s.leaves_quantity").alias("leaves_quantity"),
 F.col("s.cumulative_filled_quantity").alias("cumulative_filled_quantity"),
 F.col("s.price").alias("price"),
 F.col("s.execution_price").alias("execution_price"),
 F.col("s.execution_quantity").alias("execution_quantity"),
 F.col("s.currency_code").alias("currency_code"),
 F.col("s.handling_instructions").alias("handling_instructions"),
 F.col("s.special_handling_codes").alias("special_handling_codes"),
 F.col("s.display_instruction").alias("display_instruction"),
 F.col("s.iso_flag").alias("iso_flag"),
 F.col("s.short_sale_exempt_flag").alias("short_sale_exempt_flag"),
 F.col("s.solicited_flag").alias("solicited_flag"),
 F.col("s.directed_flag").alias("directed_flag"),
 F.col("s.parent_order_id").alias("parent_order_id"),
 F.col("s.routed_to_venue_mic").alias("routed_to_venue_mic"),
 F.col("s.routed_to_firm_imid").alias("routed_to_firm_imid"),
 F.col("s.original_event_ref").alias("original_event_ref"),
 F.col("s.correction_reason").alias("correction_reason"),
 F.col("s.cancel_reason").alias("cancel_reason"),
 F.col("s.rejection_reason").alias("rejection_reason"),
 F.col("s.source_system").alias("source_system"),
 F.col("l.event_link_hk").alias("dv2_source_hk"),
 # Order in which Silver received the versions of a record.
 F.col("s.load_date").alias("silver_load_date"),
 F.current_timestamp().alias("load_date"),
 F.lit(f"{SILVER_DB}.link_order_event").alias("record_source"),
)
)

# ---------------------------------------------------------------------------
# Deletes identified only by errorROEID. A delete instruction for a record that
# drew a CAT error may give the errorROEID in place of the firmROEID, and must
# do so when the error was in the firmROEID or the eventTimestamp (CAT IM Tech
# Specs v4.1.0r15, Section 7.6.3). Such a row has no key. The record it names
# is the one CAT's error feedback pairs with that errorROEID (Table 156), which
# cat_feedback_error holds, so the firmROEID and the Event Date are filled in
# from there. A delete that gives a firmROEID is left as it is.
#
# A delete whose errorROEID is not in cat_feedback_error stays without a key,
# and the firm_roe_id and event_date gates below stop the update: a delete
# that cannot be applied is not dropped. A firm learns an errorROEID from the
# feedback, so this happens only while the feedback is not yet loaded, and the
# update succeeds once it is.
# This block is kept identical in the three CAT event fact notebooks;
# dlt-pipelines/tests/test_repair_matching.py checks that.
# ---------------------------------------------------------------------------
def with_resolved_deletes(curated, feedback):
 """curated, with firm_roe_id and event_date filled in for deletes that give only an errorROEID."""
 originals = (
 feedback.filter(F.col("error_roe_id").isNotNull()).select(
 F.col("error_roe_id").alias("fb_error_roe_id"),
 F.col("event_date").alias("fb_event_date"),
 F.col("firm_roe_id").alias("fb_firm_roe_id"),
).distinct()
)
 keyless_delete = (F.col("action_type") == F.lit("DEL")) & F.col("firm_roe_id").isNull()
 joined = curated.join(originals, keyless_delete & (F.col("error_roe_id") == F.col("fb_error_roe_id")), "left")
 filled = {
 "firm_roe_id": F.coalesce(F.col("firm_roe_id"), F.col("fb_firm_roe_id")),
 "event_date": F.coalesce(F.col("event_date"), F.col("fb_event_date")),
 }
 return joined.select(*[filled.get(name, F.col(name)).alias(name) for name in curated.columns])

# ---------------------------------------------------------------------------
# DQ gates (HARD FAIL - halt pipeline if any row violates)
# ---------------------------------------------------------------------------
@dlt.expect_all_or_fail(
 {
 "firm_roe_id_required": "firm_roe_id IS NOT NULL",
 "cat_reporter_imid_required": "cat_reporter_imid IS NOT NULL",
 "delete_names_a_record": "action_type <> 'DEL' OR firm_roe_id IS NOT NULL OR error_roe_id IS NOT NULL",
 "dv2_source_hk_required": "dv2_source_hk IS NOT NULL",
 "action_type_enum": "action_type IN ('NEW','COR','RPR','DEL')",
 "rpr_has_error_roe_id": "action_type <> 'RPR' OR error_roe_id IS NOT NULL",
 "new_has_no_error_roe_id": "action_type <> 'NEW' OR error_roe_id IS NULL",
 "silver_load_date_required": "silver_load_date IS NOT NULL",
 "cat_event_code_required": "action_type = 'DEL' OR cat_event_code IS NOT NULL",
 "event_timestamp_required": "action_type = 'DEL' OR event_timestamp IS NOT NULL",
 "event_date_required": "event_date IS NOT NULL",
 "cat_event_code_format": "action_type = 'DEL' OR cat_event_code RLIKE '^[A-Z]{3,10}(_[A-Z])?$'",
 "side_enum": "side IS NULL OR side IN ('BUY','SELL','SELL_SHORT','SELL_SHORT_EXEMPT')",
 }
)
@dlt.view(
 name="v_order_events_validated",
 comment="Order-event stream after hard-fail DQ gates",
)
def v_order_events_validated():
 return with_resolved_deletes(
 dlt.read_stream("v_order_events_curated"),
 spark.table(f"{GOLD_DB}.cat_feedback_error"),
)

# ---------------------------------------------------------------------------
# Join to Gold dims to resolve surrogate keys (point-in-time via effective
# date window - BETWEEN effective_start_date AND effective_end_date)
# ---------------------------------------------------------------------------
@dlt.view(name="v_order_events_enriched")
def v_order_events_enriched():
 e = dlt.read_stream("v_order_events_validated")

 dim_party = spark.table(f"{GOLD_DB}.dim_party")
 dim_cat_reporter = spark.table(f"{GOLD_DB}.dim_cat_reporter")
 dim_instrument = spark.table(f"{GOLD_DB}.dim_instrument")
 dim_venue = spark.table(f"{GOLD_DB}.dim_venue")
 dim_account = spark.table(f"{GOLD_DB}.dim_account")
 dim_desk = spark.table(f"{GOLD_DB}.dim_desk")
 dim_trader = spark.table(f"{GOLD_DB}.dim_trader")

 return (
 e.alias("e").join(
 dim_cat_reporter.alias("r"),
 (F.col("e.cat_reporter_imid") == F.col("r.cat_reporter_imid"))
 & (F.col("e.event_date").between(F.col("r.effective_start_date"), F.col("r.effective_end_date"))),
 "left",
).join(
 dim_party.alias("p"),
 (F.col("e.party_id_bk") == F.col("p.party_id_bk"))
 & (F.col("e.event_date").between(F.col("p.effective_start_date"), F.col("p.effective_end_date"))),
 "left",
).join(
 dim_instrument.alias("i"),
 (F.col("e.instrument_id_bk") == F.col("i.instrument_id_bk"))
 & (F.col("e.event_date").between(F.col("i.effective_start_date"), F.col("i.effective_end_date"))),
 "left",
).join(
 dim_venue.alias("v"),
 (F.col("e.venue_id_bk") == F.col("v.venue_id_bk"))
 & (F.col("e.event_date").between(F.col("v.effective_start_date"), F.col("v.effective_end_date"))),
 "left",
).join(
 dim_account.alias("a"),
 (F.col("e.account_id_bk") == F.col("a.account_id_bk"))
 & (F.col("e.event_date").between(F.col("a.effective_start_date"), F.col("a.effective_end_date"))),
 "left",
).join(
 dim_desk.alias("d"),
 (F.col("e.desk_id_bk") == F.col("d.desk_id_bk"))
 & (F.col("e.event_date").between(F.col("d.effective_start_date"), F.col("d.effective_end_date"))),
 "left",
).join(
 dim_trader.alias("t"),
 (F.col("e.trader_id_bk") == F.col("t.trader_id_bk"))
 & (F.col("e.event_date").between(F.col("t.effective_start_date"), F.col("t.effective_end_date"))),
 "left",
).join(
 dim_party.alias("cp"),
 (F.col("e.counterparty_party_id_bk") == F.col("cp.party_id_bk"))
 & (F.col("e.event_date").between(F.col("cp.effective_start_date"), F.col("cp.effective_end_date"))),
 "left",
).select(
 # Columns are selected in the order of the fact's DDL (ddl/gold/02_fact_tables.sql).
 "e.event_date", "e.firm_roe_id", "e.cat_reporter_imid", "e.action_type", "e.error_roe_id", "e.cat_order_id", "e.cat_event_code",
 F.col("p.dim_party_sk").alias("dim_party_sk"),
 F.col("r.dim_cat_reporter_sk").alias("cat_reporter_sk"),
 F.col("i.dim_instrument_sk").alias("dim_instrument_sk"),
 F.col("v.dim_venue_sk").alias("dim_venue_sk"),
 F.col("a.dim_account_sk").alias("dim_account_sk"),
 F.col("d.dim_desk_sk").alias("dim_desk_sk"),
 F.col("t.dim_trader_sk").alias("dim_trader_sk"),
 F.col("cp.dim_party_sk").alias("counterparty_party_sk"),
 "e.event_timestamp", "e.event_nanos",
 "e.received_timestamp", "e.route_timestamp",
 "e.side", "e.order_type", "e.order_capacity", "e.time_in_force",
 "e.quantity", "e.leaves_quantity", "e.cumulative_filled_quantity",
 "e.price", "e.execution_price", "e.execution_quantity",
 "e.currency_code", "e.handling_instructions", "e.special_handling_codes",
 "e.display_instruction", "e.iso_flag", "e.short_sale_exempt_flag",
 "e.solicited_flag", "e.directed_flag", "e.parent_order_id",
 "e.routed_to_venue_mic", "e.routed_to_firm_imid",
 "e.original_event_ref", "e.correction_reason",
 "e.cancel_reason", "e.rejection_reason",
 "e.dv2_source_hk", "e.source_system", "e.load_date", "e.record_source",
 "e.silver_load_date",
)
)

# ---------------------------------------------------------------------------
# The fact's own row key. It is deterministic, as the dimension keys are: the
# 64-bit xxHash of the record's business key - the Event Date, the CAT Reporter
# IMID and the firmROEID - joined by the unit separator. Those three are the
# scope in which the specification makes a firmROEID unique (CAT IM Tech Specs
# v4.1.0r15, Section 2.3.3). The same record gets the same key on every run and
# after a full refresh, and a correction or repair, which replaces the row,
# keeps it. It is not an identity or a sequence. The IMID as reported is used,
# not cat_reporter_sk, so the key does not change when the reporter's
# dimension history is restated.
# This block is kept identical in the three CAT event fact notebooks;
# dlt-pipelines/tests/test_surrogate_keys.py checks that.
# ---------------------------------------------------------------------------
FACT_KEY_SEPARATOR = "\u001f"
FACT_KEY_PARTS = ["event_date", "cat_reporter_imid", "firm_roe_id"]

def with_fact_key(df, sk_col):
 """Add sk_col as the first column: the 64-bit xxHash of FACT_KEY_PARTS. NULL if any part is NULL."""
 all_present = F.lit(True)
 for name in FACT_KEY_PARTS:
  all_present = all_present & F.col(name).isNotNull()
 hashed = F.xxhash64(F.concat_ws(FACT_KEY_SEPARATOR, *[F.col(name).cast("string") for name in FACT_KEY_PARTS]))
 return df.select(F.when(all_present, hashed).alias(sk_col), "*")

# ---------------------------------------------------------------------------
# Repairs that change the record's key. A repair quotes the errorROEID that CAT
# assigned to the record in error (CAT IM Tech Specs v4.1.0r15, Section 7.6.1).
# When the error was in the firmROEID or the eventTimestamp, the repaired
# record has a different key from the original, so it would be inserted beside
# it. CAT's error feedback pairs each errorROEID with the original record
# (Table 156), and cat_feedback_error holds that pairing. For each such repair
# this adds a delete for the original's key, so the repair replaces it.
#
# The original is taken to have been reported under the CAT Reporter IMID of
# the repair. A repair whose errorROEID is not in cat_feedback_error when it is
# processed is inserted as it is, and the original stays.
# This block is kept identical in the three CAT event fact notebooks;
# dlt-pipelines/tests/test_repair_matching.py checks that.
# ---------------------------------------------------------------------------
def with_superseded_originals(changes, feedback):
 """changes, plus one DEL row for each original that a repair replaces under a different key."""
 originals = (
 feedback.filter(F.col("error_roe_id").isNotNull()).select(
 F.col("error_roe_id").alias("fb_error_roe_id"),
 F.col("event_date").alias("fb_event_date"),
 F.col("firm_roe_id").alias("fb_firm_roe_id"),
).distinct()
)
 moved = (
 changes.filter((F.col("action_type") == F.lit("RPR")) & F.col("error_roe_id").isNotNull()).join(
 originals, F.col("error_roe_id") == F.col("fb_error_roe_id")
).filter(
 (F.col("fb_event_date") != F.col("event_date")) | (F.col("fb_firm_roe_id") != F.col("firm_roe_id"))
)
)
 carried = {
 "event_date": F.col("fb_event_date"),
 "firm_roe_id": F.col("fb_firm_roe_id"),
 "cat_reporter_imid": F.col("cat_reporter_imid"),
 "action_type": F.lit("DEL"),
 "silver_load_date": F.col("silver_load_date"),
 }
 deletes = moved.select(*[
 carried.get(name, F.lit(None)).cast(changes.schema[name].dataType).alias(name) for name in changes.columns
 ])
 return changes.unionByName(deletes)

# ---------------------------------------------------------------------------
# Key gates. The row key is required on every row, deletes included. The
# dimension keys are not known for a delete, which carries only the record's
# key, so they are required on every other row.
# ---------------------------------------------------------------------------
@dlt.expect_all_or_fail(
 {
 "order_event_fact_sk_not_null": "order_event_fact_sk IS NOT NULL",
 "sk_reporter_resolved": "action_type = 'DEL' OR cat_reporter_sk IS NOT NULL",
 "sk_party_resolved": "action_type = 'DEL' OR dim_party_sk IS NOT NULL",
 "sk_instrument_resolved": "action_type = 'DEL' OR dim_instrument_sk IS NOT NULL",
 }
)
@dlt.view(name="v_order_events_changes")
def v_order_events_changes():
 changes = with_superseded_originals(
 dlt.read_stream("v_order_events_enriched"),
 spark.table(f"{GOLD_DB}.cat_feedback_error"),
)
 return with_fact_key(changes, "order_event_fact_sk")

# ---------------------------------------------------------------------------
# Target - current state of each record, maintained by apply_changes.
# ---------------------------------------------------------------------------
dlt.create_streaming_table(
 name="fact_cat_order_events",
 comment="CAT order-event grain fact - current state of each record, partitioned by event_date",
 partition_cols=["event_date"],
 table_properties={
 "delta.enableChangeDataFeed": "true",
 "delta.autoOptimize.optimizeWrite": "true",
 "delta.autoOptimize.autoCompact": "true",
 "subject_area": "gold_fact",
 "cat_submission_file_type": "OrderEvents",
 "grain": "one row per CAT order event",
 },
)

dlt.apply_changes(
 target="fact_cat_order_events",
 source="v_order_events_changes",
 keys=["event_date", "cat_reporter_imid", "firm_roe_id"],
 sequence_by=F.col("silver_load_date"),
 apply_as_deletes=F.expr("action_type = 'DEL'"),
 except_column_list=["silver_load_date"],
 stored_as_scd_type=1,
)
