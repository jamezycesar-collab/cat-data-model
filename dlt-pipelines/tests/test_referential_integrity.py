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

"""Referential integrity between the fact tables and their dims, including PIT surrogate-key presence."""
from __future__ import annotations

import pytest
from pyspark.sql import SparkSession, functions as F

GOLD_DB = "gold"

@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-referential-integrity").getOrCreate()
)

# Fact -> (dim table, fact SK col, dim SK col, fact date col)
FACT_DIM_MATRIX = [
 # fact_cat_order_events
 ("fact_cat_order_events", "dim_party", "dim_party_sk", "dim_party_sk", "event_date"),
 ("fact_cat_order_events", "dim_instrument", "dim_instrument_sk", "dim_instrument_sk", "event_date"),
 ("fact_cat_order_events", "dim_venue", "dim_venue_sk", "dim_venue_sk", "event_date"),
 ("fact_cat_order_events", "dim_account", "dim_account_sk", "dim_account_sk", "event_date"),
 ("fact_cat_order_events", "dim_desk", "dim_desk_sk", "dim_desk_sk", "event_date"),
 ("fact_cat_order_events", "dim_trader", "dim_trader_sk", "dim_trader_sk", "event_date"),

 # fact_cat_allocations
 ("fact_cat_allocations", "dim_party", "dim_party_sk", "dim_party_sk", "event_date"),
 ("fact_cat_allocations", "dim_instrument", "dim_instrument_sk", "dim_instrument_sk", "event_date"),
 ("fact_cat_allocations", "dim_account", "dim_account_sk", "dim_account_sk", "event_date"),
 ("fact_cat_allocations", "dim_desk", "dim_desk_sk", "dim_desk_sk", "event_date"),

 # fact_cat_quotes
 ("fact_cat_quotes", "dim_party", "dim_party_sk", "dim_party_sk", "event_date"),
 ("fact_cat_quotes", "dim_instrument", "dim_instrument_sk", "dim_instrument_sk", "event_date"),
 ("fact_cat_quotes", "dim_venue", "dim_venue_sk", "dim_venue_sk", "event_date"),
 ("fact_cat_quotes", "dim_trader", "dim_trader_sk", "dim_trader_sk", "event_date"),

 # fact_cat_customer_records (CAIS snapshot grain)
 ("fact_cat_customer_records", "dim_party", "dim_party_sk", "dim_party_sk", "snapshot_date"),
 ("fact_cat_customer_records", "dim_account", "dim_account_sk", "dim_account_sk", "snapshot_date"),
]

# ---------------------------------------------------------------------------
# 1. Critical SKs are NOT NULL (hard fail - already enforced in DLT)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact,dim,fact_sk,dim_sk,date_col", [
 r for r in FACT_DIM_MATRIX if r[1] in ("dim_party", "dim_instrument")
])
def test_critical_sks_not_null(spark, fact, dim, fact_sk, dim_sk, date_col):
 df = spark.table(f"{GOLD_DB}.{fact}")
 bad = df.filter(F.col(fact_sk).isNull())
 assert bad.count() == 0, (
 f"{fact}: {bad.count()} rows have NULL {fact_sk} - "
 f"DLT hard-fail gate has been bypassed"
)

# ---------------------------------------------------------------------------
# 2. Every resolved SK must match a real dim row
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact,dim,fact_sk,dim_sk,date_col", FACT_DIM_MATRIX)
def test_sk_resolves_to_dim(spark, fact, dim, fact_sk, dim_sk, date_col):
 f = (
 spark.table(f"{GOLD_DB}.{fact}").filter(F.col(fact_sk).isNotNull()).select(fact_sk).distinct()
)
 d = spark.table(f"{GOLD_DB}.{dim}").select(dim_sk).distinct()
 orphans = f.join(d, f[fact_sk] == d[dim_sk], "left_anti")
 assert orphans.count() == 0, (
 f"{fact}.{fact_sk}: {orphans.count()} distinct values do NOT "
 f"exist in {dim}.{dim_sk}"
)

# ---------------------------------------------------------------------------
# 3. Point-in-time correctness - dim row must have been active on fact date
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact,dim,fact_sk,dim_sk,date_col", FACT_DIM_MATRIX)
def test_point_in_time_correctness(spark, fact, dim, fact_sk, dim_sk, date_col):
 f = spark.table(f"{GOLD_DB}.{fact}").filter(F.col(fact_sk).isNotNull())
 d = spark.table(f"{GOLD_DB}.{dim}")

 joined = (
 f.alias("f").join(d.alias("d"), F.col(f"f.{fact_sk}") == F.col(f"d.{dim_sk}"), "left")
)
 offenders = joined.filter(
 (F.col(f"f.{date_col}") < F.col("d.effective_start_date"))
 | (F.col(f"f.{date_col}") > F.col("d.effective_end_date"))
)
 assert offenders.count() == 0, (
 f"{fact} -> {dim}: {offenders.count()} rows reference a dim "
 f"version NOT effective on {date_col} - point-in-time joins "
 f"are broken, late-arriving data handling is off"
)

# ---------------------------------------------------------------------------
# 4. counterparty_party_sk (where populated) must resolve to dim_party
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", ["fact_cat_order_events", "fact_cat_quotes"])
def test_counterparty_party_sk_resolves(spark, fact):
 f = (
 spark.table(f"{GOLD_DB}.{fact}").filter(F.col("counterparty_party_sk").isNotNull()).select("counterparty_party_sk").distinct()
)
 d = spark.table(f"{GOLD_DB}.dim_party").select("dim_party_sk").distinct()
 orphans = f.join(d, f.counterparty_party_sk == d.dim_party_sk, "left_anti")
 assert orphans.count() == 0, (
 f"{fact}.counterparty_party_sk: {orphans.count()} orphan references"
)

# ---------------------------------------------------------------------------
# 5. allocations.parent_execution_id must trace back to order events
# ---------------------------------------------------------------------------
def test_allocations_parent_execution_in_order_events(spark):
 a = (
 spark.table(f"{GOLD_DB}.fact_cat_allocations").filter(F.col("parent_execution_id").isNotNull()).select(F.col("parent_execution_id").alias("exec_id"),
 F.col("cat_order_id")).distinct()
)
 o = (
 spark.table(f"{GOLD_DB}.fact_cat_order_events").select("cat_order_id").distinct()
)
 orphans = a.join(o, "cat_order_id", "left_anti")
 # Allow a small tolerance - some allocations may arrive before the
 # matching order event in intraday windows; FINRA CAT permits
 # cross-file linkage completion within T+3.
 assert orphans.count() == 0, (
 f"fact_cat_allocations: {orphans.count()} parent_execution_id / "
 f"cat_order_id pairs have no matching order event - "
 f"late-arriving OR orphan allocation"
)

# ---------------------------------------------------------------------------
# 6. feedback errors must reference a real submission batch
# ---------------------------------------------------------------------------
def test_feedback_error_batch_id_resolves(spark):
 e = (
 spark.table(f"{GOLD_DB}.cat_feedback_error").select("batch_id").distinct()
)
 b = (
 spark.table(f"{GOLD_DB}.cat_submission_batch").select("batch_id").distinct()
)
 orphans = e.join(b, "batch_id", "left_anti")
 assert orphans.count() == 0, (
 f"cat_feedback_error: {orphans.count()} distinct batch_id values "
 f"do NOT exist in cat_submission_batch - FINRA feedback "
 f"reconciliation is broken"
)

# ---------------------------------------------------------------------------
# 7. firm_roe_id is a well-formed Firm ROE ID
#
# firmROEID identifies one record, not a firm: "the internal identifier
# assigned by the Industry Member to uniquely represent a record in CAT"
# (CAT IM Tech Specs v4.1.0r15, Section 2.3.3). It is Text (64), formatted as
# <Event Date>_<firm ROE Identifier>, and "Event Date must represent the date
# portion of the eventTimestamp reported in the record". dim_party has no such
# column, so there is nothing to join on. That the reporting firm exists in
# dim_party, and was effective on the event date, is covered by tests 2 and 3
# through dim_party_sk.
#
# fact_cat_customer_records is left out: its firm_roe_id is a CAIS submission
# identifier, not a CAT Firm ROE ID.
# ---------------------------------------------------------------------------
FIRM_ROE_ID_MAX_LENGTH = 64
FIRM_ROE_ID_PATTERN = r"^[0-9]{8}_.+$"

@pytest.mark.parametrize("fact,date_col", [
 ("fact_cat_order_events", "event_date"),
 ("fact_cat_allocations", "event_date"),
 ("fact_cat_quotes", "event_date"),
])
def test_firm_roe_id_is_well_formed(spark, fact, date_col):
 df = spark.table(f"{GOLD_DB}.{fact}").filter(F.col("firm_roe_id").isNotNull())
 expected_prefix = F.concat(F.date_format(F.col(date_col), "yyyyMMdd"), F.lit("_"))
 bad = df.filter(
 ~F.col("firm_roe_id").rlike(FIRM_ROE_ID_PATTERN)
 | (F.length(F.col("firm_roe_id")) > F.lit(FIRM_ROE_ID_MAX_LENGTH))
 | ~F.coalesce(F.col("firm_roe_id").startswith(expected_prefix), F.lit(False))
)
 assert bad.count() == 0, (
 f"{fact}: {bad.count()} rows have a firm_roe_id that is not "
 f"<Event Date>_<firm ROE Identifier> for the row's {date_col}, "
 f"or is longer than {FIRM_ROE_ID_MAX_LENGTH} characters"
)

# ---------------------------------------------------------------------------
# 8. firm_roe_id is unique per Event Date and CAT Reporter IMID
#
# "The firmROEID must be unique for the Event Date and CAT Reporter IMID"
# (CAT IM Tech Specs v4.1.0r15, Section 2.3.3). The rule covers every record a
# reporter submits for a date, whatever its event type, so the three event
# facts are checked together and a value used once in two different facts is
# a duplicate.
#
# The facts carry no reporter IMID column. The reporter is the party behind
# dim_party_sk, which each fact documents as its reporting (or quoting) firm,
# and its IMID is dim_party.cat_imid. Rows whose reporter has no cat_imid are
# grouped together under NULL, so a duplicate among them is still reported.
#
# fact_cat_customer_records is left out, as in test 7.
# ---------------------------------------------------------------------------
EVENT_FACTS = ["fact_cat_order_events", "fact_cat_allocations", "fact_cat_quotes"]

def test_firm_roe_id_unique_per_event_date_and_reporter_imid(spark):
 reporters = spark.table(f"{GOLD_DB}.dim_party").select("dim_party_sk", "cat_imid")
 events = None
 for fact in EVENT_FACTS:
  rows = (
  spark.table(f"{GOLD_DB}.{fact}").filter(F.col("firm_roe_id").isNotNull()).select("event_date", "dim_party_sk", "firm_roe_id", F.lit(fact).alias("fact"))
 )
  events = rows if events is None else events.unionByName(rows)
 duplicates = (
 events.join(reporters, "dim_party_sk", "left").groupBy("event_date", "cat_imid", "firm_roe_id").agg(F.count(F.lit(1)).alias("records"), F.collect_set("fact").alias("facts")).filter(F.col("records") > F.lit(1))
)
 sample = [
 (str(r["event_date"]), r["cat_imid"], r["firm_roe_id"], r["records"], sorted(r["facts"]))
 for r in duplicates.orderBy("event_date", "cat_imid", "firm_roe_id").limit(5).collect()
 ]
 assert duplicates.count() == 0, (
 f"{duplicates.count()} firm_roe_id values are used by more than one "
 f"record for the same event_date and reporter cat_imid; first few as "
 f"(event_date, cat_imid, firm_roe_id, records, facts): {sample}"
)

# ---------------------------------------------------------------------------
# 9. The reporting firm of every CAT event carries a CAT IMID
#
# The CATReporterIMID "identifies the Industry Member whose data is represented
# in the CAT Event" (CAT IM Tech Specs v4.1.0r15, Section 2.4.1.1), and
# firmROEID is unique only within it (Section 2.3.3). In Gold the reporter's
# IMID is read from dim_party.cat_imid through dim_party_sk
# (v_cat_order_reconstruction in ddl/gold/04_consumption_views.sql), so a
# reporting firm without one is a defect. Tests 1 to 3 check that the firm
# resolves; this checks that it can be named to CAT. Test 8 groups reporters
# with no cat_imid together, so it does not report them.
#
# fact_cat_customer_records is left out: it is a CAIS snapshot, and its DDL
# does not say that dim_party_sk is the reporting firm.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", [
 "fact_cat_order_events",
 "fact_cat_allocations",
 "fact_cat_quotes",
])
def test_reporting_firm_has_cat_imid(spark, fact):
 f = spark.table(f"{GOLD_DB}.{fact}").select("dim_party_sk").distinct()
 p = (
 spark.table(f"{GOLD_DB}.dim_party").filter(F.col("cat_imid").isNotNull()).select("dim_party_sk").distinct()
)
 missing = f.join(p, "dim_party_sk", "left_anti")
 assert missing.count() == 0, (
 f"{fact}: {missing.count()} distinct dim_party_sk values are reporting "
 f"firms with no dim_party.cat_imid - the events cannot be attributed "
 f"to a CAT Reporter IMID"
)
