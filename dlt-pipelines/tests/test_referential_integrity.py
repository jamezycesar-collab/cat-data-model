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

# The equity event facts (ddl/equity). The three generic event facts they
# replaced (fact_cat_order_events, fact_cat_allocations, fact_cat_quotes) were
# retired on 2026-12-24.
EVENT_FACTS = [
 "fact_equity_order_events",
 "fact_equity_quote_events",
 "fact_equity_trade_events",
 "fact_equity_fulfillment_events",
 "fact_equity_allocation_events",
]

# What an equity event refers to: (dim table, fact SK col, dim SK col). Only the
# reporting firm is required; the other five are optional (see CLAUDE.md,
# "Equity references").
EQUITY_REFERENCES = [
 ("dim_party", "party_sk", "dim_party_sk"),
 ("dim_instrument", "instrument_sk", "dim_instrument_sk"),
 ("dim_venue", "venue_sk", "dim_venue_sk"),
 ("dim_account", "account_sk", "dim_account_sk"),
 ("dim_desk", "desk_sk", "dim_desk_sk"),
 ("dim_trader", "trader_sk", "dim_trader_sk"),
]

# Fact -> (dim table, fact SK col, dim SK col, fact date col)
FACT_DIM_MATRIX = [
 (fact, dim, fact_sk, dim_sk, "event_date") for fact in EVENT_FACTS for dim, fact_sk, dim_sk in EQUITY_REFERENCES
] + [
 # fact_cat_customer_records (CAIS snapshot grain)
 ("fact_cat_customer_records", "dim_party", "dim_party_sk", "dim_party_sk", "snapshot_date"),
 ("fact_cat_customer_records", "dim_account", "dim_account_sk", "dim_account_sk", "snapshot_date"),
]

# ---------------------------------------------------------------------------
# 1. Critical SKs are NOT NULL (hard fail - already enforced in DLT)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact,dim,fact_sk,dim_sk,date_col", [
 r for r in FACT_DIM_MATRIX if r[1] == "dim_party"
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
# through party_sk.
#
# fact_cat_customer_records is left out: its firm_roe_id is a CAIS submission
# identifier, not a CAT Firm ROE ID.
# ---------------------------------------------------------------------------
FIRM_ROE_ID_MAX_LENGTH = 64
FIRM_ROE_ID_PATTERN = r"^[0-9]{8}_.+$"

@pytest.mark.parametrize("fact,date_col", [(fact, "event_date") for fact in EVENT_FACTS])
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
# reporter submits for a date, whatever its event type, so the equity event
# facts are checked together and a value used once in two different facts is
# a duplicate.
#
# Each fact carries the reporter's IMID in cat_reporter_imid, so the rule is
# checked on the facts' own columns.
#
# fact_cat_customer_records is left out, as in test 7.
# ---------------------------------------------------------------------------
def test_firm_roe_id_unique_per_event_date_and_reporter_imid(spark):
 events = None
 for fact in EVENT_FACTS:
  rows = (
  spark.table(f"{GOLD_DB}.{fact}").filter(F.col("firm_roe_id").isNotNull()).select("event_date", "cat_reporter_imid", "firm_roe_id", F.lit(fact).alias("fact"))
 )
  events = rows if events is None else events.unionByName(rows)
 duplicates = (
 events.groupBy("event_date", "cat_reporter_imid", "firm_roe_id").agg(F.count(F.lit(1)).alias("records"), F.collect_set("fact").alias("facts")).filter(F.col("records") > 1)
)
 sample = [
 (str(r["event_date"]), r["cat_reporter_imid"], r["firm_roe_id"], r["records"], sorted(r["facts"]))
 for r in duplicates.orderBy("event_date", "cat_reporter_imid", "firm_roe_id").limit(5).collect()
 ]
 assert duplicates.count() == 0, (
 f"{duplicates.count()} firm_roe_id values are used by more than one "
 f"record for the same event_date and cat_reporter_imid; first few as "
 f"(event_date, cat_reporter_imid, firm_roe_id, records, facts): {sample}"
)

# ---------------------------------------------------------------------------
# 9. Every CAT event names the IMID it was reported under, and that IMID is a
# known reporter
#
# The CATReporterIMID "identifies the Industry Member whose data is represented
# in the CAT Event" (CAT IM Tech Specs v4.1.0r15, Section 2.4.1.1), and
# firmROEID is unique only within it (Section 2.3.3). Each event fact carries
# it in cat_reporter_imid, and cat_reporter_sk points at the version of
# dim_cat_reporter in force on the event date. The IMID on the fact must be the
# IMID of that version.
#
# fact_cat_customer_records is left out: it is a CAIS snapshot and has no
# reporter column.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", EVENT_FACTS)
def test_event_names_a_known_reporter(spark, fact):
 f = spark.table(f"{GOLD_DB}.{fact}").select("event_date", "cat_reporter_imid", "cat_reporter_sk")
 unnamed = f.filter(F.col("cat_reporter_imid").isNull() | F.col("cat_reporter_sk").isNull()).count()
 assert unnamed == 0, f"{fact}: {unnamed} rows have no cat_reporter_imid or no cat_reporter_sk"
 r = spark.table(f"{GOLD_DB}.dim_cat_reporter").select(
 F.col("dim_cat_reporter_sk").alias("cat_reporter_sk"), F.col("cat_reporter_imid").alias("r_imid"),
 "effective_start_date", "effective_end_date",
)
 joined = f.join(r, "cat_reporter_sk", "left")
 wrong = joined.filter(
 F.col("r_imid").isNull()
 | (F.col("r_imid") != F.col("cat_reporter_imid"))
 | ~F.col("event_date").between(F.col("effective_start_date"), F.col("effective_end_date"))
).count()
 assert wrong == 0, (
 f"{fact}: {wrong} rows have a cat_reporter_sk that is not in dim_cat_reporter, "
 f"is another IMID's, or is not the version in force on the event date"
)

# ---------------------------------------------------------------------------
# 10. The reporting firm on an event is the firm its IMID belongs to
#
# party_sk is found through the reporter (the pipeline looks up the party the
# IMID belonged to on the event date), and dim_cat_reporter says which party
# that is. A disagreement means the fact was not loaded that way.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", EVENT_FACTS)
def test_reporting_firm_is_the_firm_of_the_reporter_imid(spark, fact):
 f = spark.table(f"{GOLD_DB}.{fact}").select(F.col("party_sk").alias("dim_party_sk"), "cat_reporter_sk")
 r = spark.table(f"{GOLD_DB}.dim_cat_reporter").select(
 F.col("dim_cat_reporter_sk").alias("cat_reporter_sk"), F.col("party_id_bk").alias("reporter_party_id_bk"))
 p = spark.table(f"{GOLD_DB}.dim_party").select("dim_party_sk", "party_id_bk")
 differing = f.join(r, "cat_reporter_sk").join(p, "dim_party_sk").filter(
 F.col("party_id_bk") != F.col("reporter_party_id_bk")).count()
 assert differing == 0, (
 f"{fact}: {differing} rows name a reporting firm (party_sk) that is not the firm "
 f"their cat_reporter_imid belongs to in dim_cat_reporter"
)
