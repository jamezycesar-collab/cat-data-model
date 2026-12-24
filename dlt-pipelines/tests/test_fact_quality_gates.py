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

"""Quality gates on the CAT facts: nullability on required fields, referential checks against dims, event-type cardinality."""
from __future__ import annotations

import pathlib
import re

import pytest
from pyspark.sql import SparkSession, functions as F

GOLD_DB = "gold"

# The three generic event facts (fact_cat_order_events, fact_cat_allocations,
# fact_cat_quotes) were retired on 2026-12-24. The equity facts that replaced
# them are tested in test_equity_gold.py and test_equity_pipeline.py.
SNAPSHOT_GRAIN_FACTS = [
 "fact_cat_customer_records",
]

ALL_FACTS = SNAPSHOT_GRAIN_FACTS

@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-fact-quality-gates").getOrCreate()
)

# ---------------------------------------------------------------------------
# 1. firm_roe_id IS NOT NULL (every fact, every row)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact_name", ALL_FACTS)
def test_firm_roe_id_not_null(spark, fact_name):
 df = spark.table(f"{GOLD_DB}.{fact_name}")
 bad = df.filter(F.col("firm_roe_id").isNull())
 assert bad.count() == 0, (
 f"{fact_name}: {bad.count()} rows have NULL firm_roe_id - "
 f"CAT submission will be rejected by FINRA"
)

# ---------------------------------------------------------------------------
# 2. dv2_source_hk IS NOT NULL (BCBS 239)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact_name", ALL_FACTS)
def test_dv2_source_hk_not_null(spark, fact_name):
 df = spark.table(f"{GOLD_DB}.{fact_name}")
 bad = df.filter(F.col("dv2_source_hk").isNull())
 assert bad.count() == 0, (
 f"{fact_name}: {bad.count()} rows have NULL dv2_source_hk - "
 f"BCBS 239 column-level lineage is broken"
)

# ---------------------------------------------------------------------------
# 3. cat_event_code IS NOT NULL
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact_name", ALL_FACTS)
def test_cat_event_code_not_null(spark, fact_name):
 df = spark.table(f"{GOLD_DB}.{fact_name}")
 bad = df.filter(F.col("cat_event_code").isNull())
 assert bad.count() == 0, (
 f"{fact_name}: {bad.count()} rows missing cat_event_code"
)

# ---------------------------------------------------------------------------
# 5. CAIS snapshot grain: snapshot_date populated
# ---------------------------------------------------------------------------
def test_cais_snapshot_date_populated(spark):
 df = spark.table(f"{GOLD_DB}.fact_cat_customer_records")
 bad = df.filter(F.col("snapshot_date").isNull())
 assert bad.count() == 0, (
 f"fact_cat_customer_records: {bad.count()} CAIS rows missing "
 f"snapshot_date - daily snapshot grain is broken"
)

# ---------------------------------------------------------------------------
# 6. Every cat_event_code MUST exist in dim_event_type seed
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact_name", ALL_FACTS)
def test_cat_event_code_in_dim_event_type(spark, fact_name):
 fact = spark.table(f"{GOLD_DB}.{fact_name}").select("cat_event_code").distinct()
 dim = spark.table(f"{GOLD_DB}.dim_event_type").select("cat_event_code").distinct()

 orphans = fact.join(dim, "cat_event_code", "left_anti")
 assert orphans.count() == 0, (
 f"{fact_name}: {orphans.count()} distinct cat_event_code values "
 f"are not registered in dim_event_type seed of 50"
)

# ---------------------------------------------------------------------------
# 8. load_date populated (ETL audit)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact_name", ALL_FACTS)
def test_load_date_populated(spark, fact_name):
 df = spark.table(f"{GOLD_DB}.{fact_name}")
 bad = df.filter(F.col("load_date").isNull())
 assert bad.count() == 0, (
 f"{fact_name}: {bad.count()} rows missing load_date"
)

# ---------------------------------------------------------------------------
# 9. CAT event taxonomy alignment - event phase matches file type
# ---------------------------------------------------------------------------
def test_cais_file_type_alignment(spark):
 fact = spark.table(f"{GOLD_DB}.fact_cat_customer_records")
 dim = spark.table(f"{GOLD_DB}.dim_event_type")
 joined = (
 fact.alias("f").join(dim.alias("d"), "cat_event_code", "left").select(F.col("d.submission_file_type").alias("file_type")).distinct()
)
 offenders = joined.filter(F.col("file_type") != F.lit("CAIS"))
 assert offenders.count() == 0, (
 f"fact_cat_customer_records contains non-CAIS file types: "
 f"{[r.file_type for r in offenders.collect()]}"
)

# ===========================================================================
# The equity event facts (ddl/equity), as loaded in the Gold database
#
# These three checks were made of the three generic event facts until those
# were retired on 2026-12-24. They read whatever the Gold database holds, so
# on a workspace they test the loaded data. The same checks are run over a
# loaded scenario, where they are known to bite, in test_equity_pipeline.py.
# ===========================================================================
EQUITY_DDL = pathlib.Path(__file__).resolve().parents[2] / "ddl" / "equity" / "02_equity_gold_delta.sql"
EQUITY_EVENT_FACTS = [f"fact_equity_{family}_events" for family in ("order", "quote", "trade", "fulfillment", "allocation")]
EQUITY_FACTS = EQUITY_EVENT_FACTS + ["fact_equity_trade_sides", "fact_equity_fulfillment_sides"]

# ---------------------------------------------------------------------------
# 10. The event date is the date of the event timestamp
#
# "Event Date must represent the date portion of the eventTimestamp reported
# in the record" (CAT IM Tech Specs v4.1.0r15, Section 2.3.3), and "All
# timestamps submitted in STRING format must be in Eastern Time (ET)" (Section
# 2.5, data types). Gold holds the timestamp as an instant, so its date is
# taken in Eastern Time, whatever the session's time zone is.
#
# A timestamp may also be submitted as nanoseconds since 1970 in UTC, and the
# specification does not say which date is the "date portion" of that form.
# Eastern Time is used for both.
# ---------------------------------------------------------------------------
CAT_TIME_ZONE = "America/New_York"

def eastern_date(timestamp_column: str = "event_timestamp"):
 """The Eastern Time calendar date of an instant, independent of the session time zone."""
 return F.expr(
  f"to_date(from_utc_timestamp(to_utc_timestamp({timestamp_column}, current_timezone()), '{CAT_TIME_ZONE}'))")

def event_date_mismatches(df):
 """Rows whose event_date is not the Eastern Time date of their event_timestamp."""
 return df.filter(F.col("event_date").isNull() | F.col("event_timestamp").isNull() | (F.col("event_date") != eastern_date()))

@pytest.mark.parametrize("fact_name", EQUITY_EVENT_FACTS)
def test_equity_event_date_is_the_date_of_the_event_timestamp(spark, fact_name):
 bad = event_date_mismatches(spark.table(f"{GOLD_DB}.{fact_name}")).count()
 assert bad == 0, (
  f"{fact_name}: {bad} rows have an event_date that is not the {CAT_TIME_ZONE} date of event_timestamp - "
  f"the partition, the row key and the firmROEID rule all rest on it"
 )

# ---------------------------------------------------------------------------
# 11. Every equity event is of the file kind the specification gives it
#
# "The events within this Technical Specifications are assigned to File Kind
# 'OrderEvents'" (CAT IM Tech Specs v4.1.0r15, Section 6.1, Schema Version).
# That is every Industry Member event: orders, quotes, trades, fulfillments
# and allocations alike.
# ---------------------------------------------------------------------------
CAT_IM_FILE_KIND = "OrderEvents"

def events_of_another_file_kind(fact, event_types):
 """Distinct (cat_event_code, file kind) of a fact's rows whose event type is unknown or of another file kind."""
 kinds = event_types.select(F.col("cat_event_code").alias("_code"), F.col("submission_file_type").alias("file_kind"))
 return (
  fact.select("cat_event_code").distinct().join(kinds, F.col("cat_event_code") == F.col("_code"), "left")
  .filter(F.col("file_kind").isNull() | (F.col("file_kind") != F.lit(CAT_IM_FILE_KIND)))
  .select("cat_event_code", "file_kind")
 )

@pytest.mark.parametrize("fact_name", EQUITY_EVENT_FACTS)
def test_equity_events_are_of_the_order_events_file_kind(spark, fact_name):
 offenders = events_of_another_file_kind(spark.table(f"{GOLD_DB}.{fact_name}"), spark.table(f"{GOLD_DB}.dim_event_type")).collect()
 assert not offenders, (
  f"{fact_name} holds events that dim_event_type does not give the file kind {CAT_IM_FILE_KIND}: "
  f"{sorted((r['cat_event_code'], r['file_kind']) for r in offenders)}"
 )

# ---------------------------------------------------------------------------
# 12. Columns are in the order the DDL declares them
#
# Nothing breaks when the order differs, because Delta resolves columns by
# name. The order is kept so that SELECT *, positional inserts and a reader
# comparing the table with ddl/equity/02_equity_gold_delta.sql see the same.
# ---------------------------------------------------------------------------
_COLUMN_LINE = re.compile(r"^\s*([a-z_][a-z0-9_]*)\s+(?:STRING|BIGINT|INT|DATE|TIMESTAMP|BOOLEAN|DOUBLE|DECIMAL)\b", re.I)

def equity_ddl_columns(fact_name):
 """Column names of one fact in ddl/equity/02_equity_gold_delta.sql, in declaration order."""
 text = EQUITY_DDL.read_text(encoding="utf-8")
 opening = f"CREATE TABLE IF NOT EXISTS gold.{fact_name} ("
 start = text.index(opening) + len(opening)
 body = text[start:text.index("\nUSING DELTA", start)]
 return [found.group(1) for found in map(_COLUMN_LINE.match, body.split("\n")) if found]

@pytest.mark.parametrize("fact_name", EQUITY_FACTS)
def test_equity_columns_are_in_ddl_order(spark, fact_name):
 expected = equity_ddl_columns(fact_name)
 actual = spark.table(f"{GOLD_DB}.{fact_name}").columns
 assert sorted(actual) == sorted(expected), (
  f"{fact_name}: columns differ from the DDL - missing {sorted(set(expected) - set(actual))}, "
  f"extra {sorted(set(actual) - set(expected))}"
 )
 first_difference = next((i for i, (a, e) in enumerate(zip(actual, expected)) if a != e), None)
 assert actual == expected, (
  f"{fact_name}: column order differs from the DDL from position {first_difference}: "
  f"table has {actual[first_difference]}, DDL has {expected[first_difference]}"
 )
