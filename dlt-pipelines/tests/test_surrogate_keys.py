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

"""The deterministic surrogate key of the six SCD2 dimensions: one definition in all six notebooks, stable, unique per version."""
from __future__ import annotations

import ast
import datetime
import pathlib

import pytest
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import TimestampType

DIM_PIPELINES = pathlib.Path(__file__).resolve().parents[1] / "dim_pipelines"
GOLD_DB = "gold"

# dimension -> business key column
SCD2_DIMS = {
 "party": "party_id_bk",
 "instrument": "instrument_id_bk",
 "venue": "venue_id_bk",
 "account": "account_id_bk",
 "desk": "desk_id_bk",
 "trader": "trader_id_bk",
 "cat_reporter": "cat_reporter_imid",
}
KEY_BLOCK_NAMES = ("SURROGATE_KEY_SEPARATOR", "_stable_string", "with_surrogate_key")

def _key_block(dim: str) -> str:
 """Source of the surrogate-key definitions in one notebook, in file order."""
 source = (DIM_PIPELINES / f"dlt_dim_{dim}.py").read_text(encoding="utf-8")
 found = {}
 for node in ast.parse(source).body:
  if isinstance(node, ast.FunctionDef) and node.name in KEY_BLOCK_NAMES:
   found[node.name] = ast.get_source_segment(source, node)
  elif isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) in KEY_BLOCK_NAMES:
   found[node.targets[0].id] = ast.get_source_segment(source, node)
 assert set(found) == set(KEY_BLOCK_NAMES), f"dlt_dim_{dim}.py: found only {sorted(found)}"
 return "\n\n".join(found[name] for name in KEY_BLOCK_NAMES)

@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-surrogate-keys").getOrCreate()
)

@pytest.fixture(scope="module")
def with_surrogate_key():
 namespace = {"F": F, "TimestampType": TimestampType}
 exec(_key_block("party"), namespace)
 return namespace["with_surrogate_key"]

# ---------------------------------------------------------------------------
# 1. One definition: the six notebooks carry the same key code, and each
# publishes its dimension through it, on its own business key
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", sorted(SCD2_DIMS))
def test_key_definition_is_the_same_in_every_notebook(dim):
 assert _key_block(dim) == _key_block("party"), (
 f"dlt_dim_{dim}.py defines the surrogate key differently from dlt_dim_party.py"
)

@pytest.mark.parametrize("dim,bk_col", sorted(SCD2_DIMS.items()))
def test_notebook_publishes_the_dimension_with_its_key(dim, bk_col):
 source = (DIM_PIPELINES / f"dlt_dim_{dim}.py").read_text(encoding="utf-8")
 # The key is set on the published versions, which are read from the history table.
 for call in (f'with_validity(dlt.read("dim_{dim}_scd2"), ["{bk_col}"])',
              f'with_surrogate_key(versions, "dim_{dim}_sk", ["{bk_col}"])'):
  assert call in source, f"dlt_dim_{dim}.py does not publish dim_{dim} with: {call}"

# ---------------------------------------------------------------------------
# 2. Deterministic: the same business key and version start give the same key,
# whatever the other columns hold and whatever the session time zone is
# ---------------------------------------------------------------------------
def _versions(spark, rows):
 return spark.createDataFrame(rows, "bk STRING, __START_AT TIMESTAMP, attr STRING")

def test_key_is_deterministic(spark, with_surrogate_key):
 start = datetime.datetime(2026, 3, 6, 14, 30, 0, 123456, tzinfo=datetime.timezone.utc)
 first = with_surrogate_key(_versions(spark, [("P1", start, "a")]), "sk", ["bk"]).first()["sk"]
 again = with_surrogate_key(_versions(spark, [("P1", start, "b")]), "sk", ["bk"]).first()["sk"]
 assert first is not None and first == again

def test_key_does_not_depend_on_session_time_zone(spark, with_surrogate_key):
 start = datetime.datetime(2026, 3, 6, 14, 30, tzinfo=datetime.timezone.utc)
 before = spark.conf.get("spark.sql.session.timeZone")
 keys = []
 try:
  for zone in ("UTC", "America/New_York", "Asia/Kolkata"):
   spark.conf.set("spark.sql.session.timeZone", zone)
   keys.append(with_surrogate_key(_versions(spark, [("P1", start, "a")]), "sk", ["bk"]).first()["sk"])
 finally:
  spark.conf.set("spark.sql.session.timeZone", before)
 assert len(set(keys)) == 1, f"key changes with the session time zone: {keys}"

# ---------------------------------------------------------------------------
# 3. One key per version: another version of the same business key, or the
# same start on another business key, gets a different key
# ---------------------------------------------------------------------------
def test_key_differs_by_version_and_by_business_key(spark, with_surrogate_key):
 t1 = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
 t2 = datetime.datetime(2026, 1, 1, 0, 0, 0, 1, tzinfo=datetime.timezone.utc)
 rows = [("P1", t1, "a"), ("P1", t2, "a"), ("P2", t1, "a"), ("P2", t2, "a")]
 keys = [r["sk"] for r in with_surrogate_key(_versions(spark, rows), "sk", ["bk"]).collect()]
 assert len(set(keys)) == len(rows), f"versions share a key: {keys}"

def test_no_collision_in_a_large_sample(spark, with_surrogate_key):
 # 200,000 versions: 2,000 business keys by 100 version starts
 df = (
 spark.range(200_000).select(
 F.concat(F.lit("BK"), (F.col("id") % 2000).cast("string")).alias("bk"),
 F.timestamp_seconds(F.lit(1_700_000_000) + F.floor(F.col("id") / 2000) * 86400).alias("__START_AT"),
)
)
 keyed = with_surrogate_key(df, "sk", ["bk"])
 assert keyed.select("sk").distinct().count() == 200_000

def test_key_works_for_a_sequence_number_and_a_date(spark, with_surrogate_key):
 by_number = spark.createDataFrame([("P1", 7), ("P1", 8)], "bk STRING, __START_AT BIGINT")
 by_date = spark.createDataFrame(
 [("P1", datetime.date(2026, 1, 1)), ("P1", datetime.date(2026, 1, 2))], "bk STRING, __START_AT DATE"
)
 for df in (by_number, by_date):
  keys = [r["sk"] for r in with_surrogate_key(df, "sk", ["bk"]).collect()]
  assert None not in keys and len(set(keys)) == 2

# ---------------------------------------------------------------------------
# 4. A missing part gives no key, so the NOT NULL expectation on the
# published dimension stops the pipeline instead of hashing a partial key
# ---------------------------------------------------------------------------
def test_missing_part_gives_null_key(spark, with_surrogate_key):
 start = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
 rows = [(None, start, "a"), ("P1", None, "a")]
 keys = [r["sk"] for r in with_surrogate_key(_versions(spark, rows), "sk", ["bk"]).collect()]
 assert keys == [None, None]

# ---------------------------------------------------------------------------
# 5. In Gold: every dimension row has a key and no two rows share one
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", sorted(SCD2_DIMS))
def test_gold_dimension_key_is_populated_and_unique(spark, dim):
 df = spark.table(f"{GOLD_DB}.dim_{dim}")
 sk = f"dim_{dim}_sk"
 missing = df.filter(F.col(sk).isNull()).count()
 assert missing == 0, f"dim_{dim}: {missing} rows have no {sk}"
 shared = df.groupBy(sk).count().filter(F.col("count") > 1).count()
 assert shared == 0, f"dim_{dim}: {shared} values of {sk} are on more than one row"

# ===========================================================================
# The row key of the three CAT event facts: the 64-bit xxHash of the record's
# business key (Event Date, CAT Reporter IMID, firmROEID)
# ===========================================================================
FACT_PIPELINES = pathlib.Path(__file__).resolve().parents[1] / "fact_pipelines"

EVENT_FACTS = {
 "order_events": ("fact_cat_order_events", "order_event_fact_sk"),
 "allocations": ("fact_cat_allocations", "allocation_fact_sk"),
 "quotes": ("fact_cat_quotes", "quote_fact_sk"),
}
FACT_KEY_BLOCK_NAMES = ("FACT_KEY_SEPARATOR", "FACT_KEY_PARTS", "with_fact_key")

def _fact_key_block(fact: str) -> str:
 """Source of the row-key definitions in one fact notebook, in file order."""
 source = (FACT_PIPELINES / f"dlt_fact_cat_{fact}.py").read_text(encoding="utf-8")
 found = {}
 for node in ast.parse(source).body:
  if isinstance(node, ast.FunctionDef) and node.name in FACT_KEY_BLOCK_NAMES:
   found[node.name] = ast.get_source_segment(source, node)
  elif isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) in FACT_KEY_BLOCK_NAMES:
   found[node.targets[0].id] = ast.get_source_segment(source, node)
 assert set(found) == set(FACT_KEY_BLOCK_NAMES), f"dlt_fact_cat_{fact}.py: found only {sorted(found)}"
 return "\n\n".join(found[name] for name in FACT_KEY_BLOCK_NAMES)

@pytest.fixture(scope="module")
def with_fact_key():
 namespace = {"F": F}
 exec(_fact_key_block("order_events"), namespace)
 return namespace["with_fact_key"]

def _records(spark, rows):
 return spark.createDataFrame(rows, "event_date DATE, cat_reporter_imid STRING, firm_roe_id STRING, attr STRING")

# ---------------------------------------------------------------------------
# 6. One definition: the three notebooks carry the same key code, and each
# keys its fact through it, on the parts the fact is loaded on
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_fact_key_definition_is_the_same_in_every_notebook(fact):
 assert _fact_key_block(fact) == _fact_key_block("order_events"), (
 f"dlt_fact_cat_{fact}.py defines the row key differently from dlt_fact_cat_order_events.py"
)

@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_notebook_keys_the_fact(fact):
 source = (FACT_PIPELINES / f"dlt_fact_cat_{fact}.py").read_text(encoding="utf-8")
 sk = EVENT_FACTS[fact][1]
 assert f'return with_fact_key(changes, "{sk}")' in source, (
 f"dlt_fact_cat_{fact}.py does not key its fact with with_fact_key(..., \"{sk}\")"
)
 assert f'"{sk}_not_null": "{sk} IS NOT NULL"' in source, f"dlt_fact_cat_{fact}.py has no NOT NULL gate on {sk}"
 assert 'FACT_KEY_PARTS = ["event_date", "cat_reporter_imid", "firm_roe_id"]' in source, (
 f"dlt_fact_cat_{fact}.py does not key its fact on the Event Date, the CAT Reporter IMID and the firmROEID"
)
 assert 'keys=["event_date", "cat_reporter_imid", "firm_roe_id"]' in source, (
 f"dlt_fact_cat_{fact}.py does not load its fact on the key the row key is made from"
)

# ---------------------------------------------------------------------------
# 7. Deterministic: the same record gets the same key whatever its other
# columns hold, so a correction keeps the key of the row it replaces
# ---------------------------------------------------------------------------
def test_fact_key_is_deterministic_and_first(spark, with_fact_key):
 day = datetime.date(2026, 3, 10)
 first = with_fact_key(_records(spark, [(day, "ABCD", "20260310_1", "as submitted")]), "sk")
 again = with_fact_key(_records(spark, [(day, "ABCD", "20260310_1", "as corrected")]), "sk")
 assert first.columns[0] == "sk"
 assert first.first()["sk"] is not None and first.first()["sk"] == again.first()["sk"]

def test_fact_key_does_not_depend_on_session_time_zone(spark, with_fact_key):
 before = spark.conf.get("spark.sql.session.timeZone")
 keys = []
 try:
  for zone in ("UTC", "America/New_York", "Asia/Kolkata"):
   spark.conf.set("spark.sql.session.timeZone", zone)
   keys.append(with_fact_key(_records(spark, [(datetime.date(2026, 3, 10), "ABCD", "20260310_1", "a")]), "sk").first()["sk"])
 finally:
  spark.conf.set("spark.sql.session.timeZone", before)
 assert len(set(keys)) == 1, f"key changes with the session time zone: {keys}"

# ---------------------------------------------------------------------------
# 8. One key per record: a different date, reporter IMID or firmROEID gives
# a different key, and the separator keeps adjoining parts apart
# ---------------------------------------------------------------------------
def test_fact_key_differs_by_each_part(spark, with_fact_key):
 d1, d2 = datetime.date(2026, 3, 10), datetime.date(2026, 3, 11)
 rows = [
 (d1, "ABCD", "20260310_1", "a"), (d2, "ABCD", "20260310_1", "a"),
 (d1, "WXYZ", "20260310_1", "a"), (d1, "ABCD", "20260310_2", "a"),
 (d1, "ABCD_", "20260310", "a"), (d1, "ABCD", "_20260310", "a"),
 ]
 keys = [r["sk"] for r in with_fact_key(_records(spark, rows), "sk").collect()]
 assert len(set(keys)) == len(rows), f"records share a key: {keys}"

def test_fact_key_has_no_collision_in_a_large_sample(spark, with_fact_key):
 # 1,000,000 records: 20 dates by 50 reporter IMIDs by 1,000 firmROEIDs
 ids = spark.range(1_000_000)
 day = F.date_add(F.lit(datetime.date(2026, 1, 1)), (F.col("id") % 20).cast("int"))
 df = ids.select(
 day.alias("event_date"),
 F.concat(F.lit("IM"), (F.floor(F.col("id") / 20) % 50).cast("string")).alias("cat_reporter_imid"),
 F.concat(F.date_format(day, "yyyyMMdd"), F.lit("_"), F.floor(F.col("id") / 1000).cast("string")).alias("firm_roe_id"),
)
 assert df.distinct().count() == 1_000_000
 assert with_fact_key(df, "sk").select("sk").distinct().count() == 1_000_000

# ---------------------------------------------------------------------------
# 9. A missing part gives no key, so the NOT NULL gate stops the pipeline
# instead of hashing a partial key
# ---------------------------------------------------------------------------
def test_fact_key_missing_part_gives_null_key(spark, with_fact_key):
 day = datetime.date(2026, 3, 10)
 rows = [(None, "ABCD", "20260310_1", "a"), (day, None, "20260310_1", "a"), (day, "ABCD", None, "a")]
 keys = [r["sk"] for r in with_fact_key(_records(spark, rows), "sk").collect()]
 assert keys == [None, None, None]

# ---------------------------------------------------------------------------
# 10. In Gold: every fact row has a key and no two rows of a fact share one
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_gold_fact_key_is_populated_and_unique(spark, fact):
 table, sk = EVENT_FACTS[fact]
 df = spark.table(f"{GOLD_DB}.{table}")
 missing = df.filter(F.col(sk).isNull()).count()
 assert missing == 0, f"{table}: {missing} rows have no {sk}"
 shared = df.groupBy(sk).count().filter(F.col("count") > 1).count()
 assert shared == 0, f"{table}: {shared} values of {sk} are on more than one row"
