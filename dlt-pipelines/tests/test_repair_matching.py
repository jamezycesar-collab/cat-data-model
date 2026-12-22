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

"""Repairs and deletes matched to their record through the errorROEID.

A repair quotes the errorROEID CAT assigned to the record in error (CAT IM Tech
Specs v4.1.0r15, Section 7.6.1). When the repair changes the firmROEID or the
event date, its key differs from the original's, and the fact notebooks add a
delete for the original so the repair replaces it. The pairing of errorROEID
and original record comes from CAT's error feedback (Table 156), held in
cat_feedback_error.

A delete instruction may give only the errorROEID (Section 7.6.3). The same
pairing fills in its firmROEID and Event Date, so it can be applied by key.
"""
from __future__ import annotations

import ast
import datetime
import pathlib

import pytest
from pyspark.sql import SparkSession, functions as F

FACT_PIPELINES = pathlib.Path(__file__).resolve().parents[1] / "fact_pipelines"
GOLD_DB = "gold"

EVENT_FACTS = {
 "order_events": "fact_cat_order_events",
 "allocations": "fact_cat_allocations",
 "quotes": "fact_cat_quotes",
}
BLOCK_NAME = "with_superseded_originals"

CHANGES_SCHEMA = (
 "event_date DATE, firm_roe_id STRING, action_type STRING, error_roe_id STRING, "
 "dim_party_sk BIGINT, price STRING, silver_load_date TIMESTAMP, party_id_bk STRING"
)
FEEDBACK_SCHEMA = "error_roe_id STRING, event_date DATE, firm_roe_id STRING, error_code STRING"
PARTY_SCHEMA = "party_id_bk STRING, dim_party_sk BIGINT, effective_start_date DATE, effective_end_date DATE"

D9, D10 = datetime.date(2026, 3, 9), datetime.date(2026, 3, 10)
LOADED = datetime.datetime(2026, 3, 11, 9, 0, 0)

def _block(fact: str) -> str:
 source = (FACT_PIPELINES / f"dlt_fact_cat_{fact}.py").read_text(encoding="utf-8")
 for node in ast.parse(source).body:
  if isinstance(node, ast.FunctionDef) and node.name == BLOCK_NAME:
   return ast.get_source_segment(source, node)
 raise AssertionError(f"dlt_fact_cat_{fact}.py does not define {BLOCK_NAME}")

@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-repair-matching").getOrCreate()
)

@pytest.fixture(scope="module")
def with_superseded_originals():
 namespace = {"F": F}
 exec(_block("order_events"), namespace)
 return namespace[BLOCK_NAME]

@pytest.fixture(scope="module")
def parties(spark):
 # P1 has two versions, so a delete dated in the first resolves to key 1 and
 # one dated in the second to key 2
 return spark.createDataFrame(
 [
 ("P1", 1, datetime.date(2020, 1, 1), D9),
 ("P1", 2, D10, datetime.date(9999, 12, 31)),
 ],
 PARTY_SCHEMA,
)

def _deletes(spark, with_superseded_originals, parties, changes, feedback):
 out = with_superseded_originals(
 spark.createDataFrame(changes, CHANGES_SCHEMA), spark.createDataFrame(feedback, FEEDBACK_SCHEMA), parties
)
 assert out.columns == spark.createDataFrame([], CHANGES_SCHEMA).columns
 assert out.filter("action_type <> 'DEL'").count() == len(changes), "a submitted row was dropped or duplicated"
 return [r.asDict() for r in out.filter("action_type = 'DEL'").collect()]

# ---------------------------------------------------------------------------
# 1. One definition: the three notebooks carry the same matching code and
# apply it, with the feedback table and the party dimension, before keying
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_matching_is_the_same_in_every_notebook(fact):
 assert _block(fact) == _block("order_events"), (
 f"dlt_fact_cat_{fact}.py matches repairs differently from dlt_fact_cat_order_events.py"
)

@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_notebook_applies_the_matching(fact):
 source = (FACT_PIPELINES / f"dlt_fact_cat_{fact}.py").read_text(encoding="utf-8")
 assert "changes = with_superseded_originals(" in source
 assert 'spark.table(f"{GOLD_DB}.cat_feedback_error")' in source
 assert 'spark.table(f"{GOLD_DB}.dim_party")' in source

# ---------------------------------------------------------------------------
# 2. A repair with the key of its original needs no delete: it replaces the
# row through the key
# ---------------------------------------------------------------------------
def test_repair_with_the_same_key_adds_nothing(spark, with_superseded_originals, parties):
 changes = [(D10, "20260310_1", "RPR", "501", 2, "11", LOADED, "P1")]
 feedback = [("501", D10, "20260310_1", "2001")]
 assert _deletes(spark, with_superseded_originals, parties, changes, feedback) == []

# ---------------------------------------------------------------------------
# 3. A repair that changes the firmROEID, or the event date, deletes the
# original under the original's key
# ---------------------------------------------------------------------------
def test_repair_that_changes_the_firm_roe_id_deletes_the_original(spark, with_superseded_originals, parties):
 changes = [(D10, "20260310_fixed", "RPR", "502", 2, "11", LOADED, "P1")]
 feedback = [("502", D10, "20260310_wrong", "2001")]
 deletes = _deletes(spark, with_superseded_originals, parties, changes, feedback)
 assert len(deletes) == 1
 d = deletes[0]
 assert (d["event_date"], d["firm_roe_id"], d["dim_party_sk"], d["party_id_bk"]) == (D10, "20260310_wrong", 2, "P1")
 assert d["silver_load_date"] == LOADED, "the delete must be sequenced with the repair, after the original"
 assert d["error_roe_id"] is None and d["price"] is None

def test_repair_that_changes_the_event_date_deletes_the_original(spark, with_superseded_originals, parties):
 changes = [(D10, "20260310_7", "RPR", "503", 2, "11", LOADED, "P1")]
 feedback = [("503", D9, "20260309_7", "2001")]
 deletes = _deletes(spark, with_superseded_originals, parties, changes, feedback)
 assert len(deletes) == 1
 d = deletes[0]
 assert (d["event_date"], d["firm_roe_id"]) == (D9, "20260309_7")
 assert d["dim_party_sk"] == 1, "the party key must be the version in force on the original's date"

# ---------------------------------------------------------------------------
# 4. Several feedback rows for one errorROEID (one per error code) give one
# delete, and only repairs are matched
# ---------------------------------------------------------------------------
def test_one_delete_per_original_whatever_the_number_of_error_codes(spark, with_superseded_originals, parties):
 changes = [(D10, "20260310_fixed", "RPR", "504", 2, "11", LOADED, "P1")]
 feedback = [("504", D10, "20260310_wrong", "2001"), ("504", D10, "20260310_wrong", "2002")]
 assert len(_deletes(spark, with_superseded_originals, parties, changes, feedback)) == 1

def test_only_repairs_are_matched(spark, with_superseded_originals, parties):
 changes = [
 (D10, "20260310_a", "NEW", None, 2, "10", LOADED, "P1"),
 (D10, "20260310_b", "COR", None, 2, "10", LOADED, "P1"),
 (D10, "20260310_c", "COR", "505", 2, "10", LOADED, "P1"),
 ]
 feedback = [("505", D10, "20260310_other", "2001")]
 assert _deletes(spark, with_superseded_originals, parties, changes, feedback) == []

# ---------------------------------------------------------------------------
# 5. No feedback for the errorROEID: nothing is deleted, and the repair is
# still written
# ---------------------------------------------------------------------------
def test_repair_without_feedback_adds_nothing(spark, with_superseded_originals, parties):
 changes = [(D10, "20260310_fixed", "RPR", "506", 2, "11", LOADED, "P1")]
 feedback = [(None, D10, "20260310_named_error", "5004"), ("999", D10, "20260310_unrelated", "2001")]
 assert _deletes(spark, with_superseded_originals, parties, changes, feedback) == []

# ---------------------------------------------------------------------------
# 6. In Gold: a record that a repair replaced under another key is gone
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_gold_holds_no_original_that_a_repair_replaced(spark, fact):
 table = spark.table(f"{GOLD_DB}.{EVENT_FACTS[fact]}")
 feedback = (
 spark.table(f"{GOLD_DB}.cat_feedback_error").filter(F.col("error_roe_id").isNotNull()).select(
 F.col("error_roe_id").alias("fb_error_roe_id"),
 F.col("event_date").alias("fb_event_date"),
 F.col("firm_roe_id").alias("fb_firm_roe_id"),
).distinct()
)
 moved = (
 table.filter(F.col("action_type") == F.lit("RPR")).select("error_roe_id", "event_date", "firm_roe_id", "dim_party_sk").join(
 feedback, F.col("error_roe_id") == F.col("fb_error_roe_id")
).filter((F.col("fb_event_date") != F.col("event_date")) | (F.col("fb_firm_roe_id") != F.col("firm_roe_id")))
)
 reporters = spark.table(f"{GOLD_DB}.dim_party").select("dim_party_sk", "party_id_bk")
 repaired_by = moved.join(reporters, "dim_party_sk").select("party_id_bk", "fb_event_date", "fb_firm_roe_id")
 held = table.join(reporters, "dim_party_sk").select(
 F.col("party_id_bk").alias("held_party_id_bk"), F.col("event_date").alias("held_event_date"),
 F.col("firm_roe_id").alias("held_firm_roe_id"),
)
 left_behind = repaired_by.join(
 held,
 (F.col("party_id_bk") == F.col("held_party_id_bk"))
 & (F.col("fb_event_date") == F.col("held_event_date"))
 & (F.col("fb_firm_roe_id") == F.col("held_firm_roe_id")),
)
 sample = [(str(r["fb_event_date"]), r["fb_firm_roe_id"]) for r in left_behind.limit(5).collect()]
 assert left_behind.count() == 0, (
 f"{EVENT_FACTS[fact]}: {left_behind.count()} records are still held although a repair replaced "
 f"them under another key; first few as (event_date, firm_roe_id): {sample}"
)


# ===========================================================================
# Deletes that give only an errorROEID
# ===========================================================================
DELETE_BLOCK_NAME = "with_resolved_deletes"
CURATED_SCHEMA = (
 "firm_roe_id STRING, action_type STRING, error_roe_id STRING, party_id_bk STRING, "
 "event_date DATE, price STRING, silver_load_date TIMESTAMP"
)

def _delete_block(fact: str) -> str:
 source = (FACT_PIPELINES / f"dlt_fact_cat_{fact}.py").read_text(encoding="utf-8")
 for node in ast.parse(source).body:
  if isinstance(node, ast.FunctionDef) and node.name == DELETE_BLOCK_NAME:
   return ast.get_source_segment(source, node)
 raise AssertionError(f"dlt_fact_cat_{fact}.py does not define {DELETE_BLOCK_NAME}")

@pytest.fixture(scope="module")
def with_resolved_deletes():
 namespace = {"F": F}
 exec(_delete_block("order_events"), namespace)
 return namespace[DELETE_BLOCK_NAME]

def _resolved(spark, with_resolved_deletes, curated, feedback):
 out = with_resolved_deletes(
 spark.createDataFrame(curated, CURATED_SCHEMA), spark.createDataFrame(feedback, FEEDBACK_SCHEMA)
)
 assert out.columns == spark.createDataFrame([], CURATED_SCHEMA).columns
 return [r.asDict() for r in out.collect()]

# ---------------------------------------------------------------------------
# 7. One definition: the three notebooks carry the same code, apply it before
# the gates, and gate a delete that names no record at all
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_delete_resolution_is_the_same_in_every_notebook(fact):
 assert _delete_block(fact) == _delete_block("order_events"), (
 f"dlt_fact_cat_{fact}.py resolves deletes differently from dlt_fact_cat_order_events.py"
)

@pytest.mark.parametrize("fact", sorted(EVENT_FACTS))
def test_notebook_resolves_deletes_before_the_gates(fact):
 source = (FACT_PIPELINES / f"dlt_fact_cat_{fact}.py").read_text(encoding="utf-8")
 assert " return with_resolved_deletes(" in source
 assert '"firm_roe_id_required": "firm_roe_id IS NOT NULL"' in source
 assert '"event_date_required": "event_date IS NOT NULL"' in source
 assert '"delete_names_a_record"' in source

# ---------------------------------------------------------------------------
# 8. A delete that gives only an errorROEID gets the firmROEID and the Event
# Date of the record the feedback pairs with it
# ---------------------------------------------------------------------------
def test_delete_by_error_roe_id_is_given_its_key(spark, with_resolved_deletes):
 curated = [(None, "DEL", "601", "P1", None, None, LOADED)]
 feedback = [("601", D9, "20260309_bad", "2001"), ("601", D9, "20260309_bad", "2002")]
 rows = _resolved(spark, with_resolved_deletes, curated, feedback)
 assert len(rows) == 1, "several error codes for one errorROEID must not multiply the delete"
 r = rows[0]
 assert (r["firm_roe_id"], r["event_date"]) == ("20260309_bad", D9)
 assert (r["action_type"], r["error_roe_id"], r["party_id_bk"], r["silver_load_date"]) == ("DEL", "601", "P1", LOADED)

# ---------------------------------------------------------------------------
# 9. Everything else is left as it is: a delete that gives a firmROEID, and
# rows that are not deletes, whatever errorROEID they carry
# ---------------------------------------------------------------------------
def test_other_rows_are_left_as_they_are(spark, with_resolved_deletes):
 curated = [
 ("20260310_1", "DEL", "602", "P1", D10, None, LOADED),
 ("20260310_2", "DEL", None, "P1", D10, None, LOADED),
 ("20260310_3", "RPR", "602", "P1", D10, "11", LOADED),
 ("20260310_4", "NEW", None, "P1", D10, "10", LOADED),
 ]
 feedback = [("602", D9, "20260309_other", "2001")]
 rows = _resolved(spark, with_resolved_deletes, curated, feedback)
 assert sorted((r["firm_roe_id"], r["event_date"], r["action_type"], r["price"]) for r in rows) == sorted(
 (c[0], c[4], c[1], c[5]) for c in curated
)

# ---------------------------------------------------------------------------
# 10. No feedback for the errorROEID: the delete keeps no key, so the
# firm_roe_id and event_date gates stop the update instead of dropping it
# ---------------------------------------------------------------------------
def test_unresolved_delete_keeps_no_key(spark, with_resolved_deletes):
 curated = [(None, "DEL", "603", "P1", None, None, LOADED)]
 feedback = [(None, D10, "20260310_named_error", "5004"), ("999", D10, "20260310_unrelated", "2001")]
 rows = _resolved(spark, with_resolved_deletes, curated, feedback)
 assert len(rows) == 1
 assert rows[0]["firm_roe_id"] is None and rows[0]["event_date"] is None
