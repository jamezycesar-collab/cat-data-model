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

"""Effective dates of the six SCD2 dimensions: one definition in all six notebooks, a day's grain, no overlapping versions."""
from __future__ import annotations

import ast
import datetime
import pathlib

import pytest
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DateType, StringType, TimestampType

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
BLOCK_NAMES = ("OPEN_END_DATE", "with_validity")
OPEN = datetime.date(9999, 12, 31)
UTC = datetime.timezone.utc


def _block(dim: str) -> str:
 """Source of the validity definitions in one notebook."""
 source = (DIM_PIPELINES / f"dlt_dim_{dim}.py").read_text(encoding="utf-8")
 found = {}
 for node in ast.parse(source).body:
  if isinstance(node, ast.FunctionDef) and node.name in BLOCK_NAMES:
   found[node.name] = ast.get_source_segment(source, node)
  elif isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) in BLOCK_NAMES:
   found[node.targets[0].id] = ast.get_source_segment(source, node)
 assert set(found) == set(BLOCK_NAMES), f"dlt_dim_{dim}.py: found only {sorted(found)}"
 return "\n\n".join(found[name] for name in BLOCK_NAMES)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-dim-validity").getOrCreate()
)


@pytest.fixture(scope="module")
def with_validity():
 namespace = {"F": F, "Window": Window, "DateType": DateType, "StringType": StringType, "TimestampType": TimestampType}
 exec(_block("party"), namespace)
 return namespace["with_validity"]


def _ts(day, hour=9):
 return datetime.datetime(2026, 3, day, hour, tzinfo=UTC)


@pytest.fixture()
def utc(spark):
 before = spark.conf.get("spark.sql.session.timeZone")
 spark.conf.set("spark.sql.session.timeZone", "UTC")
 yield
 spark.conf.set("spark.sql.session.timeZone", before)


def _versions(spark, rows):
 return spark.createDataFrame(rows, "bk STRING, __START_AT TIMESTAMP, __END_AT TIMESTAMP, attr STRING")


def _published(spark, with_validity, rows):
 out = with_validity(_versions(spark, rows), ["bk"]).orderBy("bk", "effective_start_date").collect()
 return [(r["bk"], r["attr"], r["effective_start_date"], r["effective_end_date"], r["is_current"]) for r in out]


# ---------------------------------------------------------------------------
# 1. One definition: the six notebooks carry the same validity code, publish
# through it, and partition the published table, not the history, by is_current
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", sorted(SCD2_DIMS))
def test_validity_definition_is_the_same_in_every_notebook(dim):
 assert _block(dim) == _block("party"), (
 f"dlt_dim_{dim}.py defines validity differently from dlt_dim_party.py"
)


@pytest.mark.parametrize("dim", sorted(SCD2_DIMS))
def test_only_the_published_table_is_partitioned_by_is_current(dim):
 source = (DIM_PIPELINES / f"dlt_dim_{dim}.py").read_text(encoding="utf-8")
 history, published = source.split("dlt.apply_changes_from_snapshot(", 1)[0], source.split("def with_validity", 1)[1]
 # The history table has no is_current column.
 assert 'partition_cols=["is_current"]' not in history
 assert 'partition_cols=["is_current"]' in published


# ---------------------------------------------------------------------------
# 2. A version ends the day before the next one starts, and the current one
# is open-ended
# ---------------------------------------------------------------------------
def test_windows_of_successive_versions_do_not_share_a_day(spark, with_validity, utc):
 rows = [("P1", _ts(1), _ts(5), "a"), ("P1", _ts(5), _ts(9), "b"), ("P1", _ts(9), None, "c")]
 d = datetime.date
 assert _published(spark, with_validity, rows) == [
  ("P1", "a", d(2026, 3, 1), d(2026, 3, 4), False),
  ("P1", "b", d(2026, 3, 5), d(2026, 3, 8), False),
  ("P1", "c", d(2026, 3, 9), OPEN, True),
 ]


def test_every_day_finds_exactly_one_version(spark, with_validity, utc):
 rows = [("P1", _ts(1), _ts(5), "a"), ("P1", _ts(5), _ts(9), "b"), ("P1", _ts(9), None, "c")]
 dim = with_validity(_versions(spark, rows), ["bk"])
 days = spark.sql("SELECT explode(sequence(DATE'2026-03-01', DATE'2026-03-12')) AS event_date")
 found = days.join(dim, F.col("event_date").between(F.col("effective_start_date"), F.col("effective_end_date")), "left")
 per_day = {r["event_date"].day: r["n"] for r in found.groupBy("event_date").agg(F.count("attr").alias("n")).collect()}
 assert per_day == {day: 1 for day in range(1, 13)}


# ---------------------------------------------------------------------------
# 3. A day's grain: of several versions that start on one day, the last is
# published, and it keeps the start the surrogate key is built from
# ---------------------------------------------------------------------------
def test_the_last_version_of_a_day_is_the_one_published(spark, with_validity, utc):
 rows = [("P1", _ts(1), _ts(3, 9), "a"), ("P1", _ts(3, 9), _ts(3, 11), "b"),
         ("P1", _ts(3, 11), _ts(3, 15), "c"), ("P1", _ts(3, 15), None, "d")]
 d = datetime.date
 assert _published(spark, with_validity, rows) == [
  ("P1", "a", d(2026, 3, 1), d(2026, 3, 2), False),
  ("P1", "d", d(2026, 3, 3), OPEN, True),
 ]
 kept = with_validity(_versions(spark, rows), ["bk"]).filter("attr = 'd'").first()
 assert kept["__START_AT"].astimezone(UTC) == _ts(3, 15)


# ---------------------------------------------------------------------------
# 4. A deleted business key has no current version, and a version closed on
# the day it started is not published
# ---------------------------------------------------------------------------
def test_a_closed_business_key_has_no_current_version(spark, with_validity, utc):
 rows = [("P1", _ts(1), _ts(6), "a"), ("P2", _ts(2), _ts(2, 17), "gone the same day"), ("P3", _ts(1), None, "c")]
 d = datetime.date
 assert _published(spark, with_validity, rows) == [
  ("P1", "a", d(2026, 3, 1), d(2026, 3, 5), False),
  ("P3", "c", d(2026, 3, 1), OPEN, True),
 ]


def test_a_business_key_that_comes_back_leaves_a_gap(spark, with_validity, utc):
 rows = [("P1", _ts(1), _ts(4), "a"), ("P1", _ts(8), None, "b")]
 d = datetime.date
 assert _published(spark, with_validity, rows) == [
  ("P1", "a", d(2026, 3, 1), d(2026, 3, 3), False),
  ("P1", "b", d(2026, 3, 8), OPEN, True),
 ]


# ---------------------------------------------------------------------------
# 5. The sequence may be a date; anything that is not a date or a timestamp
# is refused, not turned into a date
# ---------------------------------------------------------------------------
def test_a_date_sequence_works(spark, with_validity):
 d = datetime.date
 df = spark.createDataFrame([("P1", d(2026, 3, 1), d(2026, 3, 5)), ("P1", d(2026, 3, 5), None)], "bk STRING, __START_AT DATE, __END_AT DATE")
 out = [(r["effective_start_date"], r["effective_end_date"], r["is_current"])
        for r in with_validity(df, ["bk"]).orderBy("effective_start_date").collect()]
 assert out == [(d(2026, 3, 1), d(2026, 3, 4), False), (d(2026, 3, 5), OPEN, True)]


def test_an_iso_date_string_works(spark, with_validity):
 # apply_changes_from_snapshot stores the snapshot version it was given, here an ISO date.
 d = datetime.date
 df = spark.createDataFrame([("P1", "2026-03-01", "2026-03-05"), ("P1", "2026-03-05", None)], "bk STRING, __START_AT STRING, __END_AT STRING")
 out = [(r["effective_start_date"], r["effective_end_date"], r["is_current"])
        for r in with_validity(df, ["bk"]).orderBy("effective_start_date").collect()]
 assert out == [(d(2026, 3, 1), d(2026, 3, 4), False), (d(2026, 3, 5), OPEN, True)]


def test_a_sequence_that_is_not_a_date_is_refused(spark, with_validity):
 df = spark.createDataFrame([("P1", 7, None)], "bk STRING, __START_AT BIGINT, __END_AT BIGINT")
 with pytest.raises(TypeError, match="a date, a timestamp or an ISO date string"):
  with_validity(df, ["bk"])


# ---------------------------------------------------------------------------
# 6. In Gold: no two versions of a business key cover the same day
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim,bk_col", sorted(SCD2_DIMS.items()))
def test_gold_versions_of_a_business_key_do_not_overlap(spark, dim, bk_col):
 df = spark.table(f"{GOLD_DB}.dim_{dim}")
 a, b = df.alias("a"), df.alias("b")
 overlapping = a.join(
  b,
  (F.col(f"a.{bk_col}") == F.col(f"b.{bk_col}"))
  & (F.col(f"a.dim_{dim}_sk") != F.col(f"b.dim_{dim}_sk"))
  & (F.col("a.effective_start_date") <= F.col("b.effective_end_date"))
  & (F.col("b.effective_start_date") <= F.col("a.effective_end_date")),
 )
 assert overlapping.count() == 0, f"dim_{dim}: {overlapping.count()} pairs of versions cover the same day"
