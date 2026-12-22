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

"""The six SCD2 dimension notebooks against the Silver DDL: every table and column they read is defined there, and daily snapshots become SCD2 history."""
from __future__ import annotations

import ast
import datetime
import re

import pytest
from pyspark.sql import SparkSession, functions as F

from dim_notebook_harness import BUSINESS_KEY, DAY_1, DIMS, LOADED, SILVER, Silver, notebook_source, run_notebook, silver_tables_read

BLOCK_NAMES = ("satellite_as_of", "snapshot_feed")
OPEN = datetime.date(9999, 12, 31)
# For the scenario: the satellite each dimension takes its descriptive columns from, and one of them to change.
CHANGES = {
 "account": ("sat_account_details", "account_type", "account_type"),
 "cat_reporter": (None, None, "party_id_bk"),  # no satellite: the party changes
 "desk": ("sat_desk_details", "desk_name", "desk_name"),
 "instrument": ("sat_instrument_details", "ticker", "symbol"),
 "party": ("sat_party_details", "legal_form", "legal_form"),
 "trader": ("sat_trader_details", "given_name_hash", "given_name_hash"),
 "venue": ("sat_venue_details", "venue_name", "venue_name"),
}


def _block(dim: str) -> str:
 source = notebook_source(dim)
 found = {node.name: ast.get_source_segment(source, node) for node in ast.parse(source).body
          if isinstance(node, ast.FunctionDef) and node.name in BLOCK_NAMES}
 assert set(found) == set(BLOCK_NAMES), f"dlt_dim_{dim}.py: found only {sorted(found)}"
 return "\n\n".join(found[name] for name in BLOCK_NAMES)


# ---------------------------------------------------------------------------
# 1. One definition of the snapshot feed, and no trace of the change stream
# Silver never had
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", DIMS)
def test_snapshot_feed_is_the_same_in_every_notebook(dim):
 assert _block(dim) == _block("party")


@pytest.mark.parametrize("dim", DIMS)
def test_history_is_built_from_snapshots(dim):
 source = notebook_source(dim)
 assert f'source=snapshot_feed(f"{{SILVER_DB}}.pit_{dim}", {dim}_snapshot)' in source
 for gone in ("dlt.apply_changes(", "read_stream", "cdc_sequence", "cdc_operation", "apply_as_deletes"):
  assert gone not in source, f"dlt_dim_{dim}.py still has {gone}"


# ---------------------------------------------------------------------------
# 2. Read without running: every Silver table a notebook names is in the
# Silver DDL, and so is every column it reads from one
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", DIMS)
def test_every_silver_table_read_is_in_the_silver_ddl(dim):
 assert [t for t in silver_tables_read(dim) if t not in SILVER] == []


@pytest.mark.parametrize("dim", DIMS)
def test_every_silver_column_read_is_in_the_silver_ddl(dim):
 source = notebook_source(dim)
 table_of = dict(re.findall(r'(\w+) = spark\.table\(f"\{SILVER_DB\}\.(\w+)"\)', source))
 alias_of = {alias: table_of[var] for var, alias in re.findall(r'(\w+)\.alias\("(\w+)"\)', source) if var in table_of}
 alias_of.update({alias: table for table, alias in re.findall(r'spark\.table\(f"\{SILVER_DB\}\.(\w+)"\)\.alias\("(\w+)"\)', source)})
 alias_of["h"] = f"hub_{dim}"
 reads = set(re.findall(r'F\.col\("(\w+)\.(\w+)"\)', source))
 # satellite_as_of("sd", "party_hk", "sat_party_details_load_date") reads the key and load_date of the satellite and two columns of the PIT table.
 for alias, hub_key, load_date_column in re.findall(r'satellite_as_of\("(\w+)", "(\w+)", "(\w+)"\)', source):
  reads |= {(alias, hub_key), (alias, "load_date"), ("pit", hub_key), ("pit", load_date_column)}
 derived = {"up"}  # the ultimate-parent lookup dim_party builds from the hierarchy link
 unknown = sorted(f"{alias_of[a]}.{c}" for a, c in reads if a not in derived and c not in {name for name, _ in SILVER[alias_of[a]]})
 assert unknown == []
 assert {a for a, _ in reads} - set(alias_of) - derived == set()


# ---------------------------------------------------------------------------
# 3. A scenario over four snapshot days, for each dimension:
#   2 March  the key appears
#   3 March  nothing changes
#   5 March  one attribute changes (4 March has no snapshot)
#   6 March  the key is gone, and a second key appears
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-dim-snapshots").getOrCreate()
)


def _scenario(spark, dim):
 satellite, silver_column, _ = CHANGES[dim]
 day = lambda n: datetime.date(2026, 3, n)
 changed_at = datetime.datetime(2026, 3, 4, 18, 0)
 silver = Silver(spark, dim)
 try:
  silver.seed()  # 2 March, key "k"
  silver.insert(f"pit_{dim}", day=day(3), snapshot_date=day(3))
  silver.insert(f"hub_{dim}", key="k2", **{f"{dim}_bk": "second"})
  if dim == "cat_reporter":
   # An IMID has no satellite. What changes is the party it belongs to: a second link, to another party.
   silver.insert("hub_party", key="p2", party_bk="changed")
   silver.insert("link_party_cat_reporter", link_hk="l2", party_hk="p2")
   silver.insert("pit_cat_reporter", day=day(5), snapshot_date=day(5), party_cat_reporter_link_hk="l2")
   silver.insert("hub_party", key="k2")
   silver.insert("link_party_cat_reporter", key="k2")
  else:
   silver.insert(satellite, load_date=changed_at, **{silver_column: "changed"})
   silver.insert(f"pit_{dim}", day=day(5), snapshot_date=day(5), **{f"{satellite}_load_date": changed_at})
   silver.insert(satellite, key="k2")
  silver.insert(f"pit_{dim}", key="k2", day=day(6), snapshot_date=day(6))
  published, history, _ = run_notebook(spark, dim, silver)
  return ([r.asDict() for r in published.orderBy(BUSINESS_KEY[dim], "effective_start_date").collect()],
          [r.asDict() for r in history.orderBy(BUSINESS_KEY[dim], "__START_AT").collect()])
 finally:
  silver.drop()


@pytest.fixture(scope="module")
def scenarios(spark):
 return {dim: _scenario(spark, dim) for dim in DIMS}


@pytest.mark.parametrize("dim", DIMS)
def test_snapshots_become_versions(scenarios, dim):
 published, _ = scenarios[dim]
 _, _, gold_column = CHANGES[dim]
 d = lambda n: datetime.date(2026, 3, n)
 first = f"hub_{dim}.{dim}_bk"
 got = [(r[BUSINESS_KEY[dim]], r["effective_start_date"], r["effective_end_date"], r["is_current"]) for r in published]
 assert got == [
  (first, d(2), d(4), False),      # unchanged on the 3rd: still one version
  (first, d(5), d(5), False),      # changed on the 5th, gone on the 6th: closed the day before
  ("second", d(6), OPEN, True),
 ]
 assert published[1][gold_column] == "changed" and published[0][gold_column] != "changed"


@pytest.mark.parametrize("dim", DIMS)
def test_history_holds_the_snapshot_days(scenarios, dim):
 _, history = scenarios[dim]
 assert [(r["__START_AT"], r["__END_AT"]) for r in history] == [
  ("2026-03-02", "2026-03-05"), ("2026-03-05", "2026-03-06"), ("2026-03-06", None)]


@pytest.mark.parametrize("dim", DIMS)
def test_versions_have_distinct_keys_that_do_not_depend_on_the_run(spark, scenarios, dim):
 published, _ = scenarios[dim]
 keys = [r[f"dim_{dim}_sk"] for r in published]
 assert len(set(keys)) == 3 and None not in keys
 expected = spark.range(1).select(F.xxhash64(F.concat_ws("\u001f", F.lit(f"hub_{dim}.{dim}_bk"), F.lit("2026-03-02")))).first()[0]
 assert keys[0] == expected


# ---------------------------------------------------------------------------
# 4. The feed itself: oldest day first, then the next, then nothing
# ---------------------------------------------------------------------------
def test_feed_walks_the_snapshot_days_in_order(spark):
 namespace = {"F": F, "spark": spark}
 exec(_block("party"), namespace)
 spark.createDataFrame([(datetime.date(2026, 3, n),) for n in (5, 2, 2, 3)], "snapshot_date DATE").createOrReplaceTempView("feed_pit")
 feed = namespace["snapshot_feed"]("feed_pit", lambda day: day)
 seen, latest = [], None
 while (nxt := feed(latest)) is not None:
  seen.append(nxt)
  latest = nxt[1]
 assert seen == [(datetime.date(2026, 3, 2), "2026-03-02"), (datetime.date(2026, 3, 3), "2026-03-03"), (datetime.date(2026, 3, 5), "2026-03-05")]


def test_an_empty_pit_table_gives_no_snapshot(spark):
 namespace = {"F": F, "spark": spark}
 exec(_block("party"), namespace)
 spark.createDataFrame([], "snapshot_date DATE").createOrReplaceTempView("feed_pit_empty")
 assert namespace["snapshot_feed"]("feed_pit_empty", lambda day: day)(None) is None
