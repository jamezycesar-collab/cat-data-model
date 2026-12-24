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

"""The two consumption views over the equity facts: an order's timeline, and executions with their quote context.

The views of ddl/gold/04_consumption_views.sql are created over empty tables
built from the DDL (the equity facts and the dimensions), a small scenario is
inserted, and the rows the views return are checked. Nothing here runs the
pipeline: the facts are filled directly.
"""
import pathlib
import re
import uuid

import pytest
from pyspark.sql import SparkSession

from test_equity_pipeline import DAY, DIM_DDL, GOLD_DDL, T, _create, _insert, _q, _tables

REPO = pathlib.Path(__file__).resolve().parents[2]
VIEWS = REPO / "ddl" / "gold" / "04_consumption_views.sql"
REBUILT = ["v_cat_order_reconstruction", "v_cat_best_execution_audit"]
LATER, LATEST = "TIMESTAMP'2026-03-06 10:05:00'", "TIMESTAMP'2026-03-06 10:10:00'"


def _statements() -> dict[str, str]:
 """{view: its CREATE statement} for every view of the file."""
 text = "\n".join(line for line in VIEWS.read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("--"))
 found = {}
 for statement in text.split(";"):
  m = re.search(r"CREATE OR REPLACE VIEW (\w+)", statement)
  if m:
   found[m.group(1)] = statement.strip()
 return found


# ---------------------------------------------------------------------------
# 1. What the views read
# ---------------------------------------------------------------------------
def test_the_rebuilt_views_read_the_equity_facts_and_not_the_generic_one():
 statements = _statements()
 for view in REBUILT:
  assert "fact_cat_order_events" not in statements[view], view
  assert "fact_equity_trade_events" in statements[view], view
 assert "fact_equity_order_events" in statements["v_cat_order_reconstruction"]


def test_every_column_a_view_reads_is_in_the_ddl():
 gold, dims = _tables(GOLD_DDL), _tables(DIM_DDL)
 columns = {t: {c for c, _t, _nn in table["columns"]} for t, table in {**gold, **dims}.items()}
 everywhere = set().union(*columns.values())
 for view in REBUILT:
  for name in set(re.findall(r"\b[a-z]{1,2}\.([a-z_0-9]+)\b", _statements()[view])):
   assert name in everywhere or name in ("order_reporter_imid", "lifecycle_source", "side_event_code", "side_firm_roe_id",
                                         "execution_price", "execution_quantity"), (view, name)


# ---------------------------------------------------------------------------
# 2. A scenario
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return SparkSession.builder.appName("ws8-consumption-views").getOrCreate()


@pytest.fixture(scope="module")
def views(spark):
 database = f"views_{uuid.uuid4().hex[:8]}"
 spark.sql(f"CREATE DATABASE {database}")
 gold, dims = _tables(GOLD_DDL), _tables(DIM_DDL)
 _create(spark, database, gold)
 _create(spark, database, dims, only={"dim_party", "dim_event_type", "dim_instrument", "dim_venue", "dim_account", "dim_desk", "dim_trader"})
 codes = {"MENO": 1, "MEOR": 2, "MEOT": 3, "MEOTS": 4, "MEOF": 5}
 phases = {"MENO": "ORDER", "MEOR": "ROUTING", "MEOT": "EXECUTION", "MEOTS": "EXECUTION", "MEOF": "FULFILLMENT"}
 for code, sk in codes.items():
  _insert(spark, database, "dim_event_type", dim_event_type_sk=sk, cat_event_code=_q(code), event_name=_q(code + " event"),
          event_phase=_q(phases[code]), submission_file_type="'OrderEvents'")
 _insert(spark, database, "dim_party", dim_party_sk=7, party_id_bk="'P7'")
 _insert(spark, database, "dim_instrument", dim_instrument_sk=501, isin="'US4592001014'", asset_class="'EQUITY'")
 _insert(spark, database, "dim_venue", dim_venue_sk=602, mic="'XNYS'", venue_name="'New York'", venue_category="'EXCHANGE'")
 _insert(spark, database, "dim_account", dim_account_sk=701, account_id_bk="'ACC1'", account_type="'CUSTOMER'")
 _insert(spark, database, "dim_desk", dim_desk_sk=801, desk_name="'Cash'")
 _insert(spark, database, "dim_trader", dim_trader_sk=901, cat_trader_id="'TR1'")

 def order(sk, roe, code, order_id, imid="ABCD", symbol="'IBM'", at=T, **extra):
  _insert(spark, database, "fact_equity_order_events", equity_order_event_sk=sk, event_date=DAY, event_timestamp=at,
          party_sk=7, event_type_sk=codes[code], firm_roe_id=_q(roe), action_type="'NEW'", cat_event_code=_q(code),
          cat_reporter_imid=_q(imid), order_key_date=T, cat_order_id=_q(order_id), symbol=symbol, dv2_source_hk=_q(roe), **extra)

 def trade(sk, roe, code, trade_id, at=LATER, **extra):
  _insert(spark, database, "fact_equity_trade_events", equity_trade_event_sk=sk, event_date=DAY, event_timestamp=at,
          party_sk=7, event_type_sk=codes[code], firm_roe_id=_q(roe), action_type="'NEW'", cat_event_code=_q(code),
          cat_reporter_imid="'ABCD'", trade_key_date=T, trade_id=_q(trade_id), symbol="'IBM'", dv2_source_hk=_q(roe), **extra)

 def side(sk, trade_sk, code, detail, **extra):
  _insert(spark, database, "fact_equity_trade_sides", equity_trade_side_sk=sk, equity_trade_event_sk=trade_sk,
          cat_event_code=_q(code), detail_field=_q(detail), **extra)

 # Order ORD1 of ABCD in IBM: new, then routed. Two other orders share its orderID and must stay apart:
 # one under the firm's other IMID, one in another symbol.
 order(1, "R1", "MENO", "ORD1", side="'B'", price=100, quantity=300, instrument_sk=501, account_sk=701)
 order(2, "R2", "MEOR", "ORD1", at=LATER, destination="'NYSE'", destination_type="'E'", venue_sk=602)
 order(3, "R3", "MENO", "ORD1", imid="WXYZ")
 order(4, "R4", "MENO", "ORD1", symbol="'MSFT'")
 order(5, "R5", "MENO", "ORD2")                       # the sell order of the first trade
 order(6, "R6", "MENO", "ORD3", imid="OLDF")          # an order taken over in a merger, executed under ABCD

 # Trade T1: 200 at 101, both sides named. Its supplement adds a second buy order's share, 50.
 trade(10, "R10", "MEOT", "T1", at=LATEST, price=101, quantity=200, nbb_price=100.5, nbo_price=101.5,
       instrument_sk=501, venue_sk=602, desk_sk=801, trader_sk=901, cancel_flag="false", market_center_id="'N'")
 side(100, 10, "MEOT", "buyDetails", side="'B'", order_key_date=T, order_id="'ORD1'")
 side(101, 10, "MEOT", "sellDetails", side="'SL'", order_key_date=T, order_id="'ORD2'")
 trade(11, "R11", "MEOTS", "T1", at=LATEST)
 side(102, 11, "MEOTS", "buyDetails", side="'B'", quantity=50, order_key_date=T, order_id="'ORD3'", originating_imid="'OLDF'")
 # Trade T2: internalized, its side gives a firmDesignatedID and no order.
 trade(12, "R12", "MEOT", "T2", at=LATEST, price=99, quantity=10, cancel_flag="false")
 side(103, 12, "MEOT", "buyDetails", side="'B'", firm_designated_id="'FD1'")
 # Trade T3: no side details at all.
 trade(13, "R13", "MEOT", "T3", at=LATEST, price=98, quantity=5, cancel_flag="true")

 # A fulfillment that names ORD1.
 _insert(spark, database, "fact_equity_fulfillment_events", equity_fulfillment_event_sk=20, event_date=DAY, event_timestamp=LATEST,
         party_sk=7, event_type_sk=codes["MEOF"], firm_roe_id="'R20'", action_type="'NEW'", cat_event_code="'MEOF'",
         cat_reporter_imid="'ABCD'", fill_key_date=T, fulfillment_id="'F1'", symbol="'IBM'", price=101, quantity=200,
         cancel_flag="false", dv2_source_hk="'R20'")
 _insert(spark, database, "fact_equity_fulfillment_sides", equity_fulfillment_side_sk=200, equity_fulfillment_event_sk=20,
         cat_event_code="'MEOF'", detail_field="'clientDetails'", side="'B'", order_key_date=T, order_id="'ORD1'", quantity=200)

 before = spark.catalog.currentDatabase()
 spark.catalog.setCurrentDatabase(database)
 try:
  for view in REBUILT:
   spark.sql(_statements()[view])
  result = {view: spark.table(f"{database}.{view}").collect() for view in REBUILT}
 finally:
  spark.catalog.setCurrentDatabase(before)
 yield result
 spark.sql(f"DROP DATABASE {database} CASCADE")


def _order(rows, imid, symbol, order_id):
 mine = [r for r in rows if (r["order_reporter_imid"], r["symbol"], r["cat_order_id"]) == (imid, symbol, order_id)]
 return sorted(mine, key=lambda r: r["lifecycle_sequence"])


def test_an_order_is_its_whole_key_not_its_order_id(views):
 rows = views["v_cat_order_reconstruction"]
 # Three orders share the orderID ORD1. Each has its own timeline.
 assert [r["firm_roe_id"] for r in _order(rows, "WXYZ", "IBM", "ORD1")] == ["R3"]
 assert [r["firm_roe_id"] for r in _order(rows, "ABCD", "MSFT", "ORD1")] == ["R4"]
 assert len(_order(rows, "ABCD", "IBM", "ORD1")) == 4


def test_the_timeline_holds_the_orders_events_its_execution_and_its_fulfillment(views):
 timeline = _order(views["v_cat_order_reconstruction"], "ABCD", "IBM", "ORD1")
 assert [(r["lifecycle_sequence"], r["lifecycle_source"], r["cat_event_code"], r["firm_roe_id"]) for r in timeline] == [
  (1, "ORDER", "MENO", "R1"), (2, "ORDER", "MEOR", "R2"), (3, "TRADE", "MEOT", "R10"), (4, "FULFILLMENT", "MEOF", "R20")]
 assert [r["prior_event_code"] for r in timeline] == [None, "MENO", "MEOR", "MEOT"]
 assert [r["next_event_code"] for r in timeline] == ["MEOR", "MEOT", "MEOF", None]
 new, route, execution, fulfillment = timeline
 assert (new["price"], new["quantity"], new["isin"], new["account_id_bk"], new["reporting_firm_id"]) == (100, 300, "US4592001014", "ACC1", "P7")
 assert (route["destination"], route["destination_type"], route["venue_mic"], route["event_phase"]) == ("NYSE", "E", "XNYS", "ROUTING")
 # The side of a trade carries no quantity: the execution quantity is the trade's.
 assert (execution["execution_price"], execution["execution_quantity"], execution["side"], execution["cancel_flag"]) == (101, 200, "B", False)
 assert (execution["price"], execution["quantity"]) == (None, None)
 assert (fulfillment["price"], fulfillment["quantity"], fulfillment["execution_price"]) == (101, 200, None)


def test_a_supplement_side_takes_the_trades_price_and_its_own_quantity_and_follows_the_originating_imid(views):
 timeline = _order(views["v_cat_order_reconstruction"], "OLDF", "IBM", "ORD3")
 assert [(r["lifecycle_source"], r["cat_event_code"], r["firm_roe_id"]) for r in timeline] == [("ORDER", "MENO", "R6"), ("TRADE", "MEOTS", "R11")]
 execution = timeline[1]
 # The supplement has no price: it is the price of the trade with the same Trade Key.
 assert (execution["execution_price"], execution["execution_quantity"]) == (101, 50)
 # Reported under ABCD, linked to the order of OLDF.
 assert (execution["reporting_firm_imid"], execution["order_reporter_imid"]) == ("ABCD", "OLDF")


def test_a_side_that_names_no_order_is_in_no_timeline_and_no_event_is_lost_or_doubled(views):
 rows = views["v_cat_order_reconstruction"]
 assert sorted(r["firm_roe_id"] for r in rows) == sorted(["R1", "R2", "R3", "R4", "R5", "R6", "R10", "R10", "R11", "R20"])
 assert not [r for r in rows if r["cat_order_id"] is None]


def test_the_audit_has_a_row_for_each_side_of_each_trade_and_for_a_trade_with_none(views):
 rows = views["v_cat_best_execution_audit"]
 got = sorted((r["trade_id"], r["detail_field"] or "", r["side_event_code"] or "", r["cat_order_id"] or "") for r in rows)
 assert got == [("T1", "buyDetails", "MEOT", "ORD1"), ("T1", "buyDetails", "MEOTS", "ORD3"), ("T1", "sellDetails", "MEOT", "ORD2"),
                ("T2", "buyDetails", "MEOT", ""), ("T3", "", "", "")]
 # Every row is the trade itself, never its supplement.
 assert {r["cat_event_code"] for r in rows} == {"MEOT"}


def test_the_audit_gives_the_trades_price_quote_context_venue_desk_and_trader(views):
 rows = {(r["trade_id"], r["cat_order_id"]): r for r in views["v_cat_best_execution_audit"]}
 first, supplement = rows[("T1", "ORD1")], rows[("T1", "ORD3")]
 assert (first["execution_price"], first["trade_quantity"], first["execution_quantity"]) == (101, 200, 200)
 assert (float(first["nbb_price"]), float(first["nbo_price"]), first["market_center_id"]) == (100.5, 101.5, "N")
 assert (first["execution_venue_mic"], first["venue_category"], first["desk_name"], first["cat_trader_id"]) == ("XNYS", "EXCHANGE", "Cash", "TR1")
 assert (first["order_reporter_imid"], first["executing_firm_imid"]) == ("ABCD", "ABCD")
 assert (supplement["execution_price"], supplement["execution_quantity"], supplement["order_reporter_imid"]) == (101, 50, "OLDF")
 internalized, bare = rows[("T2", None)], rows[("T3", None)]
 # A side with a firmDesignatedID names no order, so no reporter of an order either.
 assert (internalized["firm_designated_id"], internalized["order_reporter_imid"], internalized["execution_quantity"]) == ("FD1", None, 10)
 assert (bare["cancel_flag"], bare["execution_price"], bare["execution_venue_mic"]) == (True, 98, None)
