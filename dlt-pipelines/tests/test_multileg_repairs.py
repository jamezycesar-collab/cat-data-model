# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Repairs and delete instructions in the multi-leg pipeline: what Gold holds is each record as it stands.

CAT IM Tech Specs v4.2.0r4, Section 7.6.1 (Repair CAT Errors, PDF p.362) and
Section 7.6.3 (Record Delete Instructions, PDF p.365); the document prints
those pages as 324 and 327. The equity and option notebooks apply the same
rules (test_equity_pipeline.py, test_option_pipeline.py). What differs here
is where the key of a record is: the multi-leg links have no
cat_reporter_imid (it is the IMID in the key of the order or the quote, in
its hub), and link_multileg_event has no event_date (it is the date of
event_timestamp in Eastern Time, whatever the session's time zone).

The scenario of test_multileg_pipeline.py has no repair across keys and no
delete instruction, and its assertions stand unchanged: those records come
out as they did.
"""
from __future__ import annotations

import pathlib
import re
import sys
import types
import uuid

import pytest
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from test_multileg_pipeline import (  # noqa: E402
 CORE_LINKS_DDL, DIM_DDL, GOLD_DDL, GOLD_TABLES, NOTEBOOK, OPERATIONAL_DDL, SILVER_DDL, _create, _literal, _notebook_constants, _tables)

EQUITY_NOTEBOOK = NOTEBOOK.parent / "dlt_fact_equity_events.py"
T = "TIMESTAMP'2026-03-06 10:00:00'"
EARLIER, LATER = "TIMESTAMP'2026-03-06 11:00:00'", "TIMESTAMP'2026-03-06 12:00:00'"
DAY = "DATE'2026-03-06'"
ROE = "20260306_"
VIEWS = ["v_multileg_delete_instructions", "v_multileg_replaced_records"]


@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return SparkSession.builder.appName("multileg-repairs").getOrCreate()


def _q(text: str) -> str:
 return f"'{text}'"


def _load(spark, silver_db, gold_db):
 """Runs the notebook over the two databases with a stand-in for dlt, and returns its tables and their rules."""
 datasets, rules, cache = {}, {}, {}
 dlt = types.ModuleType("dlt")

 def dataset(**options):
  def wrap(function):
   datasets[options["name"]] = function
   rules.setdefault(options["name"], {})
   return function
  return wrap

 def expectations(expected):
  def wrap(function):
   rules[next(n for n, f in datasets.items() if f is function)] = dict(expected)
   return function
  return wrap

 def read(name):
  if name not in cache:
   cache[name] = datasets[name]().cache()
  return cache[name]

 dlt.table, dlt.view, dlt.expect_all_or_fail, dlt.read = dataset, dataset, expectations, read
 before = (spark.conf.get("silver_database", None), spark.conf.get("gold_database", None))
 spark.conf.set("silver_database", silver_db)
 spark.conf.set("gold_database", gold_db)
 real_dlt = sys.modules.get("dlt")
 sys.modules["dlt"] = dlt
 try:
  exec(compile(NOTEBOOK.read_text(encoding="utf-8"), str(NOTEBOOK), "exec"), {"spark": spark, "__name__": "multileg_notebook"})
  result = {name: read(name) for name in GOLD_TABLES + VIEWS}
  for frame in result.values():
   frame.count()
 finally:
  if real_dlt is None:
   sys.modules.pop("dlt", None)
  else:
   sys.modules["dlt"] = real_dlt
  for key, value in zip(("silver_database", "gold_database"), before):
   spark.conf.set(key, value) if value is not None else spark.conf.unset(key)
 return result, rules


@pytest.fixture(scope="module")
def run(spark):
 """Loads the notebook over a Silver scenario of repairs and delete instructions, and returns its tables and rules."""
 suffix = uuid.uuid4().hex[:8]
 silver_db, gold_db = f"mlr_silver_{suffix}", f"mlr_gold_{suffix}"
 spark.sql(f"CREATE DATABASE {silver_db}")
 spark.sql(f"CREATE DATABASE {gold_db}")
 silver = _tables(SILVER_DDL)
 _create(spark, silver_db, silver)
 types_of = {table: dict(columns) for table, (columns, _body) in silver.items()}
 _create(spark, gold_db, _tables(DIM_DDL), only={"dim_party", "dim_cat_reporter", "dim_event_type", "dim_venue", "dim_instrument"})
 _create(spark, gold_db, _tables(OPERATIONAL_DDL), only={"cat_feedback_error"})
 _create(spark, silver_db, _tables(CORE_LINKS_DDL), only={"link_cat_delete_instruction"})
 constants = _notebook_constants()

 def insert(database, table, **values):
  spark.sql(f"INSERT INTO {database}.{table} ({', '.join(values)}) VALUES ({', '.join(str(v) for v in values.values())})")

 forever = dict(effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")
 insert(gold_db, "dim_party", dim_party_sk=7, party_id_bk="'P7'", **forever)
 for sk, imid in ((71, "ABCD"), (72, "WXYZ")):
  insert(gold_db, "dim_cat_reporter", dim_cat_reporter_sk=sk, cat_reporter_imid=_q(imid), party_id_bk="'P7'", **forever)
 for sk, code in enumerate(["MLNO", "MLOC", "MLNQ"], start=1):
  insert(gold_db, "dim_event_type", dim_event_type_sk=sk, cat_event_code=_q(code))
 insert(gold_db, "dim_instrument", dim_instrument_sk=11, dv2_source_hk="'IHK1'", **forever)

 # Silver: one RFQ; an order and a quote of the reporter ABCD, and an order of the firm's other IMID, WXYZ.
 insert(silver_db, "hub_rfq", rfq_hk="'RHK1'", rfq_bk="'RFQ-1'", load_dts=T, record_source="'t'", dv2_source_hk="'s'")
 for hk, order_id, imid in (("OHK1", "ORD1", "ABCD"), ("OHK9", "ORD9", "WXYZ")):
  insert(silver_db, "hub_multileg_order", multileg_order_hk=_q(hk), multileg_order_bk_orderID=_q(order_id),
         multileg_order_bk_keyDate=DAY, multileg_order_bk_imid=_q(imid), load_dts=T, record_source="'t'", dv2_source_hk="'s'")
 insert(silver_db, "hub_multileg_quote", multileg_quote_hk="'QHK1'", multileg_quote_bk_quoteID="'Q1'", multileg_quote_bk_keyDate=DAY,
        multileg_quote_bk_imid="'ABCD'", multileg_quote_bk_rfqID="'RFQ-1'", load_dts=T, record_source="'t'", dv2_source_hk="'s'")
 # Two legs of the order ORD1: every event of it that has legs is given both.
 for n, side in enumerate(("B", "SL"), start=1):
  insert(silver_db, "hub_multileg_leg", multileg_leg_hk=_q(f"LHK{n}"), multileg_order_hk="'OHK1'", leg_seq=n,
         load_dts=T, record_source="'t'", dv2_source_hk="'s'")
  insert(silver_db, "link_multileg_order_leg", multileg_order_leg_hk=_q(f"OL{n}"), multileg_order_hk="'OHK1'", multileg_leg_hk=_q(f"LHK{n}"),
         instrument_hk="'IHK1'", leg_side=_q(side), leg_ratio=1, load_dts=T, record_source="'t'", dv2_source_hk="'s'")

 def required_for(code, rules):
  return [name[: -len("_required")] for name, rule in rules.items() if f"'{code}'" in rule.split(" OR ")[0]]

 def order_state(hk, code="MLNO", action="NEW", loaded=T, ended="NULL", **extra):
  values = {c: _literal(types_of["sat_multileg_event_state"][c]) for c in required_for(code, constants["ORDER_REQUIRED"])}
  values.update(extra)
  insert(silver_db, "sat_multileg_event_state", multileg_event_hk=_q(hk), load_dts=loaded, load_end_dts=ended, hash_diff="'h'",
         record_source="'t'", action_type=_q(action), **values)

 def order(hk, roe, code="MLNO", order_hk="OHK1", with_state=True, at=T, **state):
  # link_multileg_event has no event_date and no cat_reporter_imid.
  insert(silver_db, "link_multileg_event", multileg_event_hk=_q(hk), multileg_order_hk=_q(order_hk), firm_roe_id=_q(ROE + roe),
         event_code=_q(code), event_timestamp=at, event_type_hk="'e'", load_dts=T, record_source="'src-file'", dv2_source_hk="'batch-1'")
  if with_state:
   order_state(hk, code, **state)

 def quote_state(hk, action="NEW", loaded=T, ended="NULL", **extra):
  values = {c: _literal(types_of["sat_multileg_quote_event_state"][c]) for c in required_for("MLNQ", constants["QUOTE_REQUIRED"])}
  values.update(rfq_id="'RFQ-1'", **extra)
  insert(silver_db, "sat_multileg_quote_event_state", multileg_quote_event_hk=_q(hk), load_dts=loaded, load_end_dts=ended, hash_diff="'h'",
         record_source="'t'", action_type=_q(action), **values)

 def quote(hk, roe, with_state=True, **state):
  insert(silver_db, "link_multileg_quote_event", multileg_quote_event_hk=_q(hk), multileg_quote_hk="'QHK1'", firm_roe_id=_q(ROE + roe),
         event_code="'MLNQ'", event_timestamp=T, event_date=DAY, load_dts=T, record_source="'src-file'", dv2_source_hk="'batch-1'")
  if with_state:
   quote_state(hk, **state)
  for n, side in enumerate(("B", "SL"), start=1):
   insert(silver_db, "sat_multileg_quote_leg", multileg_quote_event_hk=_q(hk), leg_seq=n, load_dts=T, hash_diff="'h'",
          record_source="'t'", leg_side=_q(side), leg_ratio_quantity=1)

 def feedback(error_roe_id, roe, day=DAY):
  insert(gold_db, "cat_feedback_error", error_roe_id=_q(error_roe_id), event_date=day, firm_roe_id=_q(ROE + roe))

 def delete(imid="ABCD", roe=None, error_roe_id=None, loaded=LATER):
  insert(silver_db, "link_cat_delete_instruction", delete_instruction_hk=_q(uuid.uuid4().hex), cat_reporter_hk="'r'",
         cat_reporter_imid=_q(imid), error_roe_id=_q(error_roe_id) if error_roe_id else "NULL",
         firm_roe_id=_q(ROE + roe) if roe else "NULL", load_date=loaded, record_source="'t'")

 # Records nothing touches.
 order("K1", "k1", rfq_id="'RFQ-1'"); order("K2", "k2", "MLOC"); quote("KQ", "kq")
 order("K3", "k3", with_state=False)                                    # a correction: one record, as corrected
 order_state("K3", action="NEW", loaded=T, ended=EARLIER, price=1); order_state("K3", action="COR", loaded=EARLIER, price=2)

 # Repairs. CAT's feedback pairs each errorROEID with the record in error.
 order("R1", "r1")                                                      # an order CAT returned an error for
 order("R2", "r2", action="RPR", error_roe_id="'9001'"); feedback("9001", "r1")   # its repair, under a new firmROEID
 order("R3", "r3", action="RPR", error_roe_id="'9002'"); feedback("9002", "r3")   # a repair that kept its firmROEID
 order("R4", "r4"); order("R5", "r5", action="RPR", error_roe_id="'9003'")        # the feedback of 9003 is not loaded
 order("R6", "r6", at="TIMESTAMP'2026-03-05 10:00:00'")                 # an order reported with the wrong Event Date,
 order("R7", "r6", action="RPR", error_roe_id="'9004'")                 # repaired under the same firmROEID on 6 March
 feedback("9004", "r6", day="DATE'2026-03-05'")
 quote("RQ1", "rq1")                                                    # a quote in error, repaired as an order event:
 order("R8", "r8", action="RPR", error_roe_id="'9005'"); feedback("9005", "rq1")  # the repair is in the other family
 order("R9", "r9")                                                      # an order in error, repaired as a quote
 quote("RQ2", "rq2", action="RPR", error_roe_id="'9006'"); feedback("9006", "r9")
 order("R10", "r10")                                                    # an order in error, repaired
 order("R11", "r11", with_state=False)                                  # by a record later deleted
 order_state("R11", action="RPR", loaded=T, ended=EARLIER, error_roe_id="'9007'"); order_state("R11", action="DEL", loaded=EARLIER)
 feedback("9007", "r10")
 order("R12", "r1", order_hk="OHK9")                                    # the firmROEID r1 under the firm's other IMID

 # Delete instructions, as received: an IMID, and a firmROEID or an errorROEID.
 order("D1", "d1"); delete(roe="d1")                                    # deleted by its firmROEID
 order("D2", "d2"); feedback("9008", "d2"); delete(error_roe_id="9008")   # deleted by its errorROEID alone
 quote("DQ", "dq"); delete(roe="dq")                                    # a quote deleted by its firmROEID
 order("D3", "d3", with_state=False)                                    # deleted, then the firmROEID used again
 order_state("D3", loaded=T, ended=LATER); order_state("D3", loaded=LATER)
 delete(roe="d3", loaded=EARLIER)
 delete(imid="WXYZ", roe="k1")                                          # another reporter's instruction for that firmROEID
 order("D4", "d4", order_hk="OHK9"); delete(imid="WXYZ", roe="d4")      # the other reporter's own record, deleted
 delete(roe="d1", loaded=EARLIER)                                       # a second instruction for one record
 delete(error_roe_id="9999")                                            # an errorROEID the feedback does not have

 result, rules = _load(spark, silver_db, gold_db)
 yield result, rules
 spark.sql(f"DROP DATABASE {silver_db} CASCADE")
 spark.sql(f"DROP DATABASE {gold_db} CASCADE")


def _roe(suffix: str) -> str:
 return ROE + suffix


def _held(frame) -> dict:
 """{(CAT Reporter IMID, firmROEID): actionType} of the rows of an event fact."""
 return {(r["cat_reporter_imid"], r["firm_roe_id"]): r["action_type"] for r in frame.collect()}


def _failures(frame, table_rules):
 broken = {}
 for name, rule in table_rules.items():
  count = frame.filter(~F.coalesce(F.expr(rule), F.lit(False))).count()
  if count:
   broken[name] = count
 return broken


# ---------------------------------------------------------------- what stands

def test_the_records_nothing_touches_are_held_as_before(run):
 result, _ = run
 orders, quotes = _held(result["fact_multileg_order_events"]), _held(result["fact_multileg_quote_events"])
 assert orders[("ABCD", _roe("k1"))] == "NEW" and orders[("ABCD", _roe("k2"))] == "NEW" and quotes[("ABCD", _roe("kq"))] == "NEW"
 # A correction reuses its firmROEID: one row, as corrected.
 rows = result["fact_multileg_order_events"].filter(f"firm_roe_id = '{_roe('k3')}'").collect()
 assert [(r["action_type"], int(r["price"])) for r in rows] == [("COR", 2)]
 first = result["fact_multileg_order_events"].filter(f"firm_roe_id = '{_roe('k1')}'").first()
 assert (first["cat_reporter_imid"], first["cat_reporter_sk"], first["party_sk"], first["date_sk"], first["cat_order_id"]) == ("ABCD", 71, 7, 20260306, "ORD1")


def test_exactly_the_records_that_stand_are_in_gold(run):
 result, _ = run
 orders = {(imid, roe[len(ROE):]) for imid, roe in _held(result["fact_multileg_order_events"])}
 assert orders == {("ABCD", "k1"), ("ABCD", "k2"), ("ABCD", "k3"),
                   ("ABCD", "r2"), ("ABCD", "r3"), ("ABCD", "r4"), ("ABCD", "r5"), ("ABCD", "r6"), ("ABCD", "r8"),
                   ("WXYZ", "r1"), ("ABCD", "d3")}
 quotes = {(imid, roe[len(ROE):]) for imid, roe in _held(result["fact_multileg_quote_events"])}
 assert quotes == {("ABCD", "kq"), ("ABCD", "rq2")}


# ---------------------------------------------------------------- repairs

def test_a_repair_under_another_firm_roe_id_replaces_the_record_in_error(run):
 result, _ = run
 orders = _held(result["fact_multileg_order_events"])
 # r1 under ABCD drew an error and was repaired as r2: the repair is held, the record in error is not.
 assert ("ABCD", _roe("r1")) not in orders and orders[("ABCD", _roe("r2"))] == "RPR"
 # The same firmROEID under the firm's other IMID is another record, and stays. The IMID is the hub's.
 assert orders[("WXYZ", _roe("r1"))] == "NEW"
 # A repair that kept its firmROEID is the same record: one row, as repaired.
 assert orders[("ABCD", _roe("r3"))] == "RPR"
 # A repair whose errorROEID is not in the feedback replaces nothing: both stay.
 assert orders[("ABCD", _roe("r4"))] == "NEW" and orders[("ABCD", _roe("r5"))] == "RPR"


def test_a_repair_under_another_event_date_replaces_the_record_in_error(run):
 result, _ = run
 # r6 was reported with an eventTimestamp of 5 March and repaired, under the same firmROEID, with one of 6 March.
 # link_multileg_event has no event_date: the date of each record is the date of its eventTimestamp.
 rows = result["fact_multileg_order_events"].filter(f"firm_roe_id = '{_roe('r6')}'").collect()
 assert [(str(r["event_date"]), r["action_type"]) for r in rows] == [("2026-03-06", "RPR")]
 replaced = {(str(r["event_date"]), r["cat_reporter_imid"], r["firm_roe_id"]) for r in result["v_multileg_replaced_records"].collect()}
 assert ("2026-03-05", "ABCD", _roe("r6")) in replaced and ("2026-03-06", "ABCD", _roe("r6")) not in replaced


def test_a_repair_removes_the_record_it_replaced_from_the_other_family(run):
 result, _ = run
 orders, quotes = _held(result["fact_multileg_order_events"]), _held(result["fact_multileg_quote_events"])
 # The quote rq1 was repaired as the order event r8: the quote fact no longer holds rq1.
 assert ("ABCD", _roe("rq1")) not in quotes and orders[("ABCD", _roe("r8"))] == "RPR"
 # The order r9 was repaired as the quote rq2: the order fact no longer holds r9.
 assert ("ABCD", _roe("r9")) not in orders and quotes[("ABCD", _roe("rq2"))] == "RPR"


def test_a_record_replaced_by_a_repair_stays_out_when_the_repair_is_later_deleted(run):
 result, _ = run
 orders = _held(result["fact_multileg_order_events"])
 # r10 was replaced by the repair r11, which was then deleted: neither is held.
 assert ("ABCD", _roe("r10")) not in orders and ("ABCD", _roe("r11")) not in orders


def test_the_replaced_records_are_these_and_no_other(run):
 result, _ = run
 replaced = {(r["cat_reporter_imid"], r["firm_roe_id"][len(ROE):]) for r in result["v_multileg_replaced_records"].collect()}
 assert replaced == {("ABCD", "r1"), ("ABCD", "r6"), ("ABCD", "rq1"), ("ABCD", "r9"), ("ABCD", "r10")}


# ---------------------------------------------------------------- delete instructions

def test_a_delete_instruction_removes_the_record_it_names_by_either_identifier(run):
 result, rules = run
 orders, quotes = _held(result["fact_multileg_order_events"]), _held(result["fact_multileg_quote_events"])
 # Named by its firmROEID, and named by the errorROEID CAT gave it: both are gone. So is the quote.
 assert ("ABCD", _roe("d1")) not in orders and ("ABCD", _roe("d2")) not in orders and ("ABCD", _roe("dq")) not in quotes
 instructions = {(r["cat_reporter_imid"], r["firm_roe_id"]): r["instructions"] for r in result["v_multileg_delete_instructions"].collect()}
 assert instructions[("ABCD", _roe("d1"))] == 2 and instructions[("ABCD", _roe("d2"))] == 1
 assert rules["v_multileg_delete_instructions"] == {"delete_names_a_record": "firm_roe_id IS NOT NULL"}


def test_a_firm_roe_id_used_again_after_its_delete_stands(run):
 result, _ = run
 rows = result["fact_multileg_order_events"].filter(f"firm_roe_id = '{_roe('d3')}'").collect()
 assert len(rows) == 1 and rows[0]["action_type"] == "NEW"


def test_another_reporters_instruction_does_not_touch_this_reporters_record(run):
 result, _ = run
 orders = _held(result["fact_multileg_order_events"])
 # WXYZ's instruction for the firmROEID k1 names no record of ABCD: ABCD's k1 stays.
 assert ("ABCD", _roe("k1")) in orders
 # WXYZ's instruction for its own record removes it. The reporter of a multi-leg record is the IMID in its hub.
 assert ("WXYZ", _roe("d4")) not in orders


def test_a_delete_instruction_that_names_no_record_stops_the_pipeline(run):
 result, rules = run
 assert _failures(result["v_multileg_delete_instructions"], rules["v_multileg_delete_instructions"]) == {"delete_names_a_record": 1}
 unnamed = result["v_multileg_delete_instructions"].filter("firm_roe_id IS NULL").collect()
 assert [(r["cat_reporter_imid"], r["instructions"]) for r in unnamed] == [("ABCD", 1)]


# ---------------------------------------------------------------- legs

def test_the_legs_of_a_removed_record_go_with_it(run):
 result, _ = run
 events = {r["multileg_order_event_sk"]: r["firm_roe_id"][len(ROE):] for r in result["fact_multileg_order_events"].collect()}
 legs = result["fact_multileg_order_legs"].collect()
 # Every leg belongs to an event that is in the fact.
 assert {l["multileg_order_event_sk"] for l in legs} <= set(events)
 with_legs = sorted({events[l["multileg_order_event_sk"]] for l in legs})
 # The events of ORD1 that have legs and stand: two legs each. r1, r9, r10, r11, d1 and d2 were MLNO events of the
 # same order and have none; neither has k2, a cancel, which carries no legs.
 assert with_legs == ["d3", "k1", "k3", "r2", "r3", "r4", "r5", "r6", "r8"]
 assert len(legs) == 2 * len(with_legs)
 quote_events = {r["multileg_quote_event_sk"]: r["firm_roe_id"][len(ROE):] for r in result["fact_multileg_quote_events"].collect()}
 quote_legs = result["fact_multileg_quote_legs"].collect()
 # The quotes rq1 (repaired as an order) and dq (deleted) had two legs each in Silver; none is in Gold.
 assert sorted({quote_events[l["multileg_quote_event_sk"]] for l in quote_legs}) == ["kq", "rq2"] and len(quote_legs) == 4


def test_every_row_has_a_key_and_no_two_share_one(run):
 result, _ = run
 for table, key in (("fact_multileg_order_events", "multileg_order_event_sk"), ("fact_multileg_order_legs", "multileg_order_leg_sk"),
                    ("fact_multileg_quote_events", "multileg_quote_event_sk"), ("fact_multileg_quote_legs", "multileg_quote_leg_sk")):
  keys = [r[key] for r in result[table].select(key).collect()]
  assert keys and None not in keys and len(set(keys)) == len(keys), table


def test_the_facts_still_have_the_ddl_columns_and_the_complete_rows_pass_their_rules(run):
 result, rules = run
 for table in GOLD_TABLES:
  assert result[table].columns == [c for c, _ in _tables(GOLD_DDL)[table][0]], table
 for table in ("fact_multileg_order_events", "fact_multileg_quote_events", "fact_multileg_order_legs", "fact_multileg_quote_legs"):
  assert rules[table] and _failures(result[table], rules[table]) == {}, table


# ---------------------------------------------------------------- the notebook

def test_the_key_of_a_multileg_record_is_read_from_where_silver_holds_it():
 silver = _tables(SILVER_DDL)
 columns = {table: {c for c, _t in silver[table][0]} for table in silver}
 # What differs from equity and options: no reporter on either link, and no event date on the order link.
 assert "cat_reporter_imid" not in columns["link_multileg_event"] and "cat_reporter_imid" not in columns["link_multileg_quote_event"]
 assert "event_date" not in columns["link_multileg_event"] and "event_date" in columns["link_multileg_quote_event"]
 assert "multileg_order_bk_imid" in columns["hub_multileg_order"] and "multileg_quote_bk_imid" in columns["hub_multileg_quote"]
 families = _notebook_constants()["FAMILY_TABLES"]
 assert families == {
  "order": ("link_multileg_event", "multileg_event_hk", "hub_multileg_order", "multileg_order_hk", "multileg_order_bk_imid", "sat_multileg_event_state"),
  "quote": ("link_multileg_quote_event", "multileg_quote_event_hk", "hub_multileg_quote", "multileg_quote_hk", "multileg_quote_bk_imid",
            "sat_multileg_quote_event_state")}
 for link, event_hk, hub, hub_hk, imid, satellite in families.values():
  assert {event_hk, hub_hk, "firm_roe_id", "event_timestamp"} <= columns[link]
  assert {hub_hk, imid} <= columns[hub]
  assert {event_hk, "action_type", "error_roe_id", "load_dts", "load_end_dts"} <= columns[satellite]
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert 'F.col("event_date") if "event_date" in link.columns else eastern_date("event_timestamp")' in source
 assert _notebook_constants()["REPLACED_KEY"] == ["event_date", "cat_reporter_imid", "firm_roe_id"]


def test_the_repair_and_delete_logic_is_the_equity_notebooks():
 # The two functions that find the records, and the filter that leaves them out, are the equity notebook's,
 # but for the names and for where the key is read.
 def body(path, name):
  text = path.read_text(encoding="utf-8")
  start = text.index(f"def {name}(")
  end = text.index("\n\n\n", start)
  return [line.strip() for line in text[start:end].splitlines() if line.strip() and not line.strip().startswith("#")]
 assert body(NOTEBOOK, "_delete_instructions") == body(EQUITY_NOTEBOOK, "_delete_instructions")
 ours, theirs = body(NOTEBOOK, "_replaced_by_repairs"), body(EQUITY_NOTEBOOK, "_replaced_by_repairs")
 # The feedback is read, and the replaced keys are worked out, in the same lines.
 assert ours[:9] == theirs[:9] and ours[-11:] == theirs[-11:]
 source = NOTEBOOK.read_text(encoding="utf-8")
 standing = source[source.index("def _standing(events):"):source.index("# dim_rfq - one row per RFQID")]
 assert 'F.col("deleted_at").isNull() | (F.col("_version_loaded") > F.col("deleted_at"))' in standing
 assert '.join(dlt.read("v_multileg_replaced_records"), REPLACED_KEY, "left_anti")' in standing
 # Both event views pass through it, and the legs are read from those views.
 assert source.count("events = _standing(") == 2
 assert 'dlt.read("v_multileg_order_events").filter(F.col("cat_event_code").isin(ORDER_EVENT_CODES_WITH_LEGS))' in source
 assert re.search(r'def fact_multileg_quote_legs\(\):\n events = dlt\.read\("v_multileg_quote_events"\)', source)


# ---------------------------------------------------------------- the Event Date is the Eastern date, whatever the session
#
# Until 2026-12-26 the notebook took the date of event_timestamp in the session's time zone. An order of 8 PM
# Eastern is at 01:00 UTC the next day, so a session in UTC gave it the next day's date. CAT's feedback holds
# the Eastern date, so a repair of that order under another firmROEID did not find it, and both stayed in Gold.

EVENING = "TIMESTAMP'2026-03-07 01:00:00+00:00'"       # 8 PM Eastern on 6 March 2026
NOON = "TIMESTAMP'2026-03-06 17:00:00+00:00'"          # noon Eastern on 6 March 2026


@pytest.fixture(scope="module", params=["UTC", "America/New_York", "Asia/Kolkata"])
def evening(spark, request):
 """The notebook run, in one session time zone, over an order of 8 PM Eastern that was repaired under another firmROEID."""
 zone = request.param
 before = spark.conf.get("spark.sql.session.timeZone")
 spark.conf.set("spark.sql.session.timeZone", zone)
 suffix = uuid.uuid4().hex[:8]
 silver_db, gold_db = f"mle_silver_{suffix}", f"mle_gold_{suffix}"
 try:
  spark.sql(f"CREATE DATABASE {silver_db}")
  spark.sql(f"CREATE DATABASE {gold_db}")
  silver = _tables(SILVER_DDL)
  _create(spark, silver_db, silver)
  _create(spark, gold_db, _tables(DIM_DDL), only={"dim_party", "dim_cat_reporter", "dim_event_type", "dim_venue", "dim_instrument"})
  _create(spark, gold_db, _tables(OPERATIONAL_DDL), only={"cat_feedback_error"})
  _create(spark, silver_db, _tables(CORE_LINKS_DDL), only={"link_cat_delete_instruction"})
  types_of = dict(silver["sat_multileg_event_state"][0])
  required = [name[: -len("_required")] for name, rule in _notebook_constants()["ORDER_REQUIRED"].items() if "'MLNO'" in rule.split(" OR ")[0]]

  def insert(database, table, **values):
   spark.sql(f"INSERT INTO {database}.{table} ({', '.join(values)}) VALUES ({', '.join(str(v) for v in values.values())})")

  forever = dict(effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")
  insert(gold_db, "dim_party", dim_party_sk=7, party_id_bk="'P7'", **forever)
  insert(gold_db, "dim_cat_reporter", dim_cat_reporter_sk=71, cat_reporter_imid="'ABCD'", party_id_bk="'P7'", **forever)
  insert(gold_db, "dim_event_type", dim_event_type_sk=1, cat_event_code="'MLNO'")
  insert(gold_db, "dim_instrument", dim_instrument_sk=11, dv2_source_hk="'IHK1'", **forever)
  insert(silver_db, "hub_multileg_order", multileg_order_hk="'OHK1'", multileg_order_bk_orderID="'ORD1'", multileg_order_bk_keyDate=DAY,
         multileg_order_bk_imid="'ABCD'", load_dts=T, record_source="'t'", dv2_source_hk="'s'")
  insert(silver_db, "hub_multileg_leg", multileg_leg_hk="'LHK1'", multileg_order_hk="'OHK1'", leg_seq=1, load_dts=T, record_source="'t'", dv2_source_hk="'s'")
  insert(silver_db, "link_multileg_order_leg", multileg_order_leg_hk="'OL1'", multileg_order_hk="'OHK1'", multileg_leg_hk="'LHK1'",
         instrument_hk="'IHK1'", leg_side="'B'", leg_ratio=1, load_dts=T, record_source="'t'", dv2_source_hk="'s'")

  def order(hk, roe, at, action="NEW", **extra):
   insert(silver_db, "link_multileg_event", multileg_event_hk=_q(hk), multileg_order_hk="'OHK1'", firm_roe_id=_q(ROE + roe), event_code="'MLNO'",
          event_timestamp=at, event_type_hk="'e'", load_dts=T, record_source="'src-file'", dv2_source_hk="'batch-1'")
   values = {c: _literal(types_of[c]) for c in required}
   values.update(extra)
   insert(silver_db, "sat_multileg_event_state", multileg_event_hk=_q(hk), load_dts=T, hash_diff="'h'", record_source="'t'",
          action_type=_q(action), **values)

  order("E1", "e1", EVENING)                                              # an order of 8 PM Eastern that CAT returned an error for
  order("E2", "e2", EVENING, action="RPR", error_roe_id="'9100'")          # its repair, under another firmROEID
  # CAT's feedback names the record in error by its Event Date, which is the Eastern date, and its firmROEID.
  insert(gold_db, "cat_feedback_error", error_roe_id="'9100'", event_date=DAY, firm_roe_id=_q(ROE + "e1"))
  order("N1", "n1", NOON)                                                 # an order of noon, whose date is the same in every zone
  result, rules = _load(spark, silver_db, gold_db)
  collected = {name: frame.collect() for name, frame in result.items()}
  expected_key = {roe: spark.range(1).select(F.xxhash64(F.concat_ws("\u001f", F.lit("2026-03-06"), F.lit("ABCD"), F.lit(ROE + roe)))).first()[0]
                  for roe in ("e2", "n1")}
  yield zone, collected, expected_key
 finally:
  spark.sql(f"DROP DATABASE IF EXISTS {silver_db} CASCADE")
  spark.sql(f"DROP DATABASE IF EXISTS {gold_db} CASCADE")
  spark.conf.set("spark.sql.session.timeZone", before)


def test_an_evening_order_repaired_under_another_firm_roe_id_is_left_out_in_every_session_time_zone(evening):
 zone, collected, _ = evening
 orders = {r["firm_roe_id"][len(ROE):]: r for r in collected["fact_multileg_order_events"]}
 # The record in error is gone and its repair is held, whatever the session's time zone.
 assert sorted(orders) == ["e2", "n1"], zone
 assert orders["e2"]["action_type"] == "RPR"
 replaced = {(str(r["event_date"]), r["cat_reporter_imid"], r["firm_roe_id"]) for r in collected["v_multileg_replaced_records"]}
 assert replaced == {("2026-03-06", "ABCD", ROE + "e1")}, zone


def test_the_event_date_of_an_evening_order_is_its_eastern_date_in_every_session_time_zone(evening):
 zone, collected, expected_key = evening
 orders = {r["firm_roe_id"][len(ROE):]: r for r in collected["fact_multileg_order_events"]}
 for roe in ("e2", "n1"):
  row = orders[roe]
  # 8 PM Eastern on 6 March is 7 March in UTC and in India. The Event Date is 6 March.
  assert (str(row["event_date"]), row["date_sk"]) == ("2026-03-06", 20260306), (zone, roe)
  # The row key is built on that date, so it is the same key in every session.
  assert row["multileg_order_event_sk"] == expected_key[roe], (zone, roe)
  assert (row["cat_reporter_sk"], row["party_sk"], row["event_type_sk"]) == (71, 7, 1), (zone, roe)
 # The legs carry the key of their event, and none belongs to the record that was replaced.
 legs = collected["fact_multileg_order_legs"]
 assert sorted(l["multileg_order_event_sk"] for l in legs) == sorted(expected_key.values()), zone


def test_the_notebook_reads_the_date_in_eastern_time_in_both_places():
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert _notebook_constants()["CAT_TIME_ZONE"] == "America/New_York"
 assert """return F.to_date(F.expr(f"convert_timezone('{CAT_TIME_ZONE}', {timestamp_column})"))""" in source
 # The key of a record, for repairs, and the event itself: the same date in both.
 assert 'else eastern_date("event_timestamp")' in source
 assert 'eastern_date("event_timestamp").alias("event_date"),' in source
 # No date is taken in the session's time zone any more.
 code = "\n".join(line for line in source.splitlines() if not line.lstrip().startswith("#"))
 assert code.count("F.to_date(") == 1 and "to_date(F.col(" not in code
