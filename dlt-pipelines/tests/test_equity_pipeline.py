# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""The equity pipeline against the Gold and Silver DDL: same columns and rules, and a run on a small Silver scenario."""
from __future__ import annotations

import ast
import json
import pathlib
import re
import sys
import types
import uuid

import pytest
from pyspark.sql import SparkSession, functions as F

REPO = pathlib.Path(__file__).resolve().parents[2]
NOTEBOOK = REPO / "dlt-pipelines" / "fact_pipelines" / "dlt_fact_equity_events.py"
GOLD_DDL = REPO / "ddl" / "equity" / "02_equity_gold_delta.sql"
SILVER_DDL = REPO / "ddl" / "equity" / "01_equity_silver_delta.sql"
DIM_DDL = REPO / "ddl" / "gold" / "01_dim_tables.sql"
OPERATIONAL_DDL = REPO / "ddl" / "gold" / "03_operational_tables.sql"
CORE_LINKS_DDL = REPO / "ddl" / "dv2" / "dv2_links.sql"
CONFIG = REPO / "dlt-pipelines" / "config" / "pipeline_config.json"

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

FAMILY_NAMES = ["order", "quote", "trade", "fulfillment", "allocation"]
SIDE_NAMES = ["trade", "fulfillment"]
GOLD_TABLES = [f"fact_equity_{f}_events" for f in FAMILY_NAMES] + [f"fact_equity_{f}_sides" for f in SIDE_NAMES]


# ---------------------------------------------------------------- reading the DDL and the notebook

def _tables(path: pathlib.Path) -> dict[str, dict]:
 """{table: {"columns": [(name, type, not_null)], "body": str}} for one Delta-syntax file, columns in declared order."""
 out = {}
 for name, body, *_ in find_create_tables(path.read_text(encoding="utf-8")):
  columns = []
  for line in body.splitlines():
   m = re.match(r"\s*(\w+)\s+([A-Z]+(?:\s*\([^)]*\))?)(\s+NOT NULL)?", line)
   if m and m.group(1).upper() not in ("CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "REFERENCES"):
    columns.append((m.group(1), m.group(2), bool(m.group(3))))
  out[name.split(".")[-1]] = {"columns": columns, "body": body}
 return out


def _constants() -> dict:
 """The module-level literals of the notebook, read without running it."""
 found = {}
 for node in ast.parse(NOTEBOOK.read_text(encoding="utf-8")).body:
  if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
   try:
    found[node.targets[0].id] = ast.literal_eval(node.value)
   except ValueError:
    pass
 return found


def _config(table: str) -> dict:
 constants = _constants()
 family = table.split("_")[2]
 return constants["SIDES" if table.endswith("_sides") else "FAMILIES"][family]


# ---------------------------------------------------------------- the notebook and the DDL agree

@pytest.mark.parametrize("table", GOLD_TABLES)
def test_notebook_writes_the_ddl_columns_in_the_ddl_order(table):
 assert _config(table)["columns"] == [name for name, _t, _nn in _tables(GOLD_DDL)[table]["columns"]]


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_notebook_requires_what_the_ddl_declares_not_null(table):
 assert _config(table)["not_null"] == [name for name, _t, not_null in _tables(GOLD_DDL)[table]["columns"] if not_null]


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_notebook_rules_are_the_ddl_check_constraints(table):
 body = _tables(GOLD_DDL)[table]["body"]
 # Three kinds of rule: required whatever the date, required from a date, retired (blank) from a date.
 suffix = {"req": "_required", "reqfrom": "_required_from", "ret": "_retired"}
 checks = {column + suffix[kind]: rule for kind, column, rule in
           re.findall(r"CONSTRAINT\s+chk_fact_[a-z]+_(req|reqfrom|ret)_(\w+)\s+CHECK\s*\((.*?)\)(?=,?\s*\n)", body)}
 assert _config(table)["required"] == checks
 dated = {name for name in checks if not name.endswith("_required")}
 assert len(dated) == (8 if table == "fact_equity_quote_events" else 0)
 assert all("event_date < DATE '2026-12-07'" in checks[name] for name in dated)
 codes = re.findall(r"'(ME[A-Z]+)'", re.search(r"CONSTRAINT\s+chk_fact_\w+?_code\s+CHECK\s*\((.*?)\)\)", body, re.S).group(1))
 assert _config(table)["events"] == codes


def test_the_rules_are_not_empty():
 constants = _constants()
 # 57 rules that hold whatever the date, and the 8 of the quote fact that v4.2.0 dates from 2026-12-07.
 # (56 until 2026-12-26, when the rule that an Order Modified Supplement carries its aggregated orders was added.)
 assert sum(len(c["required"]) for c in constants["FAMILIES"].values()) == 57 + 8
 assert sum(len(c["required"]) for c in constants["SIDES"].values()) == 4


@pytest.mark.parametrize("family", FAMILY_NAMES)
def test_satellite_columns_the_notebook_reads_exist_in_silver(family):
 silver = _tables(SILVER_DDL)
 config = _constants()["FAMILIES"][family]
 satellite = {name for name, *_ in silver[f"sat_equity_{family}_event_state"]["columns"]}
 assert set(config["satellite_columns"]) <= satellite, set(config["satellite_columns"]) - satellite
 hub = {name for name, *_ in silver[f"hub_equity_{family}"]["columns"]}
 assert {config["hub_identifier"], f"equity_{family}_bk_keyDate", f"equity_{family}_bk_symbol"} <= hub
 link = {name for name, *_ in silver[f"link_equity_{family}_event"]["columns"]}
 assert {"firm_roe_id", "event_code", "event_timestamp", "event_date", "cat_reporter_imid", "record_source", "dv2_source_hk"} <= link


@pytest.mark.parametrize("family", SIDE_NAMES)
def test_side_columns_the_notebook_reads_exist_in_silver(family):
 satellite = {name for name, *_ in _tables(SILVER_DDL)[f"sat_equity_{family}_side"]["columns"]}
 assert set(_constants()["SIDES"][family]["satellite_columns"]) | {"detail_field"} <= satellite


def test_reporting_firm_is_found_through_the_reporter_dimension():
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert 'spark.table(f"{GOLD_DB}.dim_cat_reporter")' in source
 assert re.search(r"\bcat_imid\b", source) is None, "the pipeline reads dim_party.cat_imid"


def test_notebook_is_registered_in_the_pipeline_config():
 config = json.loads(CONFIG.read_text(encoding="utf-8"))
 assert "/dlt-pipelines/fact_pipelines/dlt_fact_equity_events" in json.dumps(config)


# ---------------------------------------------------------------- a run on a small scenario

@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-equity-pipeline").getOrCreate()
)


T = "TIMESTAMP'2026-03-06 10:00:00'"
EARLIER, LATER = "TIMESTAMP'2026-03-06 11:00:00'", "TIMESTAMP'2026-03-06 12:00:00'"
DAY = "DATE'2026-03-06'"


def _literal(spark_type: str):
 t = spark_type.upper()
 if t.startswith("STRING"):
  return "'x'"
 if t.startswith("BOOLEAN"):
  return "true"
 if t.startswith("TIMESTAMP"):
  return T
 if t.startswith("DATE"):
  return DAY
 return "1"


def _create(spark, database, tables, only=None):
 for name, table in tables.items():
  if only is None or name in only:
   spark.sql(f"CREATE TABLE {database}.{name} (" + ", ".join(f"{c} {t}" for c, t, _nn in table["columns"]) + ") USING parquet")


def _insert(spark, database, table, **values):
 """Insert one row. A value is SQL text as given; a bare word is quoted; True takes a value of the column's type."""
 spark.sql(f"INSERT INTO {database}.{table} ({', '.join(values)}) VALUES ({', '.join(str(v) for v in values.values())})")


def _q(text: str) -> str:
 return f"'{text}'"


@pytest.fixture(scope="module")
def run(spark):
 """Loads the notebook over a small Silver scenario and returns its tables and rules."""
 suffix = uuid.uuid4().hex[:8]
 silver_db, gold_db = f"eq_silver_{suffix}", f"eq_gold_{suffix}"
 spark.sql(f"CREATE DATABASE {silver_db}")
 spark.sql(f"CREATE DATABASE {gold_db}")
 silver, dims = _tables(SILVER_DDL), _tables(DIM_DDL)
 _create(spark, silver_db, silver)
 _create(spark, gold_db, dims, only={"dim_party", "dim_cat_reporter", "dim_event_type",
                                    "dim_instrument", "dim_venue", "dim_account", "dim_desk", "dim_trader"})
 _create(spark, gold_db, _tables(OPERATIONAL_DDL), only={"cat_feedback_error"})
 _create(spark, silver_db, _tables(CORE_LINKS_DDL), only={"link_cat_delete_instruction"})
 types_of = {t: {c: ty for c, ty, _nn in table["columns"]} for t, table in silver.items()}
 constants = _constants()
 forever = dict(effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")

 # Gold dimensions: one firm, P7, that reports under two IMIDs, and the event types used below.
 _insert(spark, gold_db, "dim_party", dim_party_sk=7, party_id_bk="'P7'", **forever)
 for sk, imid in ((71, "ABCD"), (72, "WXYZ")):
  _insert(spark, gold_db, "dim_cat_reporter", dim_cat_reporter_sk=sk, cat_reporter_imid=_q(imid), party_id_bk="'P7'", **forever)
 for sk, code in enumerate(["MENO", "MEOC", "MEOR", "MENQ", "MEOT", "MEOTS", "MEOF", "MEFA", "MEPA"], start=1):
  _insert(spark, gold_db, "dim_event_type", dim_event_type_sk=sk, cat_event_code=_q(code))

 def hub(family, hk, identifier, imid="ABCD"):
  config = constants["FAMILIES"][family]
  _insert(spark, silver_db, f"hub_equity_{family}", **{
   f"equity_{family}_hk": _q(hk), config["hub_identifier"]: _q(identifier), f"equity_{family}_bk_keyDate": T,
   f"equity_{family}_bk_symbol": "'IBM'", f"equity_{family}_bk_imid": _q(imid), "load_dts": T, "record_source": "'t'", "dv2_source_hk": "'s'"})

 def required_for(family, code):
  """Satellite columns an event of this code must carry: NOT NULL on the fact, or named for the code by a rule."""
  config = constants["FAMILIES"][family]
  named = [name[: -len("_required")] for name, rule in config["required"].items() if f"'{code}'" in rule.split(" OR ")[0]]
  return [c for c in config["satellite_columns"] if (c in config["not_null"] or c in named) and c not in ("action_type", "error_roe_id")]

 def state(family, hk, code, action="NEW", leave_out=(), loaded=T, ended="NULL", **extra):
  satellite = f"sat_equity_{family}_event_state"
  values = {c: _literal(types_of[satellite][c]) for c in required_for(family, code) if c not in leave_out}
  values.update(extra)
  _insert(spark, silver_db, satellite, **{f"equity_{family}_event_hk": _q(hk), "load_dts": loaded, "load_end_dts": ended,
                                         "hash_diff": "'h'", "record_source": "'t'", "action_type": _q(action), **values})

 def event(family, hk, hub_hk, roe, code, imid="ABCD", with_state=True, **state_arguments):
  _insert(spark, silver_db, f"link_equity_{family}_event", **{
   f"equity_{family}_event_hk": _q(hk), f"equity_{family}_hk": _q(hub_hk), "firm_roe_id": _q(roe), "event_code": _q(code),
   "event_timestamp": T, "event_date": DAY, "cat_reporter_hk": "'r'", "cat_reporter_imid": _q(imid),
   "load_dts": T, "record_source": "'src-file'", "dv2_source_hk": "'batch-1'"})
  if with_state:
   state(family, hk, code, **state_arguments)

 def side(family, hk, detail_field, **extra):
  _insert(spark, silver_db, f"sat_equity_{family}_side", **{f"equity_{family}_event_hk": _q(hk), "detail_field": _q(detail_field),
                                                           "load_dts": T, "hash_diff": "'h'", "record_source": "'t'", "side": "'B'", **extra})

 # Reference data, keyed as the dimension notebooks key it: by the hub's hash key. The venue has two
 # versions, and the events of 6 March fall in the second. One venue stopped being valid in January.
 for dimension, sk, hk in (("instrument", 501, "I-IBM"), ("account", 701, "A-1"), ("desk", 801, "D-1"), ("trader", 901, "T-1")):
  _insert(spark, gold_db, f"dim_{dimension}", **{f"dim_{dimension}_sk": sk, "dv2_source_hk": _q(hk)}, **forever)
 _insert(spark, gold_db, "dim_venue", dim_venue_sk=601, dv2_source_hk="'V-NYSE'",
         effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'2026-03-01'")
 _insert(spark, gold_db, "dim_venue", dim_venue_sk=602, dv2_source_hk="'V-NYSE'",
         effective_start_date="DATE'2026-03-02'", effective_end_date="DATE'9999-12-31'")
 _insert(spark, gold_db, "dim_venue", dim_venue_sk=603, dv2_source_hk="'V-OLD'",
         effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'2026-01-31'")

 hub("order", "OHK1", "ORD1"); hub("order", "OHK2", "ORD2"); hub("order", "OHK3", "ORD3", imid="WXYZ")
 event("order", "E1", "OHK1", "20260306_1", "MENO", rfq_id="'RFQ-1'",           # a new order answering an RFQ
       instrument_hk="'I-IBM'", account_hk="'A-1'", desk_hk="'D-1'", trader_hk="'T-1'")
 event("order", "E2", "OHK1", "20260306_2", "MEOC")                              # its cancel
 event("order", "E3", "OHK2", "20260306_3", "MENO", action="DEL")                # a deleted record
 event("order", "E4", "OHK2", "20260306_4", "MENO", leave_out=("dept_type",))    # a new order missing a required field
 event("order", "E5", "OHK1", "20260306_5", "MEOR", with_state=False)            # a route, then corrected
 state("order", "E5", "MEOR", action="NEW", loaded=T, ended=EARLIER, price=1, venue_hk="'V-OLD'")
 state("order", "E5", "MEOR", action="COR", loaded=EARLIER, price=2, venue_hk="'V-NYSE'")   # the correction names another venue
 event("order", "E6", "OHK3", "20260306_6", "MENO", imid="WXYZ",                 # reported under the firm's other IMID
       instrument_hk="'I-UNKNOWN'", venue_hk="'V-OLD'")                          # a reference with no row, and one no longer valid
 hub("quote", "QHK1", "Q1"); event("quote", "E7", "QHK1", "20260306_7", "MENQ", rfq_id="'RFQ-1'")
 hub("trade", "THK1", "T1")
 event("trade", "E8", "THK1", "20260306_8", "MEOT", instrument_hk="'I-IBM'", venue_hk="'V-NYSE'"); side("trade", "E8", "buyDetails"); side("trade", "E8", "sellDetails")
 event("trade", "E9", "THK1", "20260306_9", "MEOTS"); side("trade", "E9", "sellDetails")   # a supplement side without its quantity
 hub("fulfillment", "FHK1", "F1")
 event("fulfillment", "E10", "FHK1", "20260306_10", "MEOF"); side("fulfillment", "E10", "clientDetails")
 event("fulfillment", "E11", "FHK1", "20260306_11", "MEFA"); side("fulfillment", "E11", "clientDetails")
 hub("allocation", "AHK1", "A1"); event("allocation", "E12", "AHK1", "20260306_12", "MEPA")

 # Repairs. CAT's feedback pairs each errorROEID with the record in error.
 def feedback(error_roe_id, roe, day=DAY):
  _insert(spark, gold_db, "cat_feedback_error", error_roe_id=_q(error_roe_id), event_date=day, firm_roe_id=_q(roe))

 event("order", "E13", "OHK2", "20260306_13", "MENO")                             # a record CAT returned an error for
 event("order", "E14", "OHK2", "20260306_14", "MENO", action="RPR", error_roe_id="'9001'")   # its repair, under a new firmROEID
 feedback("9001", "20260306_13")
 event("order", "E15", "OHK2", "20260306_15", "MENO", action="RPR", error_roe_id="'9002'")   # a repair that kept its firmROEID
 feedback("9002", "20260306_15")
 event("order", "E16", "OHK2", "20260306_16", "MENO")                             # in error, but its feedback is not loaded
 event("order", "E17", "OHK2", "20260306_17", "MENO", action="RPR", error_roe_id="'9003'")
 event("trade", "E18", "THK1", "20260306_18", "MEOT")                             # a trade in error, repaired
 event("trade", "E19", "THK1", "20260306_19", "MEOT", with_state=False)           # by a record later deleted
 state("trade", "E19", "MEOT", action="RPR", loaded=T, ended=EARLIER, error_roe_id="'9004'")
 state("trade", "E19", "MEOT", action="DEL", loaded=EARLIER)
 feedback("9004", "20260306_18")
 event("order", "E20", "OHK3", "20260306_13", "MENO", imid="WXYZ")                # the same firmROEID under the other IMID

 # Delete instructions, as received: an IMID, and a firmROEID or an errorROEID.
 def delete(imid="ABCD", roe=None, error_roe_id=None, loaded=LATER):
  _insert(spark, silver_db, "link_cat_delete_instruction", delete_instruction_hk=_q(uuid.uuid4().hex), cat_reporter_hk="'r'",
          cat_reporter_imid=_q(imid), error_roe_id=_q(error_roe_id) if error_roe_id else "NULL",
          firm_roe_id=_q(roe) if roe else "NULL", load_date=loaded, record_source="'t'")

 event("order", "E21", "OHK2", "20260306_21", "MENO"); delete(roe="20260306_21")              # deleted by its firmROEID
 event("order", "E22", "OHK2", "20260306_22", "MENO", with_state=False)                        # deleted, then the firmROEID used again
 state("order", "E22", "MENO", loaded=T, ended=LATER); state("order", "E22", "MENO", loaded=LATER)
 delete(roe="20260306_22", loaded=EARLIER)
 event("order", "E23", "OHK2", "20260306_23", "MENO"); feedback("9005", "20260306_23")
 delete(error_roe_id="9005")                                                                    # deleted by its errorROEID alone
 delete(imid="WXYZ", roe="20260306_1")                                                          # another reporter's record of that firmROEID: none
 delete(roe="20260306_21", loaded=EARLIER)                                                      # a second instruction for one record
 delete(error_roe_id="9999")                                                                    # an errorROEID the feedback does not have

 # The notebook, with a stand-in for dlt that records each dataset and its rules.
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
  exec(compile(NOTEBOOK.read_text(encoding="utf-8"), str(NOTEBOOK), "exec"), {"spark": spark, "__name__": "equity_notebook"})
  result = {name: read(name) for name in GOLD_TABLES + ["v_equity_delete_instructions"]}
  for frame in result.values():
   frame.count()
 finally:
  if real_dlt is None:
   sys.modules.pop("dlt", None)
  else:
   sys.modules["dlt"] = real_dlt
  for key, value in zip(("silver_database", "gold_database"), before):
   spark.conf.set(key, value) if value is not None else spark.conf.unset(key)
 yield result, rules
 spark.sql(f"DROP DATABASE {silver_db} CASCADE")
 spark.sql(f"DROP DATABASE {gold_db} CASCADE")


def _failures(frame, table_rules):
 """{rule: number of rows that break it}, for the rules at least one row breaks."""
 broken = {}
 for name, rule in table_rules.items():
  count = frame.filter(~F.coalesce(F.expr(rule), F.lit(False))).count()
  if count:
   broken[name] = count
 return broken


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_run_produces_the_ddl_columns(run, table):
 result, _ = run
 assert result[table].columns == [name for name, _t, _nn in _tables(GOLD_DDL)[table]["columns"]]


def test_every_family_loads_its_events_and_a_deleted_record_is_not_in_gold(run):
 result, _ = run
 loaded = {table: {r["firm_roe_id"]: r["cat_event_code"] for r in result[table].collect()} for table in GOLD_TABLES if table.endswith("_events")}
 assert loaded == {
  "fact_equity_order_events": {"20260306_1": "MENO", "20260306_2": "MEOC", "20260306_4": "MENO", "20260306_5": "MEOR", "20260306_6": "MENO",
                               "20260306_13": "MENO", "20260306_14": "MENO", "20260306_15": "MENO", "20260306_16": "MENO", "20260306_17": "MENO",
                               "20260306_22": "MENO"},
  "fact_equity_quote_events": {"20260306_7": "MENQ"},
  "fact_equity_trade_events": {"20260306_8": "MEOT", "20260306_9": "MEOTS"},   # 18 and 19: see the repair tests
  "fact_equity_fulfillment_events": {"20260306_10": "MEOF", "20260306_11": "MEFA"},
  "fact_equity_allocation_events": {"20260306_12": "MEPA"},
 }


def test_a_corrected_record_is_held_once_as_corrected(run):
 result, _ = run
 rows = result["fact_equity_order_events"].filter("firm_roe_id = '20260306_5'").collect()
 assert [(r["action_type"], int(r["price"])) for r in rows] == [("COR", 2)]


def test_a_repair_under_another_key_replaces_the_record_in_error(run):
 result, _ = run
 orders = {(r["cat_reporter_imid"], r["firm_roe_id"]): r["action_type"] for r in result["fact_equity_order_events"].collect()}
 # 20260306_13 under ABCD drew an error and was repaired as 20260306_14: the repair is held, the record in error is not.
 assert ("ABCD", "20260306_13") not in orders and orders[("ABCD", "20260306_14")] == "RPR"
 # The same firmROEID under the firm's other IMID is another record, and stays.
 assert orders[("WXYZ", "20260306_13")] == "NEW"
 # A repair that kept its firmROEID is the same record: one row, as repaired.
 assert orders[("ABCD", "20260306_15")] == "RPR"
 # A repair whose errorROEID is not in the feedback replaces nothing: both stay.
 assert orders[("ABCD", "20260306_16")] == "NEW" and orders[("ABCD", "20260306_17")] == "RPR"


def test_a_record_replaced_by_a_repair_stays_out_when_the_repair_is_later_deleted(run):
 result, _ = run
 trades = {r["firm_roe_id"] for r in result["fact_equity_trade_events"].collect()}
 # 20260306_18 was replaced by the repair 20260306_19, which was then deleted: neither is held.
 assert trades == {"20260306_8", "20260306_9"}


def test_a_delete_instruction_removes_the_record_it_names(run):
 result, rules = run
 orders = {(r["cat_reporter_imid"], r["firm_roe_id"]) for r in result["fact_equity_order_events"].collect()}
 # Named by its firmROEID, and named by the errorROEID CAT gave it: both are gone.
 assert ("ABCD", "20260306_21") not in orders and ("ABCD", "20260306_23") not in orders
 # A firmROEID used again after its delete: the later record stands.
 assert ("ABCD", "20260306_22") in orders
 # An instruction from another reporter does not touch this reporter's record of the same firmROEID.
 assert ("ABCD", "20260306_1") in orders
 instructions = {(r["cat_reporter_imid"], r["firm_roe_id"]): r["instructions"] for r in result["v_equity_delete_instructions"].collect()}
 assert instructions[("ABCD", "20260306_21")] == 2 and instructions[("ABCD", "20260306_23")] == 1
 assert rules["v_equity_delete_instructions"] == {"delete_names_a_record": "firm_roe_id IS NOT NULL"}


def test_a_delete_instruction_that_names_no_record_stops_the_pipeline(run):
 result, rules = run
 # One instruction gives an errorROEID the feedback does not have. It names no record, and the rule
 # the notebook puts on the instructions, which stops the pipeline, is broken by that row alone.
 assert _failures(result["v_equity_delete_instructions"], rules["v_equity_delete_instructions"]) == {"delete_names_a_record": 1}
 unnamed = result["v_equity_delete_instructions"].filter("firm_roe_id IS NULL").collect()
 assert [(r["cat_reporter_imid"], r["instructions"]) for r in unnamed] == [("ABCD", 1)]


def test_the_instruction_table_is_in_the_core_silver_ddl():
 columns = {name: not_null for name, _t, not_null in _tables(CORE_LINKS_DDL)["link_cat_delete_instruction"]["columns"]}
 # Table 165: errorROEID and firmROEID are each conditional. The reporter and the load time are always there.
 assert columns == {"delete_instruction_hk": True, "cat_reporter_hk": True, "cat_reporter_imid": True, "error_roe_id": False,
                    "firm_roe_id": False, "load_date": True, "record_source": True}


def test_every_row_has_a_key_and_no_two_share_one(run):
 result, _ = run
 for table in GOLD_TABLES:
  key = _tables(GOLD_DDL)[table]["columns"][0][0]
  keys = [r[key] for r in result[table].select(key).collect()]
  assert keys and None not in keys and len(set(keys)) == len(keys), table


def test_the_key_of_an_event_is_the_hash_of_its_date_reporter_and_roe_id(spark, run):
 result, _ = run
 expected = spark.range(1).select(F.xxhash64(F.concat_ws("\u001f", F.lit("2026-03-06"), F.lit("ABCD"), F.lit("20260306_1")))).first()[0]
 assert result["fact_equity_order_events"].filter("firm_roe_id = '20260306_1'").first()["equity_order_event_sk"] == expected


def test_the_firm_is_found_through_the_imid_the_event_was_reported_under(run):
 result, _ = run
 rows = {r["firm_roe_id"]: r for r in result["fact_equity_order_events"].collect()}
 first, other = rows["20260306_1"], rows["20260306_6"]
 assert (first["cat_reporter_imid"], first["cat_reporter_sk"], first["party_sk"]) == ("ABCD", 71, 7)
 # The same firm under its other IMID: another reporter, the same party.
 assert (other["cat_reporter_imid"], other["cat_reporter_sk"], other["party_sk"]) == ("WXYZ", 72, 7)
 assert (first["event_type_sk"], first["date_sk"], first["symbol"], first["cat_order_id"]) == (1, 20260306, "IBM", "ORD1")
 assert (first["source_file"], first["source_batch_id"], first["dv2_source_hk"]) == ("src-file", "batch-1", "E1")


REFERENCE_KEYS = ["instrument_sk", "venue_sk", "account_sk", "desk_sk", "trader_sk"]


def test_references_resolve_to_the_dimension_row_of_the_event_date(run):
 result, _ = run
 orders = {r["firm_roe_id"]: r for r in result["fact_equity_order_events"].collect()}
 # Every reference Silver resolved, and none it did not: this order names no venue.
 assert [orders["20260306_1"][k] for k in REFERENCE_KEYS] == [501, None, 701, 801, 901]
 # The route was corrected to another venue. The version held is the correction, so its venue is the
 # one on the fact, and of that venue's two versions the one effective on the event date.
 assert orders["20260306_5"]["venue_sk"] == 602
 # A reference with no dimension row, and one whose row stopped being valid before the event date:
 # the keys are empty and the event is loaded all the same.
 assert [orders["20260306_6"][k] for k in REFERENCE_KEYS] == [None, None, None, None, None]
 # An event with no reference at all.
 assert [orders["20260306_2"][k] for k in REFERENCE_KEYS] == [None] * 5
 trade = result["fact_equity_trade_events"].filter("firm_roe_id = '20260306_8'").first()
 assert (trade["instrument_sk"], trade["venue_sk"]) == (501, 602)


def test_a_reference_never_multiplies_or_drops_an_event(run):
 result, _ = run
 # dim_venue holds two versions of one venue. An event joins one of them at most.
 for table in GOLD_TABLES:
  keys = [r[0] for r in result[table].select(_tables(GOLD_DDL)[table]["columns"][0][0]).collect()]
  assert len(keys) == len(set(keys)), table


def test_every_event_fact_carries_the_five_references_and_silver_supplies_them():
 gold, silver = _tables(GOLD_DDL), _tables(SILVER_DDL)
 for family in ("order", "quote", "trade", "fulfillment", "allocation"):
  fact = {name: not_null for name, _t, not_null in gold[f"fact_equity_{family}_events"]["columns"]}
  satellite = {name: not_null for name, _t, not_null in silver[f"sat_equity_{family}_event_state"]["columns"]}
  for key in REFERENCE_KEYS:
   # Optional on both sides: not every event names a venue or an account, and the desk and the
   # trader are the firm's attribution, which the specification does not carry.
   assert fact[key] is False, (family, key)
   assert satellite[key.replace("_sk", "_hk")] is False, (family, key)


def test_the_rfq_links_the_quote_and_the_order(spark, run):
 result, _ = run
 expected = spark.range(1).select(F.xxhash64(F.lit("RFQ-1"))).first()[0]
 orders = {r["firm_roe_id"]: r["rfq_sk"] for r in result["fact_equity_order_events"].collect()}
 assert result["fact_equity_quote_events"].first()["rfq_sk"] == orders["20260306_1"] == expected
 assert orders["20260306_2"] is None


def test_sides_belong_to_an_event_that_exists(run):
 result, _ = run
 for family, expected in (("trade", {("MEOT", "buyDetails"), ("MEOT", "sellDetails"), ("MEOTS", "sellDetails")}),
                          ("fulfillment", {("MEOF", "clientDetails"), ("MEFA", "clientDetails")})):
  events = {r[f"equity_{family}_event_sk"] for r in result[f"fact_equity_{family}_events"].collect()}
  sides = result[f"fact_equity_{family}_sides"].collect()
  assert {(s["cat_event_code"], s["detail_field"]) for s in sides} == expected
  assert {s[f"equity_{family}_event_sk"] for s in sides} <= events


def test_rules_pass_complete_rows_and_stop_the_incomplete_ones(run):
 result, rules = run
 orders = result["fact_equity_order_events"]
 assert _failures(orders.filter("firm_roe_id <> '20260306_4'"), rules["fact_equity_order_events"]) == {}
 # The new order that came without a department type breaks that rule and no other.
 assert _failures(orders.filter("firm_roe_id = '20260306_4'"), rules["fact_equity_order_events"]) == {"dept_type_required": 1}
 for table in ("fact_equity_quote_events", "fact_equity_trade_events", "fact_equity_fulfillment_events", "fact_equity_allocation_events",
               "fact_equity_fulfillment_sides"):
  assert rules[table] and _failures(result[table], rules[table]) == {}, table
 # The side of the trade supplement that came without its quantity breaks that rule; the sides of the trade do not need one.
 assert _failures(result["fact_equity_trade_sides"], rules["fact_equity_trade_sides"]) == {"quantity_required": 1}


# ---------------------------------------------------------------- checks the generic facts had (see test_fact_quality_gates.py)

import datetime  # noqa: E402

from test_fact_quality_gates import (  # noqa: E402
 CAT_IM_FILE_KIND, EQUITY_DDL, EQUITY_EVENT_FACTS, EQUITY_FACTS, equity_ddl_columns, event_date_mismatches, events_of_another_file_kind)

DIM_EVENT_TYPE_NOTEBOOK = REPO / "dlt-pipelines" / "dim_pipelines" / "dlt_dim_event_type.py"


def _seeded_file_kinds() -> dict:
 """{event code: submission file type} as the dim_event_type notebook seeds them from the pinned event list."""
 source = DIM_EVENT_TYPE_NOTEBOOK.read_text(encoding="utf-8")
 wanted = {"CAT_SPEC_VERSION", "PREVIOUS_SPEC_VERSION", "ACTIVE_EVENT_COUNT", "RETIRED_EVENT_COUNT", "SOURCE_CSV",
           "CAT_IM_FILE_KIND", "_category_to_flags", "_csv_to_rows"}
 namespace = {"Path": pathlib.Path, "csv": __import__("csv"), "date": datetime.date, "__file__": str(DIM_EVENT_TYPE_NOTEBOOK)}
 for node in ast.parse(source).body:
  name = node.name if isinstance(node, ast.FunctionDef) else getattr(getattr(node, "targets", [None])[0], "id", None)
  if name in wanted:
   exec(ast.get_source_segment(source, node), namespace)
   wanted.discard(name)
 assert not wanted, f"dlt_dim_event_type.py no longer defines {sorted(wanted)}"
 return {row[1]: row[5] for row in namespace["_csv_to_rows"]()}


def test_these_checks_read_the_same_facts_and_ddl_as_the_pipeline_tests():
 assert EQUITY_FACTS == GOLD_TABLES and EQUITY_DDL == GOLD_DDL
 assert EQUITY_EVENT_FACTS == [t for t in GOLD_TABLES if t.endswith("_events")]


@pytest.mark.parametrize("table", [t for t in GOLD_TABLES if t.endswith("_events")])
def test_loaded_event_dates_are_the_dates_of_their_event_timestamps(run, table):
 result, _ = run
 assert result[table].count() > 0
 assert event_date_mismatches(result[table]).count() == 0


def test_the_event_date_check_finds_a_wrong_date_and_reads_the_date_in_eastern_time(spark):
 before = spark.conf.get("spark.sql.session.timeZone")
 try:
  # 23:30 on 6 March in New York is 04:30 on 7 March in UTC. The event date is 6 March.
  spark.conf.set("spark.sql.session.timeZone", "UTC")
  rows = spark.sql("SELECT TIMESTAMP'2026-03-07 04:30:00' AS event_timestamp, d AS event_date, n FROM VALUES "
                   "(DATE'2026-03-06', 'the Eastern date'), (DATE'2026-03-07', 'the UTC date'), (CAST(NULL AS DATE), 'no date') AS t(d, n)").collect()
  rows = spark.createDataFrame(rows)
  found = {}
  for zone in ("UTC", "America/New_York", "Asia/Kolkata"):
   spark.conf.set("spark.sql.session.timeZone", zone)
   found[zone] = sorted(r["n"] for r in event_date_mismatches(rows).collect())
 finally:
  spark.conf.set("spark.sql.session.timeZone", before)
 # The same answer in every session time zone: only the Eastern date is right.
 assert found == {zone: ["no date", "the UTC date"] for zone in found}


def test_every_equity_event_code_is_seeded_with_the_order_events_file_kind():
 kinds = _seeded_file_kinds()
 assert len(kinds) == 99
 for family, config in _constants()["FAMILIES"].items():
  wrong = {code: kinds.get(code) for code in config["events"] if kinds.get(code) != CAT_IM_FILE_KIND}
  assert not wrong, f"{family}: dim_event_type seeds these events with another file kind, or not at all: {wrong}"


def test_the_file_kind_check_finds_an_event_of_another_kind_and_one_that_is_unknown(spark):
 fact = spark.createDataFrame([("MENO",), ("MENO",), ("MEPA",), ("MONO",), ("XXXX",)], "cat_event_code STRING")
 # An event-type table as it was seeded until 2026-12-24, when option events were given a file kind the
 # specification does not have. XXXX is not an event at all.
 event_types = spark.createDataFrame(
  [("MENO", CAT_IM_FILE_KIND), ("MEPA", CAT_IM_FILE_KIND), ("MONO", "OptionEvents")], "cat_event_code STRING, submission_file_type STRING")
 found = sorted((r["cat_event_code"], r["file_kind"]) for r in events_of_another_file_kind(fact, event_types).collect())
 assert found == [("MONO", "OptionEvents"), ("XXXX", None)]


def test_every_event_code_is_seeded_with_the_one_file_kind_the_specification_has():
 kinds = _seeded_file_kinds()
 # Equity, option and multi-leg alike (CAT IM Tech Specs v4.1.0r15, Section 6.1.1, Table 143).
 assert len(kinds) == 99 and set(kinds.values()) == {CAT_IM_FILE_KIND}


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_the_ddl_reader_of_the_data_checks_agrees_with_this_files(table):
 assert equity_ddl_columns(table) == [name for name, _t, _nn in _tables(GOLD_DDL)[table]["columns"]]


# ---------------------------------------------------------------- the fields of the two tables that were read short
#
# Until 2026-12-25 the extract lacked rows 51 to 54 of Order Modified (MEOM) and rows 18 to 33 of Order
# Effective (MEOE). So nothing knew that MEOE must carry an orderType, or that it has a triggerPrice.

EQUITY_DDL_FILES = {
    "silver": ["01_equity_silver_delta.sql", "03_equity_silver_hive.sql", "07_equity_silver_fabric_lakehouse.sql",
               "08_equity_silver_fabric_warehouse.sql"],
    "gold": ["02_equity_gold_delta.sql", "04_equity_gold_hive.sql", "05_equity_gold_fabric_lakehouse.sql",
             "06_equity_gold_fabric_warehouse.sql"],
}


def _mapping_rows(column):
    import csv
    with (REPO / "ddl" / "gold" / "06_cat_field_mapping.csv").open(encoding="utf-8", newline="") as handle:
        return [r for r in csv.DictReader(handle) if r["gold_table"] == "fact_equity_order_events" and r["gold_column"] == column]


def test_the_order_fact_and_its_satellite_have_a_trigger_price_in_every_dialect():
    for layer, table in (("silver", "sat_equity_order_event_state"), ("gold", "fact_equity_order_events")):
        for name in EQUITY_DDL_FILES[layer]:
            tables = {t.split(".")[-1]: body for t, body, *_ in find_create_tables((REPO / "ddl" / "equity" / name).read_text(encoding="utf-8"))}
            found = re.search(r"^\s*trigger_price\s+(DECIMAL\s*\(\s*\d+\s*,\s*\d+\s*\))", tables[table], re.M)
            assert found, (name, table)
            assert found.group(1).replace(" ", "") == "DECIMAL(38,18)", (name, found.group(1))
    order = _constants()["FAMILIES"]["order"]
    assert "trigger_price" in order["columns"] and "trigger_price" in order["satellite_columns"]
    assert "trigger_price" not in order["not_null"]            # conditional: MEOE row 32


def test_the_mapping_names_the_events_that_were_missing():
    def events(column):
        (row,) = _mapping_rows(column)
        return set(row["cat_event_codes"].split(","))
    assert events("trigger_price") == {"MEOE"}
    assert _mapping_rows("trigger_price")[0]["cat_json_field"] == "triggerPrice"
    assert events("bfmm_flag") == {"MENO", "MEOM"}
    for column in ("nbbo_source", "nbbo_timestamp", "net_price"):
        assert {"MEOM", "MEOE"} <= events(column), column
    for column in ("quantity", "min_qty", "order_type", "seq_num", "ats_display_ind", "display_price", "working_price",
                   "display_qty", "nbb_price", "nbb_qty", "nbo_price", "nbo_qty"):
        assert "MEOE" in events(column), column


def test_an_order_effective_event_without_its_order_type_stops_the_pipeline(spark):
    rule = _constants()["FAMILIES"]["order"]["required"]["order_type_required"]
    assert "'MEOE'" in rule
    rows = spark.createDataFrame(
        [("MEOE", None, "an Order Effective event with no orderType"),
         ("MEOE", "LMT", "an Order Effective event with one"),
         ("MEOC", None, "a cancel, which carries no orderType")],
        "cat_event_code STRING, order_type STRING, what STRING")
    stopped = [r["what"] for r in rows.filter(f"NOT ({rule})").collect()]
    assert stopped == ["an Order Effective event with no orderType"]
    # The Gold table says the same.
    body = _tables(GOLD_DDL)["fact_equity_order_events"]["body"]
    check = re.search(r"CONSTRAINT chk_fact_eqoe_req_order_type CHECK \((.*?)\),?\s*$", body, re.M).group(1)
    assert "'MEOE'" in check and check.endswith("order_type IS NOT NULL")



def test_an_order_modified_supplement_without_its_aggregated_orders_stops_the_pipeline(spark):
    # aggregatedOrders is required on MEOMS (Table 33 row 11, PDF p.137). The rule the notebook loads the order fact under:
    rule = _constants()["FAMILIES"]["order"]["required"]["aggregated_orders_json_required"]
    assert rule == "cat_event_code NOT IN ('MEOMS') OR aggregated_orders_json IS NOT NULL"
    rows = spark.createDataFrame(
        [("MEOMS", None, "an Order Modified Supplement with no aggregated orders"),
         ("MEOMS", '[{"orderID":"A1","orderKeyDate":"20260306T000000"}]', "an Order Modified Supplement with them"),
         ("MEOM", None, "an Order Modified event, where they are conditional"),
         ("MENOS", None, "a New Order Supplement, where they are conditional")],
        "cat_event_code STRING, aggregated_orders_json STRING, what STRING")
    stopped = [r["what"] for r in rows.filter(f"NOT ({rule})").collect()]
    assert stopped == ["an Order Modified Supplement with no aggregated orders"]
    # The Gold table says the same, and the notebook reads the column from the satellite.
    body = _tables(GOLD_DDL)["fact_equity_order_events"]["body"]
    check = re.search(r"CONSTRAINT chk_fact_eqoe_req_aggregated_orders_json CHECK \((.*?)\),?\s*$", body, re.M).group(1)
    assert check == rule
    order = _constants()["FAMILIES"]["order"]
    assert "aggregated_orders_json" in order["satellite_columns"] and "aggregated_orders_json" not in order["not_null"]
