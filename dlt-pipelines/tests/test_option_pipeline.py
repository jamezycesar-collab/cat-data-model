# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""The option pipeline against the Gold and Silver DDL: same columns and rules, and a run on a small Silver scenario.

On the pattern of test_equity_pipeline.py. The scenario holds one event of
each of the 30 simple option events of CAT IM Tech Specs v4.2.0r4, Section
5.1, and then the cases a record goes through: a correction, a repair, a
delete, side details, and a record that lacks a field its event requires.
"""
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
PIPELINES = REPO / "dlt-pipelines" / "fact_pipelines"
NOTEBOOK = PIPELINES / "dlt_fact_option_events.py"
EQUITY_NOTEBOOK = PIPELINES / "dlt_fact_equity_events.py"
REPLACED_NOTEBOOKS = ["dlt_fact_option_order_events", "dlt_fact_option_executions", "dlt_fact_option_allocations"]
GOLD_DDL = REPO / "ddl" / "option" / "02_option_gold_delta.sql"
SILVER_DDL = REPO / "ddl" / "option" / "07_option_events_silver_delta.sql"
OLDER_SILVER_DDL = REPO / "ddl" / "option" / "01_option_silver_delta.sql"      # hub_option_order is here
DIM_DDL = REPO / "ddl" / "gold" / "01_dim_tables.sql"
OPERATIONAL_DDL = REPO / "ddl" / "gold" / "03_operational_tables.sql"
CORE_LINKS_DDL = REPO / "ddl" / "dv2" / "dv2_links.sql"
CONFIG = REPO / "dlt-pipelines" / "config" / "pipeline_config.json"
README = REPO / "dlt-pipelines" / "README.md"
DIM_INSTRUMENT_NOTEBOOK = REPO / "dlt-pipelines" / "dim_pipelines" / "dlt_dim_instrument.py"

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

FAMILY_NAMES = ["order", "trade", "fulfillment", "allocation"]
SIDE_NAMES = ["trade", "fulfillment"]
SIDE_FIELDS = {"trade": ("buyDetails", "sellDetails"), "fulfillment": ("clientDetails", "firmDetails")}
EVENT_FACTS = [f"fact_option_{f}_events" for f in FAMILY_NAMES]
GOLD_TABLES = EVENT_FACTS + [f"fact_option_{f}_sides" for f in SIDE_NAMES]
RETIRED_QUOTES = ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"]
REFERENCE_KEYS = ["venue_sk", "account_sk", "desk_sk", "trader_sk"]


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


def _silver() -> dict[str, dict]:
 """The option event model in Silver: the event file, and hub_option_order from the older file."""
 return {**_tables(SILVER_DDL), "hub_option_order": _tables(OLDER_SILVER_DDL)["hub_option_order"]}


def _constants(path: pathlib.Path = NOTEBOOK) -> dict:
 """The module-level literals of a notebook, read without running it."""
 found = {}
 for node in ast.parse(path.read_text(encoding="utf-8")).body:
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
 checks = {column + "_required": rule for column, rule in
           re.findall(r"CONSTRAINT\s+chk_fact_[a-z]+_req_(\w+)\s+CHECK\s*\((.*?)\)(?=,?\s*\n)", body)}
 assert _config(table)["required"] == checks
 # Every CHECK of the table is one of these, the code list, or one of the three record rules.
 n_record = 3 if table.endswith("_events") else 0
 assert len(re.findall(r"CONSTRAINT\s+chk_", body)) == len(checks) + 1 + n_record
 codes = re.findall(r"'(MO[A-Z]+)'", re.search(r"CONSTRAINT\s+chk_fact_\w+?_code\s+CHECK\s*\((.*?)\)(?=,?\s*\n)", body, re.S).group(1))
 assert _config(table)["events"] == codes


def test_the_rules_are_not_empty_and_cover_all_thirty_events():
 constants = _constants()
 assert {f: len(c["events"]) for f, c in constants["FAMILIES"].items()} == {"order": 24, "trade": 1, "fulfillment": 3, "allocation": 2}
 assert {f: len(c["required"]) for f, c in constants["FAMILIES"].items()} == {"order": 28, "trade": 0, "fulfillment": 5, "allocation": 0}
 assert {f: len(c["required"]) for f, c in constants["SIDES"].items()} == {"trade": 0, "fulfillment": 3}
 # The order supplement must carry its aggregated orders: the rule the Gold table has is one the notebook loads under.
 assert constants["FAMILIES"]["order"]["required"]["aggregated_orders_json_required"] == \
  "cat_event_code NOT IN ('MOOMS') OR aggregated_orders_json IS NOT NULL"


@pytest.mark.parametrize("family", FAMILY_NAMES)
def test_satellite_columns_the_notebook_reads_exist_in_silver(family):
 silver = _silver()
 config = _constants()["FAMILIES"][family]
 satellite = {name for name, *_ in silver[f"sat_option_{family}_event_state"]["columns"]}
 assert set(config["satellite_columns"]) <= satellite, set(config["satellite_columns"]) - satellite
 assert {"venue_hk", "account_hk", "desk_hk", "trader_hk", "load_dts", "load_end_dts"} <= satellite
 hub = {name for name, *_ in silver[f"hub_option_{family}"]["columns"]}
 assert {config["hub_identifier"], f"option_{family}_bk_keyDate", f"option_{family}_bk_optionID"} <= hub
 link = {name for name, *_ in silver[f"link_option_{family}_event"]["columns"]}
 assert {"firm_roe_id", "event_code", "event_timestamp", "event_date", "cat_reporter_imid", "record_source", "dv2_source_hk"} <= link


@pytest.mark.parametrize("family", SIDE_NAMES)
def test_side_columns_the_notebook_reads_exist_in_silver(family):
 satellite = {name for name, *_ in _silver()[f"sat_option_{family}_side"]["columns"]}
 assert set(_constants()["SIDES"][family]["satellite_columns"]) | {"detail_field"} <= satellite


def test_the_notebook_reads_the_event_model_and_none_of_the_superseded_tables():
 source = NOTEBOOK.read_text(encoding="utf-8")
 # The code alone: the module's docstring names the tables it no longer reads.
 code = "\n".join(line for line in source[source.index("import dlt"):].splitlines() if not line.lstrip().startswith("#"))
 for table in ("link_option_event", "link_option_child_order", "sat_option_order_state", "sat_option_event_state",
               "fact_option_executions", "fact_option_allocations"):
  assert not re.search(rf"\b{table}\b", code), table
 assert 'spark.table(f"{SILVER_DB}.link_option_{family}_event")' in source
 assert 'spark.table(f"{SILVER_DB}.hub_option_{family}")' in source
 assert '_current(f"sat_option_{family}_event_state")' in source and '_current(f"sat_option_{family}_side")' in source


def test_reporting_firm_is_found_through_the_reporter_dimension():
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert 'spark.table(f"{GOLD_DB}.dim_cat_reporter")' in source
 assert re.search(r"\bcat_imid\b", source) is None, "the pipeline reads dim_party.cat_imid"


def test_the_loader_is_the_equity_loader():
 # From the record rules down the two notebooks are the same code, except where an option differs:
 # the names, optionID for symbol, and the instrument reference, which options do not have.
 def loader(path, product):
  text = path.read_text(encoding="utf-8")
  return [line.replace(f"{product}_", "X_") for line in text[text.index("RECORD_RULES = {"):].splitlines() if not line.lstrip().startswith("#")]
 equity, option = loader(EQUITY_NOTEBOOK, "equity"), loader(NOTEBOOK, "option")
 differing = sorted(set(equity) ^ set(option))
 assert len(differing) == 12, differing
 assert all(any(word in line for word in ("instrument", "symbol", "optionID", "equity", "option", "REFERENCES above")) for line in differing), differing


def test_the_one_notebook_replaces_the_three_and_is_registered():
 for name in REPLACED_NOTEBOOKS:
  assert not (PIPELINES / f"{name}.py").exists(), name
 registered = json.dumps(json.loads(CONFIG.read_text(encoding="utf-8")))
 assert registered.count("/dlt-pipelines/fact_pipelines/dlt_fact_option_events") == 1
 assert not [name for name in REPLACED_NOTEBOOKS if f"{name}\"" in registered]
 readme = README.read_text(encoding="utf-8")
 # The README lists the files that are there: the new notebook, and none of the three (it names them once, as replaced).
 listing = [line for line in readme.splitlines() if line.startswith("│")]
 assert any("dlt_fact_option_events.py" in line for line in listing)
 assert not [name for name in REPLACED_NOTEBOOKS if any(name in line for line in listing)]
 assert "lists six notebooks" in readme and len(re.findall(r'"path": "/dlt-pipelines/fact_pipelines/', CONFIG.read_text(encoding="utf-8"))) == 6
 # Every notebook the config names exists.
 for path in re.findall(r'"path": "(/dlt-pipelines/[^"]+)"', CONFIG.read_text(encoding="utf-8")):
  assert (REPO / (path.lstrip("/") + ".py")).exists(), path


def test_no_option_fact_takes_a_retired_quote_code(spark):
 constants = _constants()
 admitted = [code for config in constants["FAMILIES"].values() for code in config["events"]]
 assert len(admitted) == len(set(admitted)) == 30 and not set(RETIRED_QUOTES) & set(admitted)
 assert not [code for code in RETIRED_QUOTES if re.search(rf"'{code}'", NOTEBOOK.read_text(encoding="utf-8"))]
 # The rule each fact is loaded under refuses every one of them, on any date.
 rows = spark.createDataFrame([(code,) for code in RETIRED_QUOTES + ["MONO", "MOOT"]], "cat_event_code STRING")
 for family, config in constants["FAMILIES"].items():
  rule = "cat_event_code IN (" + ", ".join(repr(c) for c in config["events"]) + ")"
  refused = {r["cat_event_code"] for r in rows.filter(f"NOT ({rule})").collect()}
  assert set(RETIRED_QUOTES) <= refused, family
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert 'rules["event_code_valid"] = "cat_event_code IN (" + ", ".join(repr(c) for c in config["events"]) + ")"' in source
 assert source.count("dlt.expect_all_or_fail(") == 3      # the event facts, the side tables, the delete instructions


def test_instrument_sk_is_left_empty_and_the_reason_is_what_the_files_say():
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert '.withColumn("instrument_sk", F.lit(None).cast("bigint"))' in source
 assert "instrument_sk" not in _constants()["REFERENCES"] and list(_constants()["REFERENCES"]) == REFERENCE_KEYS
 assert "OPEN: the\n# option satellites name the option in hub_option_instrument" in source
 # The three facts behind the note: the satellites point to hub_option_instrument, the dimension is built
 # from hub_instrument, and no Silver table of the option model relates the two hubs.
 silver = _silver()
 for family in FAMILY_NAMES:
  satellite = silver[f"sat_option_{family}_event_state"]
  assert "option_instrument_hk" in {name for name, *_ in satellite["columns"]}
  assert "instrument_hk" not in {name for name, *_ in satellite["columns"]}
 dimension = DIM_INSTRUMENT_NOTEBOOK.read_text(encoding="utf-8")
 assert 'spark.table(f"{SILVER_DB}.hub_instrument")' in dimension and "hub_option_instrument" not in dimension
 for name, table in {**_tables(SILVER_DDL), **_tables(OLDER_SILVER_DDL)}.items():
  columns = {c for c, *_ in table["columns"]}
  assert not ({"option_instrument_hk", "instrument_hk"} <= columns), name
 # The fact has the column, and it is optional.
 gold = _tables(GOLD_DDL)
 for table in EVENT_FACTS:
  assert {name: not_null for name, _t, not_null in gold[table]["columns"]}["instrument_sk"] is False


# ---------------------------------------------------------------- a run on a small scenario

@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return SparkSession.builder.appName("option-pipeline").getOrCreate()


T = "TIMESTAMP'2026-12-08 10:00:00'"
EARLIER, LATER = "TIMESTAMP'2026-12-08 11:00:00'", "TIMESTAMP'2026-12-08 12:00:00'"
DAY = "DATE'2026-12-08'"
ROE = "20261208_"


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
 spark.sql(f"INSERT INTO {database}.{table} ({', '.join(values)}) VALUES ({', '.join(str(v) for v in values.values())})")


def _q(text: str) -> str:
 return f"'{text}'"


@pytest.fixture(scope="module")
def run(spark):
 """Loads the notebook over a small Silver scenario and returns its tables and rules."""
 suffix = uuid.uuid4().hex[:8]
 silver_db, gold_db = f"op_silver_{suffix}", f"op_gold_{suffix}"
 spark.sql(f"CREATE DATABASE {silver_db}")
 spark.sql(f"CREATE DATABASE {gold_db}")
 silver, dims = _silver(), _tables(DIM_DDL)
 _create(spark, silver_db, silver)
 _create(spark, gold_db, dims, only={"dim_party", "dim_cat_reporter", "dim_event_type", "dim_venue", "dim_account", "dim_desk", "dim_trader"})
 _create(spark, gold_db, _tables(OPERATIONAL_DDL), only={"cat_feedback_error"})
 _create(spark, silver_db, _tables(CORE_LINKS_DDL), only={"link_cat_delete_instruction"})
 types_of = {t: {c: ty for c, ty, _nn in table["columns"]} for t, table in silver.items()}
 constants = _constants()
 family_of = {code: family for family, config in constants["FAMILIES"].items() for code in config["events"]}
 all_codes = list(family_of)
 forever = dict(effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")

 # Gold dimensions: one firm, P7, that reports under two IMIDs, and every option event type.
 _insert(spark, gold_db, "dim_party", dim_party_sk=7, party_id_bk="'P7'", **forever)
 for sk, imid in ((71, "ABCD"), (72, "WXYZ")):
  _insert(spark, gold_db, "dim_cat_reporter", dim_cat_reporter_sk=sk, cat_reporter_imid=_q(imid), party_id_bk="'P7'", **forever)
 spark.sql(f"INSERT INTO {gold_db}.dim_event_type (dim_event_type_sk, cat_event_code) VALUES "
           + ", ".join(f"({sk}, '{code}')" for sk, code in enumerate(all_codes, start=1)))
 for dimension, sk, hk in (("account", 701, "A-1"), ("desk", 801, "D-1"), ("trader", 901, "T-1")):
  _insert(spark, gold_db, f"dim_{dimension}", **{f"dim_{dimension}_sk": sk, "dv2_source_hk": _q(hk)}, **forever)
 # The venue has two versions, and the events of 8 December fall in the second. One venue stopped being valid in January.
 _insert(spark, gold_db, "dim_venue", dim_venue_sk=601, dv2_source_hk="'V-CBOE'", effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'2026-12-01'")
 _insert(spark, gold_db, "dim_venue", dim_venue_sk=602, dv2_source_hk="'V-CBOE'", effective_start_date="DATE'2026-12-02'", effective_end_date="DATE'9999-12-31'")
 _insert(spark, gold_db, "dim_venue", dim_venue_sk=603, dv2_source_hk="'V-OLD'", effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'2026-01-31'")

 def hub(family, hk, identifier, imid="ABCD"):
  config = constants["FAMILIES"][family]
  _insert(spark, silver_db, f"hub_option_{family}", **{
   f"option_{family}_hk": _q(hk), config["hub_identifier"]: _q(identifier), f"option_{family}_bk_keyDate": T,
   f"option_{family}_bk_optionID": "'AAPL  261218C00200000'", f"option_{family}_bk_imid": _q(imid),
   "load_dts": T, "record_source": "'t'", "dv2_source_hk": "'s'"})

 def needed(config, code):
  """Columns a row of this code must carry: NOT NULL on the table, or named for the code by a rule."""
  named = [name[: -len("_required")] for name, rule in config["required"].items() if f"'{code}'" in rule.split(" OR ")[0]]
  return [c for c in config["satellite_columns"] if (c in config["not_null"] or c in named) and c not in ("action_type", "error_roe_id")]

 def state(family, hk, code, action="NEW", leave_out=(), loaded=T, ended="NULL", **extra):
  satellite = f"sat_option_{family}_event_state"
  values = {c: _literal(types_of[satellite][c]) for c in needed(constants["FAMILIES"][family], code) if c not in leave_out}
  values.update(extra)
  _insert(spark, silver_db, satellite, **{f"option_{family}_event_hk": _q(hk), "load_dts": loaded, "load_end_dts": ended,
                                         "hash_diff": "'h'", "record_source": "'t'", "action_type": _q(action), **values})

 def event(hk, roe, code, imid="ABCD", with_state=True, hub_hk=None, **state_arguments):
  family = family_of[code]
  _insert(spark, silver_db, f"link_option_{family}_event", **{
   f"option_{family}_event_hk": _q(hk), f"option_{family}_hk": _q(hub_hk or HUBS[family]), "firm_roe_id": _q(ROE + roe), "event_code": _q(code),
   "event_timestamp": T, "event_date": DAY, "cat_reporter_hk": "'r'", "cat_reporter_imid": _q(imid),
   "load_dts": T, "record_source": "'src-file'", "dv2_source_hk": "'batch-1'"})
  if with_state:
   state(family, hk, code, **state_arguments)

 def side(family, hk, code, detail_field, leave_out=(), **extra):
  satellite = f"sat_option_{family}_side"
  values = {c: _literal(types_of[satellite][c]) for c in needed(constants["SIDES"][family], code) if c not in leave_out}
  values.update(extra)
  _insert(spark, silver_db, satellite, **{f"option_{family}_event_hk": _q(hk), "detail_field": _q(detail_field),
                                         "load_dts": T, "hash_diff": "'h'", "record_source": "'t'", **values})

 HUBS = {"order": "OHK1", "trade": "THK1", "fulfillment": "FHK1", "allocation": "AHK1"}
 hub("order", "OHK1", "ORD1"); hub("order", "OHK3", "ORD3", imid="WXYZ")
 hub("trade", "THK1", "TRD1"); hub("fulfillment", "FHK1", "FUL1"); hub("allocation", "AHK1", "ALC1")

 # One event of each of the 30 option events, holding what its table requires and no more. Each
 # trade and fulfillment event comes with both of its sides.
 for code in all_codes:
  event(f"EV-{code}", code, code)
  if family_of[code] in SIDE_FIELDS:
   for detail_field in SIDE_FIELDS[family_of[code]]:
    side(family_of[code], f"EV-{code}", code, detail_field)

 # The cases a record goes through.
 event("C1", "c1", "MONO", rfq_id="'RFQ-1'", venue_hk="'V-CBOE'", account_hk="'A-1'", desk_hk="'D-1'", trader_hk="'T-1'")   # an order answering an RFQ, with its references
 event("C2", "c2", "MOOR", with_state=False)                                               # a route, then corrected
 state("order", "C2", "MOOR", action="NEW", loaded=T, ended=EARLIER, price=1, venue_hk="'V-OLD'")
 state("order", "C2", "MOOR", action="COR", loaded=EARLIER, price=2, venue_hk="'V-CBOE'")   # the correction names another venue
 event("C3", "c3", "MONO", action="DEL")                                                   # a record whose current version is a delete
 event("C4", "c4", "MONO", leave_out=("dept_type",))                                       # a new order missing a required field
 event("C5", "c5", "MONO", imid="WXYZ", hub_hk="OHK3", venue_hk="'V-OLD'", account_hk="'A-UNKNOWN'")   # the firm's other IMID; a venue no longer valid, an account with no row
 event("C6", "c6", "MOOMS", leave_out=("aggregated_orders_json",))                         # an order supplement without its aggregated orders
 event("C7", "c7", "MOOFS"); side("fulfillment", "C7", "MOOFS", "firmDetails", leave_out=("quantity",))   # a supplement side without its quantity

 def feedback(error_roe_id, roe, day=DAY):
  _insert(spark, gold_db, "cat_feedback_error", error_roe_id=_q(error_roe_id), event_date=day, firm_roe_id=_q(ROE + roe))

 # Repairs. CAT's feedback pairs each errorROEID with the record in error.
 event("R1", "r1", "MONO")                                                     # a record CAT returned an error for
 event("R2", "r2", "MONO", action="RPR", error_roe_id="'9001'"); feedback("9001", "r1")    # its repair, under a new firmROEID
 event("R3", "r3", "MONO", action="RPR", error_roe_id="'9002'"); feedback("9002", "r3")    # a repair that kept its firmROEID
 event("R4", "r4", "MONO")                                                     # in error, but its feedback is not loaded
 event("R5", "r5", "MONO", action="RPR", error_roe_id="'9003'")
 event("R6", "r6", "MOOT")                                                     # a trade in error, repaired as a fulfillment:
 event("R7", "r7", "MOOF", action="RPR", error_roe_id="'9004'"); feedback("9004", "r6")    # the repair is in another family
 event("R8", "r8", "MOPA")                                                     # an allocation in error, repaired
 event("R9", "r9", "MOPA", with_state=False)                                   # by a record later deleted
 state("allocation", "R9", "MOPA", action="RPR", loaded=T, ended=EARLIER, error_roe_id="'9005'")
 state("allocation", "R9", "MOPA", action="DEL", loaded=EARLIER)
 feedback("9005", "r8")
 event("R10", "r1", "MONO", imid="WXYZ", hub_hk="OHK3")                        # the same firmROEID under the other IMID

 # Delete instructions, as received: an IMID, and a firmROEID or an errorROEID.
 def delete(imid="ABCD", roe=None, error_roe_id=None, loaded=LATER):
  _insert(spark, silver_db, "link_cat_delete_instruction", delete_instruction_hk=_q(uuid.uuid4().hex), cat_reporter_hk="'r'",
          cat_reporter_imid=_q(imid), error_roe_id=_q(error_roe_id) if error_roe_id else "NULL",
          firm_roe_id=_q(ROE + roe) if roe else "NULL", load_date=loaded, record_source="'t'")

 event("D1", "d1", "MONO"); delete(roe="d1")                                    # deleted by its firmROEID
 event("D2", "d2", "MOOT"); feedback("9006", "d2"); delete(error_roe_id="9006")  # a trade deleted by its errorROEID alone
 event("D3", "d3", "MONO", with_state=False)                                    # deleted, then the firmROEID used again
 state("order", "D3", "MONO", loaded=T, ended=LATER); state("order", "D3", "MONO", loaded=LATER)
 delete(roe="d3", loaded=EARLIER)
 delete(imid="WXYZ", roe="c1")                                                  # another reporter's record of that firmROEID: none
 delete(roe="d1", loaded=EARLIER)                                               # a second instruction for one record
 delete(error_roe_id="9999")                                                    # an errorROEID the feedback does not have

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
  exec(compile(NOTEBOOK.read_text(encoding="utf-8"), str(NOTEBOOK), "exec"), {"spark": spark, "__name__": "option_notebook"})
  result = {name: read(name) for name in GOLD_TABLES + ["v_option_delete_instructions"]}
  for frame in result.values():
   frame.count()
 finally:
  if real_dlt is None:
   sys.modules.pop("dlt", None)
  else:
   sys.modules["dlt"] = real_dlt
  for key, value in zip(("silver_database", "gold_database"), before):
   spark.conf.set(key, value) if value is not None else spark.conf.unset(key)
 yield result, rules, sorted(datasets)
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


def _roe(suffix: str) -> str:
 return ROE + suffix


def test_the_notebook_defines_the_six_facts_and_their_views(run):
 _result, rules, datasets = run
 assert datasets == sorted(GOLD_TABLES + [f"v_option_{f}_events" for f in FAMILY_NAMES] + ["v_option_delete_instructions", "v_option_replaced_records"])
 # Every fact is loaded under rules that stop the pipeline; the views that feed them carry none of their own.
 for table in GOLD_TABLES:
  assert len(rules[table]) > 5, table
 assert not any(rules[f"v_option_{f}_events"] for f in FAMILY_NAMES)


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_run_produces_the_ddl_columns(run, table):
 result, *_ = run
 assert result[table].columns == [name for name, _t, _nn in _tables(GOLD_DDL)[table]["columns"]]


def test_all_thirty_events_load_each_into_the_fact_of_its_family(run):
 result, *_ = run
 constants = _constants()
 loaded = {}
 for family, config in constants["FAMILIES"].items():
  rows = result[f"fact_option_{family}_events"].collect()
  by_roe = {r["firm_roe_id"]: r["cat_event_code"] for r in rows}
  # The event of each code is there under its own firmROEID, in this fact and no other.
  assert [by_roe.get(_roe(code)) for code in config["events"]] == config["events"], family
  assert {r["cat_event_code"] for r in rows} <= set(config["events"])
  loaded[family] = sorted({r["cat_event_code"] for r in rows}, key=config["events"].index)
 assert sum(len(codes) for codes in loaded.values()) == 30
 assert loaded == {family: config["events"] for family, config in constants["FAMILIES"].items()}


def test_the_thirty_events_pass_every_rule_holding_only_what_their_table_requires(run):
 result, rules, _ = run
 codes = ", ".join(f"'{ROE}{code}'" for config in _constants()["FAMILIES"].values() for code in config["events"])
 for table in EVENT_FACTS:
  frame = result[table].filter(f"firm_roe_id IN ({codes})")
  assert frame.count() == len(_config(table)["events"]) and _failures(frame, rules[table]) == {}, table


def test_what_the_fact_holds_of_an_event(run):
 result, *_ = run
 order = result["fact_option_order_events"].filter(f"firm_roe_id = '{_roe('c1')}'").first()
 assert (order["cat_reporter_imid"], order["cat_reporter_sk"], order["party_sk"]) == ("ABCD", 71, 7)
 assert (order["date_sk"], order["option_id"], order["cat_order_id"], order["cat_event_code"]) == (20261208, "AAPL  261218C00200000", "ORD1", "MONO")
 assert (order["source_file"], order["source_batch_id"], order["dv2_source_hk"], order["quality_outcome"]) == ("src-file", "batch-1", "C1", "PASS")
 assert order["event_type_sk"] == 1 + list(_constants()["FAMILIES"]["order"]["events"]).index("MONO")
 # The same firm under its other IMID: another reporter, the same party.
 other = result["fact_option_order_events"].filter(f"firm_roe_id = '{_roe('c5')}'").first()
 assert (other["cat_reporter_imid"], other["cat_reporter_sk"], other["party_sk"], other["cat_order_id"]) == ("WXYZ", 72, 7, "ORD3")


def test_a_corrected_record_is_held_once_as_corrected(run):
 result, *_ = run
 rows = result["fact_option_order_events"].filter(f"firm_roe_id = '{_roe('c2')}'").collect()
 assert [(r["action_type"], int(r["price"]), r["venue_sk"]) for r in rows] == [("COR", 2, 602)]


def test_a_record_whose_current_version_is_a_delete_is_not_in_gold(run):
 result, *_ = run
 assert result["fact_option_order_events"].filter(f"firm_roe_id = '{_roe('c3')}'").count() == 0


def test_a_repair_under_another_key_replaces_the_record_in_error(run):
 result, *_ = run
 orders = {(r["cat_reporter_imid"], r["firm_roe_id"]): r["action_type"] for r in result["fact_option_order_events"].collect()}
 # r1 under ABCD drew an error and was repaired as r2: the repair is held, the record in error is not.
 assert ("ABCD", _roe("r1")) not in orders and orders[("ABCD", _roe("r2"))] == "RPR"
 # The same firmROEID under the firm's other IMID is another record, and stays.
 assert orders[("WXYZ", _roe("r1"))] == "NEW"
 # A repair that kept its firmROEID is the same record: one row, as repaired.
 assert orders[("ABCD", _roe("r3"))] == "RPR"
 # A repair whose errorROEID is not in the feedback replaces nothing: both stay.
 assert orders[("ABCD", _roe("r4"))] == "NEW" and orders[("ABCD", _roe("r5"))] == "RPR"


def test_a_repair_removes_the_record_it_replaced_from_another_family(run):
 result, *_ = run
 trades = {r["firm_roe_id"] for r in result["fact_option_trade_events"].collect()}
 fulfillments = {r["firm_roe_id"]: r["action_type"] for r in result["fact_option_fulfillment_events"].collect()}
 # The trade r6 was repaired as the fulfillment r7. The trade fact no longer holds r6; the fulfillment fact holds r7.
 assert _roe("r6") not in trades and fulfillments[_roe("r7")] == "RPR"
 # Its sides went with it: no side row belongs to an event that is not in the fact.
 assert _roe("MOOT") in trades


def test_a_record_replaced_by_a_repair_stays_out_when_the_repair_is_later_deleted(run):
 result, *_ = run
 allocations = {r["firm_roe_id"] for r in result["fact_option_allocation_events"].collect()}
 # r8 was replaced by the repair r9, which was then deleted: neither is held.
 assert allocations == {_roe("MOPA"), _roe("MOAA")}


def test_a_delete_instruction_removes_the_record_it_names(run):
 result, rules, _ = run
 orders = {(r["cat_reporter_imid"], r["firm_roe_id"]) for r in result["fact_option_order_events"].collect()}
 trades = {r["firm_roe_id"] for r in result["fact_option_trade_events"].collect()}
 # Named by its firmROEID, and named by the errorROEID CAT gave it: both are gone, whatever their family.
 assert ("ABCD", _roe("d1")) not in orders and _roe("d2") not in trades
 # A firmROEID used again after its delete: the later record stands.
 assert ("ABCD", _roe("d3")) in orders
 # An instruction from another reporter does not touch this reporter's record of the same firmROEID.
 assert ("ABCD", _roe("c1")) in orders
 instructions = {(r["cat_reporter_imid"], r["firm_roe_id"]): r["instructions"] for r in result["v_option_delete_instructions"].collect()}
 assert instructions[("ABCD", _roe("d1"))] == 2 and instructions[("ABCD", _roe("d2"))] == 1
 assert rules["v_option_delete_instructions"] == {"delete_names_a_record": "firm_roe_id IS NOT NULL"}


def test_a_delete_instruction_that_names_no_record_stops_the_pipeline(run):
 result, rules, _ = run
 # One instruction gives an errorROEID the feedback does not have. It names no record, and the rule
 # the notebook puts on the instructions, which stops the pipeline, is broken by that row alone.
 assert _failures(result["v_option_delete_instructions"], rules["v_option_delete_instructions"]) == {"delete_names_a_record": 1}
 unnamed = result["v_option_delete_instructions"].filter("firm_roe_id IS NULL").collect()
 assert [(r["cat_reporter_imid"], r["instructions"]) for r in unnamed] == [("ABCD", 1)]


def test_every_row_has_a_key_and_no_two_share_one(run):
 result, *_ = run
 for table in GOLD_TABLES:
  key = _tables(GOLD_DDL)[table]["columns"][0][0]
  keys = [r[key] for r in result[table].select(key).collect()]
  assert keys and None not in keys and len(set(keys)) == len(keys), table


def test_the_key_of_an_event_is_the_hash_of_its_date_reporter_and_roe_id(spark, run):
 result, *_ = run
 expected = spark.range(1).select(F.xxhash64(F.concat_ws("\u001f", F.lit("2026-12-08"), F.lit("ABCD"), F.lit(_roe("c1"))))).first()[0]
 assert result["fact_option_order_events"].filter(f"firm_roe_id = '{_roe('c1')}'").first()["option_order_event_sk"] == expected
 # A side's key adds the field its details came in, and its event key is its event's.
 side = result["fact_option_trade_sides"].filter("detail_field = 'buyDetails'").first()
 event = result["fact_option_trade_events"].filter(f"firm_roe_id = '{_roe('MOOT')}'").first()
 assert side["option_trade_event_sk"] == event["option_trade_event_sk"]
 expected = spark.range(1).select(F.xxhash64(F.concat_ws("\u001f", F.lit("2026-12-08"), F.lit("ABCD"), F.lit(_roe("MOOT")), F.lit("buyDetails")))).first()[0]
 assert side["option_trade_side_sk"] == expected


def test_references_resolve_to_the_dimension_row_of_the_event_date(run):
 result, *_ = run
 orders = {r["firm_roe_id"]: r for r in result["fact_option_order_events"].collect()}
 # Every reference Silver resolved; the venue in the version effective on the event date.
 assert [orders[_roe("c1")][k] for k in REFERENCE_KEYS] == [602, 701, 801, 901]
 # A venue whose row stopped being valid before the event date, and an account with no row: the keys
 # are empty and the event is loaded all the same.
 assert [orders[_roe("c5")][k] for k in REFERENCE_KEYS] == [None] * 4
 # An event with no reference at all.
 assert [orders[_roe("MONO")][k] for k in REFERENCE_KEYS] == [None] * 4


def test_instrument_sk_is_empty_on_every_row_and_the_option_is_still_there(run):
 result, *_ = run
 for table in EVENT_FACTS:
  rows = result[table].select("instrument_sk", "option_id").collect()
  assert rows and all(r["instrument_sk"] is None for r in rows), table
  assert all(r["option_id"] == "AAPL  261218C00200000" for r in rows), table
  assert dict(result[table].dtypes)["instrument_sk"] == "bigint"


def test_the_rfq_key_is_set_where_the_order_carries_an_rfq_id(spark, run):
 result, *_ = run
 expected = spark.range(1).select(F.xxhash64(F.lit("RFQ-1"))).first()[0]
 orders = {r["firm_roe_id"]: r["rfq_sk"] for r in result["fact_option_order_events"].collect()}
 assert orders[_roe("c1")] == expected and orders[_roe("MONO")] is None
 for table in EVENT_FACTS[1:]:
  assert "rfq_sk" not in result[table].columns


def test_sides_belong_to_an_event_that_exists(run):
 result, *_ = run
 expected = {"trade": {("MOOT", "buyDetails"), ("MOOT", "sellDetails")},
             "fulfillment": {(code, field) for code in ("MOOF", "MOOFS", "MOFA") for field in ("clientDetails", "firmDetails")}}
 for family in SIDE_NAMES:
  events = {r[f"option_{family}_event_sk"] for r in result[f"fact_option_{family}_events"].collect()}
  sides = result[f"fact_option_{family}_sides"].collect()
  assert {(s["cat_event_code"], s["detail_field"]) for s in sides} == expected[family]
  assert {s[f"option_{family}_event_sk"] for s in sides} <= events
 # Seven fulfillment sides: two for each of the three events, and the one of C7.
 assert result["fact_option_fulfillment_sides"].count() == 7 and result["fact_option_trade_sides"].count() == 2


def test_an_incomplete_record_stops_the_run_and_the_complete_ones_do_not(run):
 result, rules, _ = run
 orders = result["fact_option_order_events"]
 incomplete = f"firm_roe_id IN ('{_roe('c4')}', '{_roe('c6')}')"
 assert _failures(orders.filter(f"NOT ({incomplete})"), rules["fact_option_order_events"]) == {}
 # The new order that came without a department type breaks that rule and no other.
 assert _failures(orders.filter(f"firm_roe_id = '{_roe('c4')}'"), rules["fact_option_order_events"]) == {"dept_type_required": 1}
 # The order supplement that came without its aggregated orders breaks that rule and no other.
 assert _failures(orders.filter(f"firm_roe_id = '{_roe('c6')}'"), rules["fact_option_order_events"]) == {"aggregated_orders_json_required": 1}
 for table in ("fact_option_trade_events", "fact_option_fulfillment_events", "fact_option_allocation_events", "fact_option_trade_sides"):
  assert rules[table] and _failures(result[table], rules[table]) == {}, table
 # The side of the fulfillment supplement that came without its quantity breaks that rule; no other side does.
 assert _failures(result["fact_option_fulfillment_sides"], rules["fact_option_fulfillment_sides"]) == {"quantity_required": 1}
 # These are rules the pipeline fails on, not ones it drops rows for.
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert "expect_all_or_drop" not in source and "dlt.expect_all(" not in source and "expect_or_drop" not in source


# ---------------------------------------------------------------- checks every fact gets (see test_fact_quality_gates.py)

from test_fact_quality_gates import event_date_mismatches  # noqa: E402


@pytest.mark.parametrize("table", EVENT_FACTS)
def test_loaded_event_dates_are_the_dates_of_their_event_timestamps(run, table):
 result, *_ = run
 assert result[table].count() > 0
 assert event_date_mismatches(result[table]).count() == 0
