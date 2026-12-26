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

"""The multi-leg pipeline against the Gold DDL: same columns and rules, and a run on a small Silver scenario."""
from __future__ import annotations

import ast
import pathlib
import re
import sys
import types
import uuid

import pytest
from pyspark.sql import SparkSession, functions as F

REPO = pathlib.Path(__file__).resolve().parents[2]
NOTEBOOK = REPO / "dlt-pipelines" / "fact_pipelines" / "dlt_fact_multileg_events.py"
GOLD_DDL = REPO / "ddl" / "multileg" / "02_multileg_gold_delta.sql"
SILVER_DDL = REPO / "ddl" / "multileg" / "01_multileg_silver_delta.sql"
DIM_DDL = REPO / "ddl" / "gold" / "01_dim_tables.sql"
OPERATIONAL_DDL = REPO / "ddl" / "gold" / "03_operational_tables.sql"
CORE_LINKS_DDL = REPO / "ddl" / "dv2" / "dv2_links.sql"
REQUIREMENTS = REPO / "primary-sources" / "cat_im_multileg_field_requirements.csv"

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

GOLD_TABLES = ["dim_rfq", "fact_multileg_order_events", "fact_multileg_order_legs",
               "fact_multileg_quote_events", "fact_multileg_quote_legs"]


# ---------------------------------------------------------------- reading the DDL

def _tables(path: pathlib.Path) -> dict[str, tuple[list[tuple[str, str]], str]]:
 """{table: ([(column, type)], body)} for one DDL file, columns in declared order."""
 out = {}
 for name, body, *_ in find_create_tables(path.read_text(encoding="utf-8")):
  columns = []
  for part in re.split(r",\s*\n", re.sub(r"--[^\n]*", "", body)):
   m = re.match(r"\s*(\w+)\s+([A-Za-z]+(?:\s*\([^)]*\))?)", part)
   if m and m.group(1).upper() not in ("CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "REFERENCES"):
    columns.append((m.group(1), m.group(2)))
  out[name.split(".")[-1]] = (columns, body)
 return out


def _notebook_constants() -> dict:
 """The module-level lists and dicts of the notebook, read without running it."""
 found = {}
 for node in ast.parse(NOTEBOOK.read_text(encoding="utf-8")).body:
  if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
   try:
    found[node.targets[0].id] = ast.literal_eval(node.value)
   except ValueError:
    pass
 return found


# ---------------------------------------------------------------- the notebook and the DDL agree

@pytest.mark.parametrize("table", GOLD_TABLES)
def test_notebook_writes_the_ddl_columns_in_the_ddl_order(table):
 declared = [c for c, _ in _tables(GOLD_DDL)[table][0]]
 assert _notebook_constants()[table.upper() + "_COLUMNS"] == declared


@pytest.mark.parametrize("table,constant", [
 ("fact_multileg_order_events", "ORDER_REQUIRED"),
 ("fact_multileg_quote_events", "QUOTE_REQUIRED"),
])
def test_notebook_rules_are_the_ddl_check_constraints(table, constant):
 body = _tables(GOLD_DDL)[table][1]
 checks = dict(re.findall(r"CONSTRAINT\s+chk_fact_\w+?_req_(\w+)\s+CHECK\s*\((.*?)\)(?=,?\s*\n)", body))
 rules = {name[: -len("_required")]: rule for name, rule in _notebook_constants()[constant].items()}
 assert rules == checks and len(rules) > 10


def test_event_codes_are_the_two_families_of_the_requirements_file():
 # The 19 events of the pinned version, and the six quote events it retired, as they last were.
 sys.path.insert(0, str(REPO / "guardrails"))
 import validate_field_requirements as requirements
 rows = requirements.model_rows(requirements.read_csv(REQUIREMENTS), requirements.read_superseded())
 events = list(dict.fromkeys(r["event_code"] for r in rows))
 assert {r["event_code"] for r in rows if r.get("event_retired")} == set(_notebook_constants()["QUOTE_EVENT_CODES"])
 top = [r for r in rows if ".n." not in r["seq"]]
 quote = [e for e in events if any(r["event_code"] == e and r["field_name"] == "quoteID" for r in top)]
 with_legs = [e for e in events if e not in quote and any(r["event_code"] == e and r["field_name"] == "legDetails" for r in top)]
 constants = _notebook_constants()
 assert constants["QUOTE_EVENT_CODES"] == quote and len(quote) == 6
 assert constants["ORDER_EVENT_CODES"] == [e for e in events if e not in quote] and len(constants["ORDER_EVENT_CODES"]) == 19
 assert constants["ORDER_EVENT_CODES_WITH_LEGS"] == with_legs


def test_satellite_columns_the_notebook_reads_exist_in_silver():
 silver = _tables(SILVER_DDL)
 constants = _notebook_constants()
 order_sat = {c for c, _ in silver["sat_multileg_event_state"][0]}
 quote_sat = {c for c, _ in silver["sat_multileg_quote_event_state"][0]}
 assert set(constants["ORDER_CAT_COLUMNS"]) <= order_sat, set(constants["ORDER_CAT_COLUMNS"]) - order_sat
 assert set(constants["QUOTE_CAT_COLUMNS"]) <= quote_sat, set(constants["QUOTE_CAT_COLUMNS"]) - quote_sat


# ---------------------------------------------------------------- a run on a small scenario

@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-multileg-pipeline").getOrCreate()
)


def _literal(spark_type: str, text: str = "x") -> str:
 t = spark_type.upper()
 if t.startswith("STRING"):
  return f"'{text}'"
 if t.startswith("BOOLEAN"):
  return "true"
 if t.startswith("TIMESTAMP"):
  return "TIMESTAMP'2026-03-06 10:00:00'"
 if t.startswith("DATE"):
  return "DATE'2026-03-06'"
 return "1"


def _create(spark, database, tables, only=None):
 for name, (columns, _) in tables.items():
  if only and name not in only:
   continue
  spark.sql(f"CREATE TABLE {database}.{name} (" + ", ".join(f"{c} {t}" for c, t in columns) + ") USING parquet")


def _insert(spark, database, table, types, **values):
 names = list(values)
 rendered = [v if isinstance(v, str) and v.startswith(("TIMESTAMP'", "DATE'", "'")) or v in ("true", "false", "NULL") or isinstance(v, int)
             else _literal(types[n], v) for n, v in values.items()]
 spark.sql(f"INSERT INTO {database}.{table} ({', '.join(names)}) VALUES ({', '.join(str(r) for r in rendered)})")


@pytest.fixture(scope="module")
def run(spark):
 """Loads the notebook over a small Silver scenario and returns its tables and rules."""
 suffix = uuid.uuid4().hex[:8]
 silver_db, gold_db = f"ml_silver_{suffix}", f"ml_gold_{suffix}"
 spark.sql(f"CREATE DATABASE {silver_db}")
 spark.sql(f"CREATE DATABASE {gold_db}")
 silver, dims = _tables(SILVER_DDL), _tables(DIM_DDL)
 _create(spark, silver_db, silver)
 _create(spark, gold_db, dims, only={"dim_party", "dim_cat_reporter", "dim_event_type", "dim_venue", "dim_instrument"})
 # The notebook reads CAT's error feedback and the delete instructions since 2026-12-26. This scenario has neither:
 # both tables are empty, and every record below comes out as it did before. test_multileg_repairs.py has the cases.
 _create(spark, gold_db, _tables(OPERATIONAL_DDL), only={"cat_feedback_error"})
 _create(spark, silver_db, _tables(CORE_LINKS_DDL), only={"link_cat_delete_instruction"})
 st = {t: dict(c) for t, (c, _) in silver.items()}
 dt = {t: dict(c) for t, (c, _) in dims.items()}
 constants = _notebook_constants()
 T = "TIMESTAMP'2026-03-06 10:00:00'"

 # Gold dimensions: one reporting firm, the event types, two instruments.
 # The firm P7 reports under two IMIDs. The events below use one of them, ABCD.
 _insert(spark, gold_db, "dim_party", dt["dim_party"], dim_party_sk=7, party_id_bk="P7",
         effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")
 for sk, imid in ((71, "ABCD"), (72, "WXYZ")):
  _insert(spark, gold_db, "dim_cat_reporter", dt["dim_cat_reporter"], dim_cat_reporter_sk=sk, cat_reporter_imid=imid, party_id_bk="P7",
          effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")
 for sk, code in enumerate(["MLNO", "MLOC", "MLNQ"], start=1):
  _insert(spark, gold_db, "dim_event_type", dt["dim_event_type"], dim_event_type_sk=sk, cat_event_code=code)
 for sk, hk in ((11, "IHK1"), (12, "IHK2")):
  _insert(spark, gold_db, "dim_instrument", dt["dim_instrument"], dim_instrument_sk=sk, dv2_source_hk=hk,
          effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")

 # Silver: one RFQ, two orders, one quote.
 _insert(spark, silver_db, "hub_rfq", st["hub_rfq"], rfq_hk="RHK1", rfq_bk="RFQ-1", load_dts=T, record_source="t", dv2_source_hk="s")
 for hk, order_id in (("OHK1", "ORD1"), ("OHK2", "ORD2")):
  _insert(spark, silver_db, "hub_multileg_order", st["hub_multileg_order"], multileg_order_hk=hk, multileg_order_bk_orderID=order_id,
          multileg_order_bk_keyDate="DATE'2026-03-06'", multileg_order_bk_imid="ABCD", load_dts=T, record_source="t", dv2_source_hk="s")

 def required_for(code, rules):
  return [name[: -len("_required")] for name, rule in rules.items() if f"'{code}'" in rule.split(" OR ")[0]]

 def order_event(hk, order_hk, roe, code, action="NEW", leave_out=(), **extra):
  _insert(spark, silver_db, "link_multileg_event", st["link_multileg_event"], multileg_event_hk=hk, multileg_order_hk=order_hk,
          firm_roe_id=roe, event_code=code, event_timestamp=T, event_type_hk="e", load_dts=T, record_source="src-file", dv2_source_hk="batch-1")
  values = {c: "x" for c in required_for(code, constants["ORDER_REQUIRED"]) if c not in leave_out}
  values.update(extra)
  _insert(spark, silver_db, "sat_multileg_event_state", st["sat_multileg_event_state"], multileg_event_hk=hk, load_dts=T,
          hash_diff="h", record_source="t", action_type=action, **values)

 order_event("EHK1", "OHK1", "20260306_1", "MLNO", rfq_id="RFQ-1")           # a new order answering the RFQ
 order_event("EHK2", "OHK1", "20260306_2", "MLOC")                            # its cancel: no RFQID, no legs
 order_event("EHK3", "OHK2", "20260306_3", "MLNO", action="DEL")              # a deleted record
 order_event("EHK4", "OHK2", "20260306_4", "MLNO", leave_out=("dept_type",))  # a new order missing a required field
 for n, (leg_hk, instrument_hk, side) in enumerate((("LHK1", "IHK1", "B"), ("LHK2", "IHK2", "SL")), start=1):
  _insert(spark, silver_db, "hub_multileg_leg", st["hub_multileg_leg"], multileg_leg_hk=leg_hk, multileg_order_hk="OHK1", leg_seq=n,
          load_dts=T, record_source="t", dv2_source_hk="s")
  _insert(spark, silver_db, "link_multileg_order_leg", st["link_multileg_order_leg"], multileg_order_leg_hk=f"OL{n}", multileg_order_hk="OHK1",
          multileg_leg_hk=leg_hk, instrument_hk=instrument_hk, leg_side=side, leg_ratio=1, load_dts=T, record_source="t", dv2_source_hk="s")
  _insert(spark, silver_db, "sat_multileg_leg_state", st["sat_multileg_leg_state"], multileg_leg_hk=leg_hk, load_dts=T, hash_diff="h",
          record_source="t", leg_ref_id=f"L{n}", leg_quantity=10)

 _insert(spark, silver_db, "hub_multileg_quote", st["hub_multileg_quote"], multileg_quote_hk="QHK1", multileg_quote_bk_quoteID="Q1",
         multileg_quote_bk_keyDate="DATE'2026-03-06'", multileg_quote_bk_imid="ABCD", multileg_quote_bk_rfqID="RFQ-1",
         load_dts=T, record_source="t", dv2_source_hk="s")
 _insert(spark, silver_db, "link_multileg_quote_event", st["link_multileg_quote_event"], multileg_quote_event_hk="QEHK1", multileg_quote_hk="QHK1",
         firm_roe_id="20260306_9", event_code="MLNQ", event_timestamp=T, event_date="DATE'2026-03-06'", load_dts=T,
         record_source="src-file", dv2_source_hk="batch-1")
 quote_values = {c: "x" for c in required_for("MLNQ", constants["QUOTE_REQUIRED"])}
 quote_values["rfq_id"] = "RFQ-1"
 _insert(spark, silver_db, "sat_multileg_quote_event_state", st["sat_multileg_quote_event_state"], multileg_quote_event_hk="QEHK1", load_dts=T,
         hash_diff="h", record_source="t", action_type="NEW", **quote_values)
 for n, side in enumerate(("B", "SL"), start=1):
  _insert(spark, silver_db, "sat_multileg_quote_leg", st["sat_multileg_quote_leg"], multileg_quote_event_hk="QEHK1", leg_seq=n, load_dts=T,
          hash_diff="h", record_source="t", leg_side=side, leg_ratio_quantity=1)

 # The notebook, with a stand-in for dlt that records each dataset and its rules.
 datasets, rules, cache = {}, {}, {}
 pending = []
 dlt = types.ModuleType("dlt")

 def dataset(**options):
  def wrap(function):
   datasets[options["name"]] = function
   rules[options["name"]] = dict(pending[-1]) if pending else {}
   pending.clear()
   return function
  return wrap

 def expectations(expected):
  def wrap(function):
   # Applied after @dlt.table, so attach the rules to the dataset just declared.
   name = next(n for n, f in datasets.items() if f is function)
   rules[name] = dict(expected)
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
  result = {name: read(name) for name in GOLD_TABLES}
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
 assert result[table].columns == [c for c, _ in _tables(GOLD_DDL)[table][0]]


def test_a_deleted_record_is_not_in_gold(run):
 result, _ = run
 rows = {r["firm_roe_id"]: r["cat_event_code"] for r in result["fact_multileg_order_events"].collect()}
 assert rows == {"20260306_1": "MLNO", "20260306_2": "MLOC", "20260306_4": "MLNO"}


def test_every_row_has_a_key_and_no_two_share_one(run):
 result, _ = run
 for table, key in (("dim_rfq", "dim_rfq_sk"), ("fact_multileg_order_events", "multileg_order_event_sk"),
                    ("fact_multileg_order_legs", "multileg_order_leg_sk"), ("fact_multileg_quote_events", "multileg_quote_event_sk"),
                    ("fact_multileg_quote_legs", "multileg_quote_leg_sk")):
  keys = [r[key] for r in result[table].select(key).collect()]
  assert keys and None not in keys and len(set(keys)) == len(keys), table


def test_dimensions_and_keys_of_the_order_fact(run):
 result, _ = run
 row = result["fact_multileg_order_events"].filter("firm_roe_id = '20260306_1'").first()
 assert (row["party_sk"], row["cat_reporter_sk"], row["event_type_sk"], row["date_sk"]) == (7, 71, 1, 20260306)
 assert (row["cat_reporter_imid"], row["cat_order_id"], row["action_type"]) == ("ABCD", "ORD1", "NEW")
 assert (row["source_file"], row["dv2_source_hk"]) == ("src-file", "EHK1")


def test_legs_point_at_an_event_that_exists_and_only_events_with_legs_have_them(run):
 result, _ = run
 events = {r["multileg_order_event_sk"]: r["cat_event_code"] for r in result["fact_multileg_order_events"].collect()}
 legs = result["fact_multileg_order_legs"].collect()
 assert len(legs) == 2 and {l["leg_seq"] for l in legs} == {1, 2}
 # The two legs belong to the new order; its cancel event carries no legs.
 assert {events[l["multileg_order_event_sk"]] for l in legs} == {"MLNO"}
 assert {l["instrument_sk"] for l in legs} == {11, 12} and {l["leg_ref_id"] for l in legs} == {"L1", "L2"}
 quote_events = {r["multileg_quote_event_sk"] for r in result["fact_multileg_quote_events"].collect()}
 quote_legs = result["fact_multileg_quote_legs"].collect()
 assert len(quote_legs) == 2 and {l["multileg_quote_event_sk"] for l in quote_legs} == quote_events


def test_the_rfq_links_the_quote_and_the_order(run):
 result, _ = run
 rfq = result["dim_rfq"].first()
 assert rfq["rfq_id"] == "RFQ-1"
 quote = result["fact_multileg_quote_events"].first()
 orders = {r["firm_roe_id"]: r["rfq_sk"] for r in result["fact_multileg_order_events"].collect()}
 assert quote["rfq_sk"] == rfq["dim_rfq_sk"] == orders["20260306_1"]
 # The cancel event of the same order carries no RFQID; the order without one has none.
 assert orders["20260306_2"] is None and orders["20260306_4"] is None


def test_rules_pass_complete_rows_and_stop_the_incomplete_one(run):
 result, rules = run
 orders = result["fact_multileg_order_events"]
 complete = orders.filter("firm_roe_id IN ('20260306_1', '20260306_2')")
 assert _failures(complete, rules["fact_multileg_order_events"]) == {}
 # The new order that came without a department type breaks that rule and no other.
 assert _failures(orders.filter("firm_roe_id = '20260306_4'"), rules["fact_multileg_order_events"]) == {"dept_type_required": 1}
 assert _failures(result["fact_multileg_quote_events"], rules["fact_multileg_quote_events"]) == {}
 for table in ("dim_rfq", "fact_multileg_order_legs", "fact_multileg_quote_legs"):
  assert rules[table] and _failures(result[table], rules[table]) == {}, table


def test_reporting_firm_is_found_through_the_reporter_dimension():
 # A firm reports under several IMIDs (CAT IM 2.4.1), so the party dimension cannot say which IMID an event used.
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert 'spark.table(f"{GOLD_DB}.dim_cat_reporter")' in source
 assert re.search(r"\bcat_imid\b", source) is None, "the pipeline still reads dim_party.cat_imid"



# ---------------------------------------------------------------- the quote events are retired from 2026-12-07

QUOTE_FACT = "fact_multileg_quote_events"
RETIRED_FROM = "2026-12-07"   # deployed to Production on 12/7/2026 (CAT newsletter of 2026-12-17, p.4); the spec's p.37 had planned December 14


def test_the_retirement_rule_is_the_ddl_check_in_every_dialect_that_enforces_checks():
 constants = _notebook_constants()
 assert constants["QUOTE_EVENTS_RETIRED_FROM"] == RETIRED_FROM
 assert constants["QUOTE_RETIRED"] == {"quote_events_retired": f"event_date < DATE '{RETIRED_FROM}'"}
 rule = constants["QUOTE_RETIRED"]["quote_events_retired"]
 for name in ("02_multileg_gold_delta.sql", "05_multileg_gold_fabric_lakehouse.sql"):
  text = (REPO / "ddl" / "multileg" / name).read_text(encoding="utf-8")
  assert text.count(f"CONSTRAINT chk_fact_mlqe_retired CHECK ({rule})") == 1, name
 warehouse = (REPO / "ddl" / "multileg" / "04_multileg_fabric_warehouse.sql").read_text(encoding="utf-8")
 assert warehouse.count(f"CONSTRAINT chk_fact_mlqe_retired CHECK (event_date < CAST('{RETIRED_FROM}' AS DATE))") == 1
 # The rule is on the quote fact and not on the order fact, whose 19 events v4.2.0 still defines.
 body = _tables(GOLD_DDL)["fact_multileg_order_events"][1]
 assert RETIRED_FROM not in body


def test_the_quote_fact_is_loaded_under_the_retirement_rule(run):
 _, rules = run
 assert rules[QUOTE_FACT]["quote_events_retired"] == f"event_date < DATE '{RETIRED_FROM}'"
 assert "quote_events_retired" not in rules["fact_multileg_order_events"]


def test_a_quote_event_is_refused_from_the_date_and_history_still_loads(run):
 result, rules = run
 history = result[QUOTE_FACT]
 # The quote of 2026-03-06 was reported while the event existed: it loads, and breaks no rule.
 assert [r["cat_event_code"] for r in history.collect()] == ["MLNQ"]
 assert _failures(history, rules[QUOTE_FACT]) == {}
 def on(date):
  return history.withColumn("event_date", F.expr(f"DATE '{date}'"))
 assert _failures(on("2026-12-06"), rules[QUOTE_FACT]) == {}
 # The same record with the first Event Date the event is retired on, or a later one, is refused.
 assert _failures(on(RETIRED_FROM), rules[QUOTE_FACT]) == {"quote_events_retired": 1}
 assert _failures(on("2027-01-04"), rules[QUOTE_FACT]) == {"quote_events_retired": 1}
