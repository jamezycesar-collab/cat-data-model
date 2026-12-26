# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Events a version of the specification retired: kept for history, and refused from the date they are retired.

CAT IM Tech Specs v4.2.0 removed the "Not Immediately Actionable" electronic
RFQ reporting requirements. The release was deployed to production on
7 December 2026 (CAT newsletter of 17 December 2026, p.4; the revision history
of v4.2.0 r4, PDF p.37, had planned 14 December). Eleven events have no table in that version:
five simple-option quote events and six multi-leg quote events. The event
list keeps them with the date and dim_event_type carries it. The multi-leg
quote fact admits its six and refuses a record of that or a later Event Date.
The option order fact admitted the five option quote events until 2026-12-26;
rebuilt for the option order events, it admits none of them, and neither
does the option notebook, dlt_fact_option_events.py: a retired code is in no
family, and the rule each option fact is loaded under stops the pipeline on
one, whatever the Event Date.

The multi-leg quote fact is tested in test_multileg_pipeline.py and the
retired equity quote fields in test_equity_gold.py.
"""
from __future__ import annotations

import ast
import csv
import datetime
import pathlib
import re

import pytest
from pyspark.sql import SparkSession

REPO = pathlib.Path(__file__).resolve().parents[2]
EVENT_LIST = REPO / "primary-sources" / "cat_im_event_types.csv"
OPTION_NOTEBOOK = REPO / "dlt-pipelines" / "fact_pipelines" / "dlt_fact_option_events.py"
OPTION_DDL = [REPO / "ddl" / "option" / name for name in (
 "02_option_gold_delta.sql", "04_option_gold_hive.sql", "05_option_silver_fabric_lakehouse.sql", "06_option_fabric_warehouse.sql")]
UNCOVERED = REPO / "guardrails" / "known_uncovered_events.csv"
DIM_EVENT_TYPE_NOTEBOOK = REPO / "dlt-pipelines" / "dim_pipelines" / "dlt_dim_event_type.py"
RETIRED_FROM = "2026-12-07"


def _events() -> list[dict]:
 with EVENT_LIST.open(newline="", encoding="utf-8") as handle:
  return list(csv.DictReader(handle))


def _constants(path) -> dict:
 """The module-level literals of a notebook, read without running it."""
 found = {}
 for node in ast.parse(path.read_text(encoding="utf-8")).body:
  if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
   try:
    found[node.targets[0].id] = ast.literal_eval(node.value)
   except ValueError:
    pass
 return found


@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return SparkSession.builder.appName("retired-events").getOrCreate()


def test_the_event_list_keeps_the_eleven_retired_events_with_their_date():
 events = _events()
 retired = {e["message_type"]: e["retired_from"] for e in events if e["retired_from"]}
 assert len(events) == 99 and len(retired) == 11
 assert set(retired.values()) == {RETIRED_FROM}
 assert sorted(retired) == ["MLNQ", "MLQC", "MLQM", "MLQR", "MLQS", "MLRQ", "MONQ", "MOQC", "MOQM", "MOQR", "MORQ"]


def test_the_option_notebook_takes_no_retired_option_quote_event():
 constants = _constants(OPTION_NOTEBOOK)
 listed = [e["message_type"] for e in _events() if e["retired_from"] and e["message_type"].startswith("MO")]
 assert listed == ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"]
 families = constants["FAMILIES"]
 admitted = [code for config in families.values() for code in config["events"]]
 # The notebook's events are the 30 option events the event list still has, and none it retired.
 current = [e["message_type"] for e in _events() if not e["retired_from"] and e["message_type"].startswith("MO")]
 assert sorted(admitted) == sorted(current) and len(admitted) == 30
 assert not set(listed) & set(admitted)
 source = OPTION_NOTEBOOK.read_text(encoding="utf-8")
 assert not [code for code in listed if f"'{code}'" in source]
 # The notebook that routed them, and carried a rule dated 2026-12-07 for them, is gone with the table it wrote.
 assert not (OPTION_NOTEBOOK.parent / "dlt_fact_option_order_events.py").exists()
 assert "RETIRED_RULE" not in constants and "RETIRED_EVENT_CODES" not in constants


def test_no_option_fact_admits_a_retired_option_quote_event_in_any_dialect():
 listed = [e["message_type"] for e in _events() if e["retired_from"] and e["message_type"].startswith("MO")]
 assert len(listed) == 5
 for path in OPTION_DDL:
  text = path.read_text(encoding="utf-8")
  gold = text[text.index("gold.fact_option_order_events ("):]
  assert not [code for code in listed if re.search(rf"\b{code}\b", gold)], path.name
  # The rule that refused them from the date went with the codes: a code no fact admits needs no date.
  assert "chk_fact_option_event_retired" not in text and "chk_fact_oe_retired" not in text, path.name
  # The fact still admits the 24 option order events.
  # (Hive lists the codes in a column comment, not in a CHECK.)
  admitted = re.findall(r"\b(MO[A-Z]{2,3})\b", gold[:gold.index("fact_option_trade_events")])
  assert {"MONO", "MOOE"} <= set(admitted) and len(set(admitted)) == 24, path.name


def test_the_retired_option_quote_events_are_recorded_without_a_target_table():
 with UNCOVERED.open(newline="", encoding="utf-8") as handle:
  rows = list(csv.DictReader(handle))
 assert [r["message_type"] for r in rows] == ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"]
 assert all(r["target_gold_table"] == "" for r in rows)
 assert all(f"from {RETIRED_FROM}" in r["reason"] and "No Gold table is its target" in r["reason"] for r in rows)


@pytest.mark.parametrize("code", ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"])
def test_every_option_fact_refuses_a_retired_event_on_any_date(spark, code):
 # The rule each option fact is loaded under, as the notebook builds it from its events.
 families = _constants(OPTION_NOTEBOOK)["FAMILIES"]
 source = OPTION_NOTEBOOK.read_text(encoding="utf-8")
 assert 'rules["event_code_valid"] = "cat_event_code IN (" + ", ".join(repr(c) for c in config["events"]) + ")"' in source
 for family, config in families.items():
  rule = "cat_event_code IN (" + ", ".join(repr(c) for c in config["events"]) + ")"
  def ok(event, date):
   return spark.sql(f"SELECT '{event}' AS cat_event_code, DATE '{date}' AS event_date").selectExpr(f"({rule}) AS ok").first()["ok"]
  # Before the date and after it alike: the fact holds the events of the pinned version only.
  assert ok(code, "2026-12-06") is False and ok(code, RETIRED_FROM) is False and ok(code, "2027-02-01") is False, family
  # An event of the family is taken on any date.
  assert ok(config["events"][0], RETIRED_FROM) is True and ok(config["events"][-1], "2026-03-06") is True, family


def test_dim_event_type_seeds_every_event_and_marks_the_retired_ones():
 source = DIM_EVENT_TYPE_NOTEBOOK.read_text(encoding="utf-8")
 wanted = {"CAT_SPEC_VERSION", "PREVIOUS_SPEC_VERSION", "ACTIVE_EVENT_COUNT", "RETIRED_EVENT_COUNT", "SOURCE_CSV",
           "CAT_IM_FILE_KIND", "_category_to_flags", "_csv_to_rows"}
 namespace = {"Path": pathlib.Path, "csv": csv, "date": datetime.date, "__file__": str(DIM_EVENT_TYPE_NOTEBOOK)}
 for node in ast.parse(source).body:
  name = node.name if isinstance(node, ast.FunctionDef) else getattr(getattr(node, "targets", [None])[0], "id", None)
  if name in wanted:
   exec(ast.get_source_segment(source, node), namespace)
   wanted.discard(name)
 assert not wanted, f"dlt_dim_event_type.py no longer defines {sorted(wanted)}"
 fields = re.findall(r'StructField\("(\w+)"', source)
 rows = [dict(zip(fields, row)) for row in namespace["_csv_to_rows"]()]
 assert len(rows) == 99 and all(len(row) == len(fields) for row in rows)
 retired = [row for row in rows if row["retired_from"] is not None]
 assert len(retired) == 11 and len(rows) - len(retired) == 88
 assert {row["retired_from"] for row in retired} == {datetime.date(2026, 12, 7)}
 # A retired event is not reportable, and is recorded against the version that last defined it.
 assert all(row["is_reportable"] is False and row["source_spec_version"] == "v4.1.0r15" for row in retired)
 assert all(row["is_reportable"] is True and row["source_spec_version"] == "v4.2.0r4"
            for row in rows if row["retired_from"] is None)
 # The surrogate keys of the events that remain did not move: the list keeps its order and its 99 rows.
 assert [row["dim_event_type_sk"] for row in rows] == list(range(1, 100))
