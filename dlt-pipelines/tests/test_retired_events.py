# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Events a version of the specification retired: kept for history, and refused from the date they are retired.

CAT IM Tech Specs v4.2.0 removed the "Not Immediately Actionable" electronic
RFQ reporting requirements. The release was deployed to production on
7 December 2026 (CAT newsletter of 17 December 2026, p.4; the revision history
of v4.2.0 r4, PDF p.37, had planned 14 December). Eleven events have no table in that version:
five simple-option quote events and six multi-leg quote events. The event
list keeps them with the date, dim_event_type carries it, and the facts that
admit them refuse a record of that or a later Event Date.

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
OPTION_NOTEBOOK = REPO / "dlt-pipelines" / "fact_pipelines" / "dlt_fact_option_order_events.py"
OPTION_GOLD = REPO / "ddl" / "option" / "02_option_gold_delta.sql"
OPTION_WAREHOUSE = REPO / "ddl" / "option" / "06_option_fabric_warehouse.sql"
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


def test_the_option_notebook_retires_the_option_quote_events_of_the_event_list():
 constants = _constants(OPTION_NOTEBOOK)
 listed = [e["message_type"] for e in _events() if e["retired_from"] and e["message_type"].startswith("MO")]
 assert constants["RETIRED_EVENT_CODES"] == listed
 assert constants["RETIRED_FROM"] == RETIRED_FROM
 codes = ",".join(f"'{code}'" for code in listed)
 assert constants["RETIRED_RULE"] == f"cat_event_code NOT IN ({codes}) OR event_date < DATE '{RETIRED_FROM}'"
 # The rule is one the fact is loaded under.
 source = OPTION_NOTEBOOK.read_text(encoding="utf-8")
 loaded_under = source[source.index("@dlt.expect_all_or_fail", source.index("RETIRED_RULE =")):source.index('name="fact_option_order_events"')]
 assert '"quote_events_retired": RETIRED_RULE' in loaded_under
 # The codes are still routed to the fact: history loads.
 assert set(listed) <= set(constants["ORDER_EVENT_CODES"])


def test_the_option_fact_has_the_rule_in_both_dialects_that_enforce_checks():
 rule = _constants(OPTION_NOTEBOOK)["RETIRED_RULE"]
 delta = " ".join(OPTION_GOLD.read_text(encoding="utf-8").split())
 assert delta.count(f"CONSTRAINT chk_fact_option_event_retired CHECK ( {rule} )") == 1
 warehouse = " ".join(OPTION_WAREHOUSE.read_text(encoding="utf-8").split())
 tsql = rule.replace(f"DATE '{RETIRED_FROM}'", f"CAST('{RETIRED_FROM}' AS DATE)")
 assert warehouse.count(f"CONSTRAINT chk_fact_oe_retired CHECK ( {tsql})") == 1
 # The codes stay in the list of codes the fact admits, in both.
 for text in (delta, warehouse):
  assert re.search(r"cat_event_code IN \([^)]*'MONQ','MORQ','MOQR','MOQC','MOQM'", text)


@pytest.mark.parametrize("code", ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"])
def test_a_retired_option_event_is_refused_from_the_date_and_history_still_loads(spark, code):
 rule = _constants(OPTION_NOTEBOOK)["RETIRED_RULE"]
 def ok(event, date):
  return spark.sql(f"SELECT '{event}' AS cat_event_code, DATE '{date}' AS event_date").selectExpr(f"({rule}) AS ok").first()["ok"]
 assert ok(code, "2026-12-06") is True
 assert ok(code, "2026-03-06") is True
 assert ok(code, RETIRED_FROM) is False
 assert ok(code, "2027-02-01") is False
 # An option event v4.2.0 still defines is taken on any date.
 assert ok("MONO", RETIRED_FROM) is True and ok("MOOE", "2027-02-01") is True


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
