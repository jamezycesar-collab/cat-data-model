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

"""The equity Gold DDL against the specification extract and the equity Silver DDL: columns, required fields and per-event rules."""
from __future__ import annotations

import csv
import pathlib
import re
import sys

import pytest
from pyspark.sql import SparkSession

REPO = pathlib.Path(__file__).resolve().parents[2]
GOLD = REPO / "ddl" / "equity" / "02_equity_gold_delta.sql"
SILVER = REPO / "ddl" / "equity" / "01_equity_silver_delta.sql"
DIALECTS = [REPO / "ddl" / "equity" / name for name in (
 "02_equity_gold_delta.sql", "04_equity_gold_hive.sql", "05_equity_gold_fabric_lakehouse.sql", "06_equity_gold_fabric_warehouse.sql")]
REQUIREMENTS = REPO / "primary-sources" / "cat_im_equity_field_requirements.csv"
SUPERSEDED = REPO / "primary-sources" / "cat_im_field_requirements_superseded.csv"
RETIRED_FROM = "2026-12-07"   # deployed to Production on 12/7/2026 (CAT newsletter of 2026-12-17, p.4); the spec's p.37 had planned December 14
DIM_DDL = REPO / "ddl" / "gold" / "01_dim_tables.sql"
MULTILEG_GOLD = REPO / "ddl" / "multileg" / "02_multileg_gold_delta.sql"

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

FAMILIES = {
 "order": ("orderID", "cat_order_id", "orderKeyDate", "order_key_date"),
 "quote": ("quoteID", "quote_id", "quoteKeyDate", "quote_key_date"),
 "trade": ("tradeID", "trade_id", "tradeKeyDate", "trade_key_date"),
 "fulfillment": ("fulfillmentID", "fulfillment_id", "fillKeyDate", "fill_key_date"),
 "allocation": ("allocationID", "allocation_id", "allocationKeyDate", "allocation_key_date"),
}
SIDES = {"trade": ("buyDetails", "sellDetails"), "fulfillment": ("clientDetails", "firmDetails")}
KEYLESS = {"retiredFieldPosition", "reservedForFutureUse"}
SIDE_PARENTS = {"buyDetails", "sellDetails", "clientDetails", "firmDetails"}
import validate_field_requirements  # noqa: E402

SIDE_DETAILS_BY_REFERENCE = validate_field_requirements.EQUITY_SIDE_DETAILS_BY_REFERENCE
TABLES = [f"fact_equity_{f}_events" for f in FAMILIES] + [f"fact_equity_{f}_sides" for f in SIDES]


def _tables(path: pathlib.Path) -> dict[str, dict]:
 """{table: {"columns": [(name, type, not_null, comment)], "checks": {name: expression}}} for a Delta-syntax file."""
 text = path.read_text(encoding="utf-8")
 out = {}
 for name, body, *_ in find_create_tables(text):
  columns = []
  for line in body.splitlines():
   m = re.match(r"\s*(\w+)\s+([A-Z]+(?:\s*\([^)]*\))?)(\s+NOT NULL)?,?\s*(?:--\s*(.*))?$", line)
   if m and m.group(1).upper() not in ("CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "REFERENCES"):
    columns.append((m.group(1), m.group(2), bool(m.group(3)), m.group(4) or ""))
  checks = {}
  for m in re.finditer(r"CONSTRAINT (\w+) CHECK \(", body):
   depth, i = 1, m.end()
   while depth:
    depth += {"(": 1, ")": -1}.get(body[i], 0)
    i += 1
   checks[m.group(1)] = " ".join(body[m.end():i - 1].split())
  out[name.split(".")[-1]] = {"columns": columns, "checks": checks, "body": body}
 return out


@pytest.fixture(scope="module")
def gold():
 return _tables(GOLD)


def _superseded() -> list[dict]:
 """What the pinned version retired or changed, read from the file itself (not through the generator's reader)."""
 with SUPERSEDED.open(newline="", encoding="utf-8") as handle:
  return list(csv.DictReader(handle))


def _whatever_the_date(row) -> str:
 """The Include Key that holds for a record of any Event Date.

 A field the pinned version retired, or made Required, is Required only for
 some dates, so it is not Required whatever the date: those rules carry a
 date and are tested apart (section 7).
 """
 if row.get("retired_from") or row.get("changed_from"):
  return "C"
 return row["include_key"]


@pytest.fixture(scope="module")
def silver():
 return _tables(SILVER)


@pytest.fixture(scope="module")
def spec():
 """({family: [events]}, {family: {field: {event: key}}} for event tables, the same for side-detail sub-tables)."""
 # The pinned version's rows and what it superseded: a field it retired keeps its name, for history.
 rows = validate_field_requirements.model_rows(validate_field_requirements.read_csv(REQUIREMENTS), _superseded())
 top = {}
 for row in rows:
  if row["seq"].isdigit():
   top.setdefault(row["event_code"], {})[row["field_name"]] = _whatever_the_date(row)
 family_of = {code: next(f for f, (identifier, _c, key_date, _k) in FAMILIES.items() if fields.get(identifier) == "R" and fields.get(key_date) == "R")
              for code, fields in top.items()}
 events = {f: [c for c in top if family_of[c] == f] for f in FAMILIES}
 carried, in_sides = {f: {} for f in FAMILIES}, {f: {} for f in FAMILIES}
 for row in rows:
  if row["field_name"] in KEYLESS:
   continue
  family = family_of[row["event_code"]]
  if row["seq"].isdigit():
   carried[family].setdefault(row["field_name"], {})[row["event_code"]] = _whatever_the_date(row)
  elif row["seq"].startswith("<seq>"):
   in_sides[family].setdefault(row["field_name"], {})[row["event_code"]] = row["include_key"]
 # An event whose side-detail fields refer to another event's sub-table takes that sub-table's rows.
 for event, source in SIDE_DETAILS_BY_REFERENCE.items():
  for fields in in_sides[family_of[event]].values():
   if source in fields:
    fields[event] = fields[source]
 return events, carried, in_sides


def _cat(table) -> dict[str, tuple[str, str, bool]]:
 """{CAT field: (column, type, not null)} from the "CAT <field>" comments."""
 return {comment.split()[1].rstrip(",.:"): (name, data_type, not_null)
         for name, data_type, not_null, comment in table["columns"] if comment.startswith("CAT ")}


def _event_codes(table) -> list[str]:
 return re.findall(r"'(ME[A-Z]+)'", next(e for n, e in table["checks"].items() if n.endswith("_code")))


def _per_event(table) -> dict[str, list[str]]:
 """{column: events that must carry it} from the rules of the form: cat_event_code NOT IN (...) OR <column> IS NOT NULL."""
 out = {}
 for name, expression in table["checks"].items():
  m = re.fullmatch(r"cat_event_code NOT IN \(([^)]*)\) OR (\w+) IS NOT NULL", expression)
  if m:
   out[m.group(2)] = re.findall(r"'(\w+)'", m.group(1))
 return out


# ---------------------------------------------------------------------------
# 1. Seven tables, the same in four dialects, and none of the four they replace
# ---------------------------------------------------------------------------
def test_the_seven_tables_in_four_dialects():
 for path in DIALECTS:
  names = sorted(name.split(".")[-1] for name, *_ in find_create_tables(path.read_text(encoding="utf-8")))
  assert names == sorted(TABLES), path.name


@pytest.mark.parametrize("family", FAMILIES)
def test_fact_admits_its_familys_events_and_no_other(gold, spec, family):
 events, _, _ = spec
 assert _event_codes(gold[f"fact_equity_{family}_events"]) == events[family]


# ---------------------------------------------------------------------------
# 2. Every field of the family's event tables is a column, and no column
# claims a field the family does not carry
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_fact_has_a_column_for_every_field(gold, spec, family):
 _, carried, _ = spec
 cat = _cat(gold[f"fact_equity_{family}_events"])
 assert sorted(set(carried[family]) - set(cat) - SIDE_PARENTS) == []
 assert sorted(set(cat) - set(carried[family])) == []


@pytest.mark.parametrize("family", SIDES)
def test_side_table_has_a_column_for_every_field_of_the_side_details(gold, spec, family):
 _, carried, in_sides = spec
 assert set(_cat(gold[f"fact_equity_{family}_sides"])) == set(in_sides[family])
 assert set(SIDES[family]) <= set(carried[family])


# ---------------------------------------------------------------------------
# 3. NOT NULL is what every event of the fact requires. A field only some
# events require has a rule naming exactly those events. Nothing else.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_required_fields_follow_the_specification(gold, spec, family):
 events, carried, _ = spec
 table = gold[f"fact_equity_{family}_events"]
 rules = _per_event(table)
 for field, (column, _type, not_null) in _cat(table).items():
  if field in ("CATReporterIMID", "errorROEID"):
   continue  # the resolved reporter; the repair rule has its own CHECK
  # A column that holds a sub-table as reported (aggregated_orders_json and the two of a quote) is held to
  # the extract like any other. Until 2026-12-26 these were skipped, which hid that MEOMS requires one.
  required = [e for e in events[family] if carried[family][field].get(e) == "R"]
  if len(required) == len(events[family]):
   assert not_null and column not in rules, (column, "is required on every event")
  elif required:
   assert not not_null and rules.get(column) == required, (column, rules.get(column), required)
  else:
   assert not not_null and column not in rules, (column, "is required on no event")


@pytest.mark.parametrize("family", SIDES)
def test_side_table_required_fields_follow_the_specification(gold, spec, family):
 _, _, in_sides = spec
 table = gold[f"fact_equity_{family}_sides"]
 rules = _per_event(table)
 have = _event_codes(table)
 assert set(have) == {e for events in in_sides[family].values() for e in events}
 # Every event of the family that has a side-detail field is admitted.
 events, carried, _ = spec
 assert have == [e for e in events[family] if any(e in carried[family].get(parent, {}) for parent in SIDES[family])]
 for field, (column, _type, not_null) in _cat(table).items():
  required = [e for e in have if in_sides[family][field].get(e) == "R"]
  if len(required) == len(have):
   assert not_null and column not in rules, column
  elif required:
   assert not not_null and rules.get(column) == required, (column, rules.get(column), required)
  else:
   assert not not_null and column not in rules, column


# ---------------------------------------------------------------------------
# 4. The reporter and the key, on every fact
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_fact_carries_the_reporter_and_the_key(gold, family):
 _id_field, id_column, _kd_field, kd_column = FAMILIES[family]
 columns = {name: (data_type, not_null) for name, data_type, not_null, _ in gold[f"fact_equity_{family}_events"]["columns"]}
 for name, data_type in ((f"equity_{family}_event_sk", "BIGINT"), ("cat_reporter_sk", "BIGINT"), ("party_sk", "BIGINT"), ("cat_reporter_imid", "STRING"),
                         ("firm_roe_id", "STRING"), ("event_date", "DATE"), (kd_column, "TIMESTAMP"), (id_column, "STRING"), ("symbol", "STRING"), ("action_type", "STRING")):
  assert columns[name] == (data_type, True), name
 body = gold[f"fact_equity_{family}_events"]["body"]
 assert "REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk)" in body
 assert "GENERATED" not in body, "the row key is set by the pipeline, not an identity column"


def test_dimensions_referenced_exist():
 dims = {name.split(".")[-1] for name, *_ in find_create_tables(DIM_DDL.read_text(encoding="utf-8"))}
 dims |= {name.split(".")[-1] for name, *_ in find_create_tables(MULTILEG_GOLD.read_text(encoding="utf-8"))}
 own = set(TABLES)
 referenced = set(re.findall(r"REFERENCES gold\.(\w+)", GOLD.read_text(encoding="utf-8")))
 assert referenced - own <= dims, sorted(referenced - own - dims)
 assert {"dim_cat_reporter", "dim_party", "dim_date", "dim_event_type", "dim_instrument", "dim_rfq"} <= referenced


# ---------------------------------------------------------------------------
# 5. Gold and Silver agree: a field has the same column name and type in the
# fact and in the family's Silver satellite
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_gold_columns_match_the_silver_satellite(gold, silver, family):
 gold_cat = _cat(gold[f"fact_equity_{family}_events"])
 silver_cat = _cat(silver[f"sat_equity_{family}_event_state"])
 differing = {field: (gold_cat[field][:2], silver_cat[field][:2]) for field in silver_cat
              if field != "CATReporterIMID" and gold_cat[field][:2] != silver_cat[field][:2]}
 assert differing == {}


@pytest.mark.parametrize("family", SIDES)
def test_gold_side_columns_match_the_silver_side_satellite(gold, silver, family):
 gold_cat = _cat(gold[f"fact_equity_{family}_sides"])
 silver_cat = _cat(silver[f"sat_equity_{family}_side"])
 assert {f: c[:2] for f, c in gold_cat.items()} == {f: c[:2] for f, c in silver_cat.items()}


# ---------------------------------------------------------------------------
# 6. The rules do what they say, run by Spark on a row of each kind
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-equity-gold").getOrCreate()
)


@pytest.mark.parametrize("table_name", TABLES)
def test_every_check_is_an_expression_spark_can_evaluate(spark, gold, table_name):
 table = gold[table_name]
 columns = ", ".join(f"CAST(NULL AS {data_type}) AS {name}" for name, data_type, _nn, _c in table["columns"])
 frame = spark.sql(f"SELECT {columns}")
 for name, expression in table["checks"].items():
  frame.selectExpr(f"({expression}) AS ok").collect()


def test_the_order_supplement_must_carry_its_aggregated_orders(spark, gold, spec):
 # aggregatedOrders is Include Key R on MEOMS (Table 33 row 11, PDF p.137) and C on MENO, MENOS and MEOM.
 _events, carried, _ = spec
 assert carried["order"]["aggregatedOrders"] == {"MENO": "C", "MENOS": "C", "MEOM": "C", "MEOMS": "R"}
 table = gold["fact_equity_order_events"]
 assert _per_event(table)["aggregated_orders_json"] == ["MEOMS"]
 rule = table["checks"]["chk_fact_eqoe_req_aggregated_orders_json"]
 assert rule == "cat_event_code NOT IN ('MEOMS') OR aggregated_orders_json IS NOT NULL"
 def ok(code, value):
  return spark.sql(f"SELECT '{code}' AS cat_event_code, CAST({value} AS STRING) AS aggregated_orders_json").selectExpr(f"({rule}) AS ok").first()["ok"]
 orders = "'[{\"orderID\":\"A1\",\"orderKeyDate\":\"20260306T000000\"}]'"
 assert ok("MEOMS", orders) is True              # a supplement with its aggregated orders
 assert ok("MEOMS", "NULL") is False             # and one without: refused
 assert ok("MEOM", "NULL") is True and ok("MENO", "NULL") is True and ok("MENOS", "NULL") is True
 # The rule is in every dialect that carries the other rules (Hive carries none).
 for name in ("05_equity_gold_fabric_lakehouse.sql", "06_equity_gold_fabric_warehouse.sql"):
  text = " ".join((REPO / "ddl" / "equity" / name).read_text(encoding="utf-8").split())
  assert f"CONSTRAINT chk_fact_eqoe_req_aggregated_orders_json CHECK ({rule})" in text, name
 assert "chk_fact_eqoe_req_aggregated_orders_json" not in (REPO / "ddl" / "equity" / "04_equity_gold_hive.sql").read_text(encoding="utf-8")
 # A quote's two aggregated-order fields are conditional on every quote event: no rule, and none is NOT NULL.
 quote = gold["fact_equity_quote_events"]
 for column in ("ask_aggregated_orders_json", "bid_aggregated_orders_json"):
  assert column not in _per_event(quote) and not next(nn for n, _t, nn, _c in quote["columns"] if n == column)
 assert {key for field in ("askAggregatedOrders", "bidAggregatedOrders") for key in carried["quote"][field].values()} == {"C"}


def test_a_per_event_rule_rejects_the_event_it_names_and_no_other(spark, gold, spec):
 events, carried, _ = spec
 table = gold["fact_equity_order_events"]
 rules = _per_event(table)
 column, named = next((c, e) for c, e in sorted(rules.items()) if len(e) < len(events["order"]))
 other = next(e for e in events["order"] if e not in named)
 expression = next(x for x in table["checks"].values() if x.endswith(f"OR {column} IS NOT NULL"))
 data_type = next(t for n, t, _nn, _c in table["columns"] if n == column)
 def ok(code, value):
  return spark.sql(f"SELECT '{code}' AS cat_event_code, CAST({value} AS {data_type}) AS {column}").selectExpr(f"({expression}) AS ok").first()["ok"]
 assert ok(named[0], "NULL") is False
 assert ok(other, "NULL") is True
 assert ok(named[0], "'1'" if data_type == "STRING" else "1") is True


# ---------------------------------------------------------------------------
# 7. What v4.2.0 changed takes effect on a date. A record of an earlier Event
# Date follows v4.1.0 r15; the columns stay, for history.
# ---------------------------------------------------------------------------
QUOTE = "fact_equity_quote_events"


def _dated(table, kind) -> dict[str, tuple[list[str], str]]:
 """{column: (events, date)} from rules: cat_event_code NOT IN (...) OR event_date < DATE '...' OR <column> IS [NOT] NULL."""
 out = {}
 for name, expression in table["checks"].items():
  m = re.fullmatch(r"cat_event_code NOT IN \(([^)]*)\) OR event_date < DATE '([0-9-]+)' OR (\w+) IS (NOT NULL|NULL)", expression)
  if m and m.group(4) == kind:
   out[m.group(3)] = (re.findall(r"'(\w+)'", m.group(1)), m.group(2))
 return out


def _column_of(gold, field) -> str:
 return _cat(gold[QUOTE])[field][0]


def test_every_field_v4_2_0_retired_must_be_blank_from_its_date_and_only_on_the_events_named(gold):
 expected = {}
 for row in _superseded():
  if row["change"] == "field_retired":
   assert row["event_code"].startswith("ME") and row["superseded_from"] == RETIRED_FROM
   expected.setdefault(_column_of(gold, row["field_name"]), []).append(row["event_code"])
 rules = _dated(gold[QUOTE], "NULL")
 assert {column: (sorted(events), date) for column, (events, date) in rules.items()} == {
  column: (sorted(events), RETIRED_FROM) for column, events in expected.items()}
 assert sorted(rules) == ["ask_relative_price", "bid_relative_price", "rfq_flag", "rfq_id", "sender_type", "valid_until_duration"]
 # The columns are kept, and none became NOT NULL.
 not_null = {name for name, _t, nn, _c in gold[QUOTE]["columns"] if nn}
 assert not (set(rules) & not_null)
 # No other equity fact has a dated rule: v4.2.0 changed no field of trades, fulfillments, allocations or orders.
 for name in TABLES:
  if name != QUOTE:
   assert not _dated(gold[name], "NULL") and not _dated(gold[name], "NOT NULL"), name


def test_the_two_fields_v4_2_0_made_required_are_required_from_its_date(gold):
 expected = {_column_of(gold, row["field_name"]): ([row["event_code"]], RETIRED_FROM)
             for row in _superseded() if row["change"] == "include_key_changed"}
 assert expected == {"destination": (["MERQ"], RETIRED_FROM), "sender_imid": (["MEQR"], RETIRED_FROM)}
 assert _dated(gold[QUOTE], "NOT NULL") == expected


def test_the_dated_rules_are_in_every_dialect_that_enforces_checks():
 delta = _tables(GOLD)[QUOTE]["checks"]
 dated = {name: rule for name, rule in delta.items() if RETIRED_FROM in rule}
 assert len(dated) == 8
 lakehouse = (REPO / "ddl" / "equity" / "05_equity_gold_fabric_lakehouse.sql").read_text(encoding="utf-8")
 warehouse = (REPO / "ddl" / "equity" / "06_equity_gold_fabric_warehouse.sql").read_text(encoding="utf-8")
 for name, rule in dated.items():
  assert f"CONSTRAINT {name} CHECK ({rule})" in " ".join(lakehouse.split()), name
  # T-SQL has no DATE literal.
  tsql = rule.replace(f"DATE '{RETIRED_FROM}'", f"CAST('{RETIRED_FROM}' AS DATE)")
  assert f"CONSTRAINT {name} CHECK ({tsql})" in " ".join(warehouse.split()), name
 assert "DATE '" not in warehouse


@pytest.mark.parametrize("column,event,other", [
 ("rfq_id", "MEQC", "MEQS"), ("valid_until_duration", "MENQ", "MEQC"), ("sender_type", "MEQR", "MENQ"), ("rfq_flag", "MEQR", "MERQ")])
def test_a_retired_field_is_refused_from_the_date_and_history_still_loads(spark, gold, column, event, other):
 table = gold[QUOTE]
 expression = next(x for x in table["checks"].values() if x.endswith(f"OR {column} IS NULL"))
 data_type = next(t for n, t, _nn, _c in table["columns"] if n == column)
 value = "'x'" if data_type == "STRING" else "1"
 def ok(code, date, v):
  return spark.sql(f"SELECT '{code}' AS cat_event_code, DATE '{date}' AS event_date, CAST({v} AS {data_type}) AS {column}"
                   ).selectExpr(f"({expression}) AS ok").first()["ok"]
 assert ok(event, "2026-12-07", value) is False        # reported on the first day it is retired: refused
 assert ok(event, "2027-06-01", value) is False
 assert ok(event, "2026-12-06", value) is True         # the day before: history, as v4.1.0 r15 had it
 assert ok(event, "2026-12-07", "NULL") is True        # left blank, as the specification now says
 assert ok(other, "2026-12-07", value) is True         # an event whose table did not retire the field


@pytest.mark.parametrize("column,event,other", [("destination", "MERQ", "MENQ"), ("sender_imid", "MEQR", "MENQ")])
def test_a_field_made_required_is_required_from_the_date_and_not_before(spark, gold, column, event, other):
 table = gold[QUOTE]
 expression = next(x for x in table["checks"].values() if RETIRED_FROM in x and x.endswith(f"OR {column} IS NOT NULL"))
 def ok(code, date, v):
  return spark.sql(f"SELECT '{code}' AS cat_event_code, DATE '{date}' AS event_date, CAST({v} AS STRING) AS {column}"
                   ).selectExpr(f"({expression}) AS ok").first()["ok"]
 assert ok(event, "2026-12-07", "NULL") is False
 assert ok(event, "2026-12-06", "NULL") is True
 assert ok(event, "2026-12-07", "'ABCD'") is True
 assert ok(other, "2026-12-07", "NULL") is True
