# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""The option Gold DDL against the specification extract and the option Silver DDL: columns, required fields and per-event rules.

CAT IM Tech Specs v4.2.0r4, Section 5.1, through
primary-sources/cat_im_option_field_requirements.csv. The facts are on the
pattern of the equity facts, and so are these tests (test_equity_gold.py).
Section 6 goes further: a sample row of each of the 30 events is put to its
table's rules and passes, and for each rule a row that breaks it is refused.
"""
from __future__ import annotations

import csv
import pathlib
import re
import sys

import pytest
from pyspark.sql import SparkSession

REPO = pathlib.Path(__file__).resolve().parents[2]
OPTION = REPO / "ddl" / "option"
GOLD = OPTION / "02_option_gold_delta.sql"
SILVER = OPTION / "07_option_events_silver_delta.sql"
DIALECTS = {"delta": "02_option_gold_delta.sql", "hive": "04_option_gold_hive.sql",
            "fabric_lakehouse": "05_option_silver_fabric_lakehouse.sql", "fabric_warehouse": "06_option_fabric_warehouse.sql"}
REQUIREMENTS = REPO / "primary-sources" / "cat_im_option_field_requirements.csv"
FIELD_MAPPING = REPO / "ddl" / "gold" / "06_cat_field_mapping.csv"
DIM_DDL = REPO / "ddl" / "gold" / "01_dim_tables.sql"
MULTILEG_GOLD = REPO / "ddl" / "multileg" / "02_multileg_gold_delta.sql"

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402
import validate_cross_dialect_parity as parity  # noqa: E402
import validate_field_requirements  # noqa: E402

FAMILIES = {
 "order": ("orderID", "cat_order_id", "orderKeyDate", "order_key_date"),
 "trade": ("tradeID", "trade_id", "tradeKeyDate", "trade_key_date"),
 "fulfillment": ("fulfillmentID", "fulfillment_id", "fillKeyDate", "fill_key_date"),
 "allocation": ("allocationID", "allocation_id", "allocationKeyDate", "allocation_key_date"),
}
COUNTS = {"order": 24, "trade": 1, "fulfillment": 3, "allocation": 2}
SIDES = {"trade": ("buyDetails", "sellDetails"), "fulfillment": ("clientDetails", "firmDetails")}
KEYLESS = {"retiredFieldPosition", "reservedForFutureUse"}
SIDE_PARENTS = {"buyDetails", "sellDetails", "clientDetails", "firmDetails"}
SIDE_DETAILS_BY_REFERENCE = validate_field_requirements.OPTION_SIDE_DETAILS_BY_REFERENCE
RETIRED_QUOTES = ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"]
EVENT_FACTS = [f"fact_option_{f}_events" for f in FAMILIES]
SIDE_FACTS = [f"fact_option_{f}_sides" for f in SIDES]
TABLES = EVENT_FACTS + SIDE_FACTS
SUPERSEDED = ["fact_option_executions", "fact_option_allocations"]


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


@pytest.fixture(scope="module")
def silver():
 return _tables(SILVER)


@pytest.fixture(scope="module")
def spec():
 """({family: [events]}, {family: {field: {event: key}}} for event tables, the same for side-detail sub-tables)."""
 with REQUIREMENTS.open(newline="", encoding="utf-8") as handle:
  rows = list(csv.DictReader(handle))
 top = {}
 for row in rows:
  if row["seq"].isdigit():
   top.setdefault(row["event_code"], {})[row["field_name"]] = row["include_key"]
 family_of = {code: next(f for f, (identifier, _c, key_date, _k) in FAMILIES.items() if fields.get(identifier) == "R" and fields.get(key_date) == "R")
              for code, fields in top.items()}
 events = {f: [c for c in top if family_of[c] == f] for f in FAMILIES}
 carried, in_sides = {f: {} for f in FAMILIES}, {f: {} for f in FAMILIES}
 for row in rows:
  if row["field_name"] in KEYLESS:
   continue
  family = family_of[row["event_code"]]
  if row["seq"].isdigit():
   carried[family].setdefault(row["field_name"], {})[row["event_code"]] = row["include_key"]
  elif row["seq"].startswith("<seq>") and family in SIDES:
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
 return re.findall(r"'(MO[A-Z]+)'", next(e for n, e in table["checks"].items() if n.endswith("_code")))


def _per_event(table) -> dict[str, list[str]]:
 """{column: events that must carry it} from the rules of the form: cat_event_code NOT IN (...) OR <column> IS NOT NULL."""
 out = {}
 for name, expression in table["checks"].items():
  m = re.fullmatch(r"cat_event_code NOT IN \(([^)]*)\) OR (\w+) IS NOT NULL", expression)
  if m:
   out[m.group(2)] = re.findall(r"'(\w+)'", m.group(1))
 return out


# ---------------------------------------------------------------------------
# 1. Six event tables, the same in four dialects, with the two older facts
# kept and marked; the order fact replaced under its name
# ---------------------------------------------------------------------------
def test_the_six_tables_in_four_dialects_with_the_same_columns():
 parsed = {dialect: parity.parse_file(OPTION / name) for dialect, name in DIALECTS.items()}
 for dialect, tables in parsed.items():
  gold_tables = sorted(t for t in tables if t.startswith("fact_"))
  assert gold_tables == sorted(TABLES + SUPERSEDED), dialect
 for table in TABLES:
  columns = {dialect: parsed[dialect][table] for dialect in DIALECTS}
  assert all(c == columns["delta"] for c in columns.values()), table
 # The Delta columns are the ones the tests below read.
 delta = _tables(GOLD)
 for table in TABLES:
  assert {name.lower() for name, *_ in delta[table]["columns"]} == parsed["delta"][table], table


@pytest.mark.parametrize("family", FAMILIES)
def test_fact_admits_its_familys_events_and_no_other(gold, spec, family):
 events, _, _ = spec
 assert _event_codes(gold[f"fact_option_{family}_events"]) == events[family]
 assert len(events[family]) == COUNTS[family]


def test_all_thirty_events_are_admitted_once_and_no_retired_quote_event_is(gold, spec):
 admitted = [code for table in EVENT_FACTS for code in _event_codes(gold[table])]
 assert len(admitted) == len(set(admitted)) == 30
 assert not set(RETIRED_QUOTES) & set(admitted)
 # No fact of any dialect names a retired quote code any more.
 for name in DIALECTS.values():
  text = (OPTION / name).read_text(encoding="utf-8")
  gold_part = text[text.index("gold.fact_option_order_events"):]
  assert not re.search(r"'(MONQ|MORQ|MOQR|MOQC|MOQM)'", gold_part), name


@pytest.mark.parametrize("dialect", DIALECTS)
def test_the_order_fact_is_replaced_under_its_name_and_the_older_facts_are_kept_and_marked(dialect):
 text = (OPTION / DIALECTS[dialect]).read_text(encoding="utf-8")
 assert len(re.findall(r"^CREATE TABLE (?:IF NOT EXISTS )?gold\.fact_option_order_events \(", text, re.M)) == 1
 columns = parity.parse_file(OPTION / DIALECTS[dialect])["fact_option_order_events"]
 assert {"option_order_event_sk", "option_id", "cat_reporter_imid", "firm_roe_id"} <= columns
 assert not {"option_event_sk", "event_dts"} & columns       # the columns of the table it replaces
 # A deployed table is not changed by this file, and the file says so. It writes no DROP and no ALTER.
 before = text[:text.index("gold.fact_option_order_events (")]
 assert "MIGRATION NEEDED" in before and "fact_option_order_events REPLACES the table of that name" in before
 assert not re.search(r"^\s*(DROP|ALTER)\b", text, re.M | re.I)
 for table in SUPERSEDED:
  create = re.search(r"^CREATE TABLE (?:IF NOT EXISTS )?gold\." + table + r" \(", text, re.M)
  assert create, table
  assert text[:create.start()].rstrip().splitlines()[-2].startswith("-- SUPERSEDED 2026-12-26 by fact_option_"), table
 for table in TABLES:
  create = re.search(r"^CREATE TABLE (?:IF NOT EXISTS )?gold\." + table + r" \(", text, re.M)
  assert "SUPERSEDED" not in "\n".join(text[:create.start()].rstrip().splitlines()[-2:]), table


# ---------------------------------------------------------------------------
# 2. Every field of the family's event tables is a column, and no column
# claims a field the family does not carry
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_fact_has_a_column_for_every_field(gold, spec, family):
 _, carried, _ = spec
 cat = _cat(gold[f"fact_option_{family}_events"])
 assert sorted(set(carried[family]) - set(cat) - SIDE_PARENTS) == []
 assert sorted(set(cat) - set(carried[family])) == []


@pytest.mark.parametrize("family", SIDES)
def test_side_table_has_a_column_for_every_field_of_the_side_details(gold, spec, family):
 _, carried, in_sides = spec
 assert set(_cat(gold[f"fact_option_{family}_sides"])) == set(in_sides[family])
 assert set(SIDES[family]) <= set(carried[family])


@pytest.mark.parametrize("table_name", TABLES)
def test_every_column_is_a_cat_field_a_key_or_lineage(gold, table_name):
 family = table_name.split("_")[2]
 plain = {name for name, _t, _nn, comment in gold[table_name]["columns"] if not comment.startswith("CAT ")}
 if table_name.endswith("_events"):
  expected = {f"option_{family}_event_sk", "event_date", "date_sk", "cat_reporter_sk", "party_sk", "instrument_sk", "venue_sk", "account_sk",
              "desk_sk", "trader_sk", "event_type_sk", "source_file", "source_batch_id", "dv2_source_hk", "quality_outcome"}
  expected |= {"rfq_sk"} if family == "order" else set()
 else:
  expected = {f"option_{family}_side_sk", f"option_{family}_event_sk", "cat_event_code", "detail_field", "source_file", "source_batch_id"}
 assert plain == expected


# ---------------------------------------------------------------------------
# 3. NOT NULL is what every event of the fact requires. A field only some
# events require has a rule naming exactly those events. Nothing else.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_required_fields_follow_the_specification(gold, spec, family):
 events, carried, _ = spec
 table = gold[f"fact_option_{family}_events"]
 rules = _per_event(table)
 seen = 0
 for field, (column, _type, not_null) in _cat(table).items():
  if field in ("CATReporterIMID", "errorROEID"):
   continue  # the resolved reporter; the repair rule has its own CHECK
  # A column that holds a sub-table as reported (aggregated_orders_json) is held to the extract like any other.
  required = [e for e in events[family] if carried[family][field].get(e) == "R"]
  seen += 1
  if len(required) == len(events[family]):
   assert not_null and column not in rules, (column, "is required on every event")
  elif required:
   assert not not_null and rules.get(column) == required, (column, rules.get(column), required)
  else:
   assert not not_null and column not in rules, (column, "is required on no event")
 assert seen > 10
 # The rules are these and the four every fact has: no other CHECK.
 assert len(table["checks"]) == 4 + len(rules)


@pytest.mark.parametrize("family", SIDES)
def test_side_table_required_fields_follow_the_specification(gold, spec, family):
 events, carried, in_sides = spec
 table = gold[f"fact_option_{family}_sides"]
 rules = _per_event(table)
 have = _event_codes(table)
 assert set(have) == {e for found in in_sides[family].values() for e in found}
 # Every event of the family that has a side-detail field is admitted.
 assert have == [e for e in events[family] if any(e in carried[family].get(parent, {}) for parent in SIDES[family])]
 for field, (column, _type, not_null) in _cat(table).items():
  required = [e for e in have if in_sides[family][field].get(e) == "R"]
  if len(required) == len(have):
   assert not_null and column not in rules, column
  elif required:
   assert not not_null and rules.get(column) == required, (column, rules.get(column), required)
  else:
   assert not not_null and column not in rules, column
 assert len(table["checks"]) == 1 + len(rules)


# ---------------------------------------------------------------------------
# 4. The reporter and the key, on every fact
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_fact_carries_the_reporter_and_the_key(gold, family):
 _id_field, id_column, _kd_field, kd_column = FAMILIES[family]
 table = gold[f"fact_option_{family}_events"]
 columns = {name: (data_type, not_null) for name, data_type, not_null, _ in table["columns"]}
 for name, data_type in ((f"option_{family}_event_sk", "BIGINT"), ("cat_reporter_sk", "BIGINT"), ("party_sk", "BIGINT"), ("cat_reporter_imid", "STRING"),
                         ("firm_roe_id", "STRING"), ("event_date", "DATE"), (kd_column, "TIMESTAMP"), (id_column, "STRING"), ("option_id", "STRING"),
                         ("action_type", "STRING"), ("date_sk", "INT"), ("event_type_sk", "INT")):
  assert columns[name] == (data_type, True), name
 assert "symbol" not in columns
 comments = {name: comment for name, _t, _nn, comment in table["columns"]}
 assert comments["option_id"].startswith("CAT optionID, part of the ")
 assert "REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk)" in table["body"]
 assert "GENERATED" not in table["body"], "the row key is set by the pipeline, not an identity column"
 assert f"PRIMARY KEY (option_{family}_event_sk)" in table["body"]


def test_dimensions_referenced_exist():
 dims = {name.split(".")[-1] for name, *_ in find_create_tables(DIM_DDL.read_text(encoding="utf-8"))}
 dims |= {name.split(".")[-1] for name, *_ in find_create_tables(MULTILEG_GOLD.read_text(encoding="utf-8"))}
 text = GOLD.read_text(encoding="utf-8")
 new_part = text[:text.index("-- SUPERSEDED")]
 referenced = set(re.findall(r"REFERENCES gold\.(\w+)", new_part))
 assert referenced - set(TABLES) <= dims, sorted(referenced - set(TABLES) - dims)
 assert {"dim_cat_reporter", "dim_party", "dim_date", "dim_event_type", "dim_instrument", "dim_rfq"} <= referenced
 # A side table points to its event fact.
 for family in SIDES:
  assert f"REFERENCES gold.fact_option_{family}_events (option_{family}_event_sk)" in " ".join(new_part.split())


# ---------------------------------------------------------------------------
# 5. Gold and Silver agree: a field has the same column name and type in the
# fact and in the family's Silver satellite
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_gold_columns_match_the_silver_satellite(gold, silver, family):
 gold_cat = _cat(gold[f"fact_option_{family}_events"])
 silver_cat = _cat(silver[f"sat_option_{family}_event_state"])
 assert len(silver_cat) > 5
 differing = {field: (gold_cat[field][:2], silver_cat[field][:2]) for field in silver_cat
              if field != "CATReporterIMID" and gold_cat[field][:2] != silver_cat[field][:2]}
 assert differing == {}


@pytest.mark.parametrize("family", SIDES)
def test_gold_side_columns_match_the_silver_side_satellite(gold, silver, family):
 gold_cat = _cat(gold[f"fact_option_{family}_sides"])
 silver_cat = _cat(silver[f"sat_option_{family}_side"])
 assert {f: c[:2] for f, c in gold_cat.items()} == {f: c[:2] for f, c in silver_cat.items()}


# ---------------------------------------------------------------------------
# 6. The rules, run by Spark: a sample row of each of the 30 events passes
# its table's rules, and for each rule a row that breaks it is refused
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return SparkSession.builder.appName("option-gold").getOrCreate()


def _literal(data_type: str, column: str) -> str:
 if data_type == "STRING":
  return "'x'"
 if data_type == "BOOLEAN":
  return "true"
 if data_type == "TIMESTAMP":
  return "TIMESTAMP '2026-12-08 10:15:00'"
 if data_type == "DATE":
  return "DATE '2026-12-08'"
 assert data_type in ("BIGINT", "INT") or data_type.startswith("DECIMAL"), (column, data_type)
 return "1"


def _sample(table, event: str, required_fields: set[str], detail_field: str | None = None) -> dict[str, str]:
 """A row of the event: a value in every NOT NULL column and in every column of a field the event's table requires; NULL elsewhere."""
 fields = {name: comment.split()[1].rstrip(",.:") for name, _t, _nn, comment in table["columns"] if comment.startswith("CAT ")}
 row = {}
 for name, data_type, not_null, _comment in table["columns"]:
  if not_null or fields.get(name) in required_fields:
   row[name] = _literal(data_type, name)
  else:
   row[name] = "NULL"
 row["cat_event_code"] = f"'{event}'"
 if "action_type" in row:
  row["action_type"], row["error_roe_id"] = "'NEW'", "NULL"
 if detail_field:
  row["detail_field"] = f"'{detail_field}'"
 return row


def _verdicts(spark, table, rows: dict[str, dict[str, str]]) -> dict[str, dict[str, bool]]:
 """{row label: {rule name: passed}}: every CHECK of the table and every NOT NULL column, as the table would hold the row."""
 types = {name: data_type for name, data_type, _nn, _c in table["columns"]}
 selects = [f"SELECT '{label}' AS row_label, " + ", ".join(f"CAST({value} AS {types[name]}) AS {name}" for name, value in row.items())
            for label, row in rows.items()]
 frame = spark.sql(" UNION ALL ".join(selects))
 rules = {name: f"COALESCE(({expression}), true)" for name, expression in table["checks"].items()}   # an unknown CHECK does not refuse a row
 rules.update({f"not_null_{name}": f"{name} IS NOT NULL" for name, _t, not_null, _c in table["columns"] if not_null})
 found = frame.selectExpr("row_label", *[f"({expression}) AS {name}" for name, expression in rules.items()]).collect()
 return {r["row_label"]: {name: r[name] for name in rules} for r in found}


def _event_samples(gold, spec, family) -> dict[str, dict[str, str]]:
 events, carried, _ = spec
 table = gold[f"fact_option_{family}_events"]
 return {event: _sample(table, event, {f for f, by in carried[family].items() if by.get(event) == "R"}) for event in events[family]}


def _side_samples(gold, spec, family) -> dict[str, dict[str, str]]:
 _, _, in_sides = spec
 table = gold[f"fact_option_{family}_sides"]
 return {f"{event}_{parent}": _sample(table, event, {f for f, by in in_sides[family].items() if by.get(event) == "R"}, parent)
         for event in _event_codes(table) for parent in SIDES[family]}


@pytest.mark.parametrize("family", FAMILIES)
def test_a_sample_row_of_every_event_passes_every_rule_of_its_fact(spark, gold, spec, family):
 samples = _event_samples(gold, spec, family)
 assert len(samples) == COUNTS[family]
 verdicts = _verdicts(spark, gold[f"fact_option_{family}_events"], samples)
 failed = {event: [rule for rule, ok in rules.items() if not ok] for event, rules in verdicts.items()}
 assert {event: rules for event, rules in failed.items() if rules} == {}
 # The sample carries nothing the event's table does not require: what passes is the least the specification asks.
 assert len(verdicts) == COUNTS[family]


@pytest.mark.parametrize("family", SIDES)
def test_a_sample_side_row_of_every_event_passes_every_rule_of_its_side_table(spark, gold, spec, family):
 samples = _side_samples(gold, spec, family)
 assert len(samples) == 2 * len(_event_codes(gold[f"fact_option_{family}_sides"]))
 verdicts = _verdicts(spark, gold[f"fact_option_{family}_sides"], samples)
 assert {label: [rule for rule, ok in rules.items() if not ok] for label, rules in verdicts.items() if not all(rules.values())} == {}


def _breaking_rows(table, samples: dict[str, dict[str, str]], other_code: str) -> dict[str, dict[str, str]]:
 """{rule name: a sample row changed in one column so that it breaks that rule}, for every CHECK and every NOT NULL column."""
 first = next(iter(samples.values()))
 broken = {}
 for name, expression in table["checks"].items():
  per_event = re.fullmatch(r"cat_event_code NOT IN \(([^)]*)\) OR (\w+) IS NOT NULL", expression)
  if name.endswith("_code"):
   broken[name] = dict(first, cat_event_code=f"'{other_code}'")
  elif name.endswith("_action_type"):
   broken[name] = dict(first, action_type="'XXX'")
  elif name.endswith("_rpr_error_roe_id"):
   broken[name] = dict(first, action_type="'RPR'", error_roe_id="NULL")
  elif name.endswith("_new_error_roe_id"):
   broken[name] = dict(first, action_type="'NEW'", error_roe_id="'x'")
  else:
   assert per_event, (name, expression)
   event = re.findall(r"'(\w+)'", per_event.group(1))[0]
   sample = next(row for row in samples.values() if row["cat_event_code"] == f"'{event}'")
   assert sample[per_event.group(2)] != "NULL"
   broken[name] = dict(sample, **{per_event.group(2): "NULL"})
 for name, _t, not_null, _c in table["columns"]:
  if not_null:
   broken[f"not_null_{name}"] = dict(first, **{name: "NULL"})
 return broken


@pytest.mark.parametrize("table_name", TABLES)
def test_for_every_rule_a_row_that_breaks_it_is_refused_by_that_rule_alone(spark, gold, spec, table_name):
 family = table_name.split("_")[2]
 table = gold[table_name]
 samples = _event_samples(gold, spec, family) if table_name.endswith("_events") else _side_samples(gold, spec, family)
 # A code of another family, or of a retired quote event: neither is admitted.
 broken = _breaking_rows(table, samples, "MONQ" if family == "order" else "MONO")
 n_rules = len(table["checks"]) + sum(1 for _n, _t, not_null, _c in table["columns"] if not_null)
 assert len(broken) == n_rules
 verdicts = _verdicts(spark, table, broken)
 for rule, row_verdicts in verdicts.items():
  assert row_verdicts[rule] is False, f"{table_name}: the row made to break {rule} was not refused by it"
  others = [name for name, ok in row_verdicts.items() if not ok and name != rule]
  # Breaking the code rule or the action type also unsettles nothing else; a NULL event code breaks only its own NOT NULL.
  assert others == [] or rule in ("not_null_cat_event_code", "not_null_action_type"), (table_name, rule, others)


def test_the_order_supplement_must_carry_its_aggregated_orders(spark, gold, spec):
 # aggregatedOrders is Include Key R on MOOMS (Table 79 row 11, PDF p.239) and C on MONO, MONOS and MOOM.
 events, carried, _ = spec
 assert carried["order"]["aggregatedOrders"] == {"MONO": "C", "MONOS": "C", "MOOM": "C", "MOOMS": "R"}
 table = gold["fact_option_order_events"]
 assert _per_event(table)["aggregated_orders_json"] == ["MOOMS"]
 assert table["checks"]["chk_fact_opoe_req_aggregated_orders_json"] == "cat_event_code NOT IN ('MOOMS') OR aggregated_orders_json IS NOT NULL"
 samples = _event_samples(gold, spec, "order")
 assert samples["MOOMS"]["aggregated_orders_json"] == "'x'" and samples["MOOM"]["aggregated_orders_json"] == "NULL"
 rows = {"passes": samples["MOOMS"], "refused": dict(samples["MOOMS"], aggregated_orders_json="NULL"), "other_event": samples["MOOM"]}
 verdicts = _verdicts(spark, table, rows)
 assert all(verdicts["passes"].values()) and all(verdicts["other_event"].values())
 assert [rule for rule, ok in verdicts["refused"].items() if not ok] == ["chk_fact_opoe_req_aggregated_orders_json"]
 # The rule is in every dialect that carries the other rules (Hive carries none).
 for name in ("05_option_silver_fabric_lakehouse.sql", "06_option_fabric_warehouse.sql"):
  text = " ".join((OPTION / name).read_text(encoding="utf-8").split())
  assert "CONSTRAINT chk_fact_opoe_req_aggregated_orders_json CHECK (cat_event_code NOT IN ('MOOMS') OR aggregated_orders_json IS NOT NULL)" in text, name


def test_a_per_event_rule_rejects_the_event_it_names_and_no_other(spark, gold, spec):
 events, _, _ = spec
 table = gold["fact_option_order_events"]
 rules = _per_event(table)
 column, named = next((c, e) for c, e in sorted(rules.items()) if len(e) < len(events["order"]))
 other = next(e for e in events["order"] if e not in named)
 expression = next(x for x in table["checks"].values() if x.endswith(f"OR {column} IS NOT NULL"))
 data_type = next(t for n, t, _nn, _c in table["columns"] if n == column)
 def ok(code, value):
  return spark.sql(f"SELECT '{code}' AS cat_event_code, CAST({value} AS {data_type}) AS {column}").selectExpr(f"({expression}) AS ok").first()["ok"]
 assert ok(named[0], "NULL") is False
 assert ok(other, "NULL") is True
 assert ok(named[0], _literal(data_type, column)) is True


# ---------------------------------------------------------------------------
# 7. The lifecycle view reads the four event facts, and the field mapping
# names every CAT column of the six tables
# ---------------------------------------------------------------------------
def test_the_lifecycle_view_is_built_on_the_event_facts(gold):
 text = GOLD.read_text(encoding="utf-8")
 view = text[text.index("CREATE OR REPLACE VIEW gold.vw_option_lifecycle AS"):]
 assert text.count("CREATE OR REPLACE VIEW gold.vw_option_lifecycle") == 1
 read = re.findall(r"FROM gold\.(\w+) (\w)\b", view)
 assert read == [("fact_option_order_events", "e"), ("fact_option_trade_events", "t"),
                 ("fact_option_fulfillment_events", "f"), ("fact_option_allocation_events", "a")]
 assert not any(table in view for table in SUPERSEDED)
 for table, alias in read:
  columns = {name for name, *_ in gold[table]["columns"]}
  named = set(re.findall(rf"\b{alias}\.(\w+)", view))
  assert named and named <= columns, (table, sorted(named - columns))
 # The four branches give the same nine columns, under the names the view had.
 branches = [b for b in view.split("UNION ALL")]
 assert len(branches) == 4 and all(len(re.findall(r",\n", b[:b.index("FROM gold.")])) == 8 for b in branches)
 first = branches[0]
 assert [a for a in re.findall(r" AS (\w+)", first[first.index("SELECT"):first.index("FROM gold.")])] == ["event_family", "sk", "event_dts", "related_id"]
 assert re.findall(r"\n    '(\w+)'", view) == ["order", "trade", "fulfillment", "allocation"]


def test_the_field_mapping_names_every_cat_column_of_the_six_tables(gold, spec):
 with FIELD_MAPPING.open(newline="", encoding="utf-8") as handle:
  rows = [r for r in csv.DictReader(handle) if r["gold_table"].startswith("fact_option_")]
 assert {r["gold_table"] for r in rows} == set(TABLES) and len(rows) == 137
 for table_name in TABLES:
  expected = {(column, field) for field, (column, _t, _nn) in _cat(gold[table_name]).items()}
  mapped = {(r["gold_column"], r["cat_json_field"]) for r in rows if r["gold_table"] == table_name}
  assert mapped == expected, table_name
 # required is Y where every event the row lists must carry the field: the column is NOT NULL, or its rule names exactly
 # those events. The resolved reporter and the repair field aside, which have rules of their own.
 for r in rows:
  if r["cat_json_field"] in ("CATReporterIMID", "errorROEID"):
   continue
  table = gold[r["gold_table"]]
  not_null = next(nn for name, _ty, nn, _c in table["columns"] if name == r["gold_column"])
  named = _per_event(table).get(r["gold_column"])
  listed = r["cat_event_codes"].split(",")
  assert (r["required"] == "Y") == (not_null or named == listed), (r["gold_table"], r["gold_column"], named, listed)
  # A NOT NULL column is carried by every event the table admits.
  assert not not_null or listed == _event_codes(table), (r["gold_table"], r["gold_column"])
 assert all(r["cat_submission_file_type"] == "OrderEvents" and r["verification_status"] == "VERIFIED" for r in rows)
