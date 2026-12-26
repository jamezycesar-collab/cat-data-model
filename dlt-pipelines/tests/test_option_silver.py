# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""The option Silver event model: its tables against the specification's event tables.

CAT IM Tech Specs v4.2.0r4, Section 5.1 (PDF pp.194-264), through the extract
primary-sources/cat_im_option_field_requirements.csv, which
guardrails/validate_field_requirements.py holds to the pinned PDF row for row.

The model is on the pattern of the equity Silver model, and so are these tests
(test_equity_silver.py): every event in one family, every field of an event in
a column and no column without a field, and the four dialects alike.

These tests read the DDL files. They need no Spark.
"""
from __future__ import annotations

import csv
import pathlib
import re
import sys

import pytest

REPO = pathlib.Path(__file__).resolve().parents[2]
OPTION = REPO / "ddl" / "option"
# The event model, and the older file of each dialect, where hub_option_order and hub_option_instrument are.
MODEL = {"delta": "07_option_events_silver_delta.sql", "hive": "08_option_events_silver_hive.sql",
         "fabric_lakehouse": "09_option_events_silver_fabric_lakehouse.sql", "fabric_warehouse": "10_option_events_silver_fabric_warehouse.sql"}
OLDER = {"delta": "01_option_silver_delta.sql", "hive": "03_option_silver_hive.sql",
         "fabric_lakehouse": "05_option_silver_fabric_lakehouse.sql", "fabric_warehouse": "06_option_fabric_warehouse.sql"}
REQUIREMENTS = REPO / "primary-sources" / "cat_im_option_field_requirements.csv"
SUPERSEDED_ROWS = REPO / "primary-sources" / "cat_im_field_requirements_superseded.csv"
CORE_HUBS = REPO / "ddl" / "dv2" / "dv2_hubs.sql"
MULTILEG_SILVER = REPO / "ddl" / "multileg" / "01_multileg_silver_delta.sql"

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402
import validate_cross_dialect_parity as parity  # noqa: E402

# family -> (the identifier and the key date its events' tables carry, both required)
FAMILIES = {
 "order": ("orderID", "orderKeyDate"),
 "trade": ("tradeID", "tradeKeyDate"),
 "fulfillment": ("fulfillmentID", "fillKeyDate"),
 "allocation": ("allocationID", "allocationKeyDate"),
}
COUNTS = {"order": 24, "trade": 1, "fulfillment": 3, "allocation": 2}
KEYLESS = {"retiredFieldPosition", "reservedForFutureUse"}
ON_THE_LINK = {"firmROEID": "firm_roe_id", "type": "event_code", "eventTimestamp": "event_timestamp"}
JSON_COLUMNS = {"aggregatedOrders": "aggregated_orders_json"}
SIDE_PARENTS = {"buyDetails": "trade", "sellDetails": "trade", "clientDetails": "fulfillment", "firmDetails": "fulfillment"}
RETIRED_QUOTES = ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"]
SUPERSEDED_TABLES = ["link_option_event", "link_option_child_order", "sat_option_order_state", "sat_option_event_state"]
MODEL_TABLES = sorted(
 [f"hub_option_{f}" for f in FAMILIES] + [f"link_option_{f}_event" for f in FAMILIES] + [f"sat_option_{f}_event_state" for f in FAMILIES]
 + ["link_option_order_rfq", "sat_option_trade_side", "sat_option_fulfillment_side"])


def _tables(path: pathlib.Path) -> dict[str, dict]:
 """{table: {"columns": [(name, type, not_null, comment)], "body": str, "comment": str}} for one Delta-syntax file."""
 text = path.read_text(encoding="utf-8")
 out = {}
 for name, body, _start, end, _kind in find_create_tables(text):
  columns = []
  for line in body.splitlines():
   m = re.match(r"\s*(\w+)\s+([A-Z]+(?:\s*\([^)]*\))?)(\s+NOT NULL)?,?\s*(?:--\s*(.*))?$", line)
   if m and m.group(1).upper() not in ("CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "REFERENCES"):
    columns.append((m.group(1), m.group(2), bool(m.group(3)), m.group(4) or ""))
  tail = text[end:text.index(";", end)]
  comment = re.search(r"COMMENT '([^']*)'", tail)
  out[name.split(".")[-1]] = {"columns": columns, "body": body, "comment": comment.group(1) if comment else "", "tail": tail}
 return out


@pytest.fixture(scope="module")
def silver():
 """The Delta tables of the model: the new file, and hub_option_order and hub_option_instrument from the older one."""
 return {**_tables(OPTION / OLDER["delta"]), **_tables(OPTION / MODEL["delta"])}


@pytest.fixture(scope="module")
def extract():
 with REQUIREMENTS.open(newline="", encoding="utf-8") as handle:
  return list(csv.DictReader(handle))


def _family_of(extract):
 """{event code: family}, by the key the event's table carries."""
 top = {}
 for row in extract:
  if row["seq"].isdigit():
   top.setdefault(row["event_code"], {})[row["field_name"]] = row["include_key"]
 out = {}
 for code, fields in top.items():
  found = [f for f, (identifier, key_date) in FAMILIES.items() if fields.get(identifier) == "R" and fields.get(key_date) == "R"]
  assert len(found) == 1, f"{code} carries the key of {found}"
  out[code] = found[0]
 return out


def _checked_codes(table) -> list[str]:
 return re.findall(r"'(MO[A-Z]+)'", table["body"][table["body"].index("CHECK (event_code IN"):])


def _cat_columns(table) -> dict[str, tuple[str, str]]:
 """{CAT field: (column, type)} from the "CAT <field>" comments of a table."""
 return {comment.split()[1].rstrip(",."): (name, data_type) for name, data_type, _nn, comment in table["columns"] if comment.startswith("CAT ")}


# ---------------------------------------------------------------------------
# 1. Every option event belongs to exactly one family, and its family's event
# link admits it and no other
# ---------------------------------------------------------------------------
def test_every_event_has_exactly_one_family(extract):
 families = _family_of(extract)
 assert len(families) == 30
 assert {f: sum(1 for x in families.values() if x == f) for f in FAMILIES} == COUNTS
 assert [code for code, f in families.items() if f == "trade"] == ["MOOT"]
 assert [code for code, f in families.items() if f == "fulfillment"] == ["MOOF", "MOOFS", "MOFA"]
 assert [code for code, f in families.items() if f == "allocation"] == ["MOPA", "MOAA"]


@pytest.mark.parametrize("family", FAMILIES)
def test_event_link_admits_its_family_and_no_other(silver, extract, family):
 expected = [code for code, f in _family_of(extract).items() if f == family]
 assert _checked_codes(silver[f"link_option_{family}_event"]) == expected


def test_the_retired_quote_events_are_not_in_the_model(silver, extract):
 # v4.2.0 retired the five simple option quote events: they have no table in the pinned version.
 with SUPERSEDED_ROWS.open(newline="", encoding="utf-8") as handle:
  retired = {r["event_code"] for r in csv.DictReader(handle) if r["change"] == "event_retired" and r["event_code"].startswith("MO")}
 assert retired == set(RETIRED_QUOTES)
 assert not retired & {row["event_code"] for row in extract}
 admitted = {code for family in FAMILIES for code in _checked_codes(silver[f"link_option_{family}_event"])}
 assert len(admitted) == 30 and not retired & admitted


# ---------------------------------------------------------------------------
# 2. The hub's key is the key the specification gives the family, with
# optionID where an equity key has symbol
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_hub_key_is_the_specifications_key(silver, family):
 identifier, key_date = FAMILIES[family]
 hub = silver[f"hub_option_{family}"]
 names = {name: (data_type, not_null) for name, data_type, not_null, _ in hub["columns"]}
 for column, data_type in ((f"option_{family}_bk_{identifier}", "STRING"), (f"option_{family}_bk_keyDate", "TIMESTAMP"),
                           (f"option_{family}_bk_optionID", "STRING"), (f"option_{family}_bk_imid", "STRING")):
  assert names[column] == (data_type, True), column
 assert not [name for name in names if "symbol" in name.lower()]
 assert f"Business key is ({key_date}, CATReporterIMID, optionID, {identifier})" in hub["comment"]


def test_every_option_event_has_an_option_id_and_no_symbol(extract):
 # Order Effective (MOOE) included: its Order Key reads "symbol" on PDF p.264, and its field table has optionID.
 top = {}
 for row in extract:
  if row["seq"].isdigit():
   top.setdefault(row["event_code"], {})[row["field_name"]] = row["include_key"]
 assert all(fields.get("optionID") == "R" and "symbol" not in fields for fields in top.values())
 assert _family_of(extract)["MOOE"] == "order"


@pytest.mark.parametrize("dialect", OLDER)
def test_the_order_hub_was_changed_in_place_in_every_dialect(dialect):
 text = (OPTION / OLDER[dialect]).read_text(encoding="utf-8")
 assert len(re.findall(r"^CREATE TABLE (?:IF NOT EXISTS )?silver\.hub_option_order \(", text, re.M)) == 1
 columns = parity.parse_file(OPTION / OLDER[dialect])["hub_option_order"]
 assert columns == {"option_order_hk", "option_order_bk_orderid", "option_order_bk_keydate", "option_order_bk_optionid",
                    "option_order_bk_imid", "load_dts", "record_source", "dv2_source_hk"}
 # The key date is a timestamp, and the hub is not partitioned by it any more.
 statement = text[text.index("silver.hub_option_order ("):]
 statement = statement[:statement.index(";")]
 key_date = re.search(r"option_order_bk_keyDate\s+(\w+)", statement).group(1)
 assert key_date == ("DATETIME2" if dialect == "fabric_warehouse" else "TIMESTAMP")
 assert "PARTITIONED BY" not in statement
 # A deployed table is not changed by this file, and the file says so. It writes no DROP and no ALTER.
 assert "MIGRATION NEEDED" in text[:text.index("silver.hub_option_order (")]
 assert not re.search(r"^\s*(DROP|ALTER)\b", text, re.M | re.I)
 # The new file of the dialect does not define it a second time.
 assert "hub_option_order" not in parity.parse_file(OPTION / MODEL[dialect])


# ---------------------------------------------------------------------------
# 3. Every field of every event's table is somewhere: on the link, in the hub,
# in the family's satellite, in a JSON column, or in a side satellite. And no
# satellite column stands for a field its events do not carry.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_every_field_of_the_familys_events_has_a_column(silver, extract, family):
 identifier, key_date = FAMILIES[family]
 families = _family_of(extract)
 satellite = silver[f"sat_option_{family}_event_state"]
 cat = _cat_columns(satellite)
 names = {name for name, *_ in satellite["columns"]}
 link = {name for name, *_ in silver[f"link_option_{family}_event"]["columns"]}
 in_hub = {identifier, key_date, "optionID"}
 missing = []
 for row in extract:
  field = row["field_name"]
  if families[row["event_code"]] != family or not row["seq"].isdigit() or field in KEYLESS:
   continue
  if field in in_hub or field in cat or field in SIDE_PARENTS:
   continue
  if field in ON_THE_LINK and ON_THE_LINK[field] in link:
   continue
  if field in JSON_COLUMNS and JSON_COLUMNS[field] in names:
   continue
  if field == "CATReporterIMID" and "cat_reporter_imid_on_event" in names and "cat_reporter_imid" in link:
   continue
  missing.append((row["event_code"], field))
 assert missing == []


@pytest.mark.parametrize("family", FAMILIES)
def test_satellite_holds_no_field_the_familys_events_do_not_carry(silver, extract, family):
 families = _family_of(extract)
 carried = {row["field_name"] for row in extract if families[row["event_code"]] == family and row["seq"].isdigit()}
 satellite = silver[f"sat_option_{family}_event_state"]
 assert sorted(set(_cat_columns(satellite)) - carried) == []
 # Every column is a CAT field, a key, a reference or housekeeping. None is unexplained.
 plain = {name for name, _t, _nn, comment in satellite["columns"] if not comment.startswith("CAT ")}
 references = {"option_instrument_hk", "venue_hk", "account_hk", "desk_hk", "trader_hk"}
 housekeeping = {f"option_{family}_event_hk", "load_dts", "load_end_dts", "hash_diff", "raw_payload_json", "record_source"}
 assert plain == references | housekeeping


def test_the_order_satellite_keeps_aggregated_orders_as_reported(silver, extract):
 carriers = sorted({row["event_code"] for row in extract if row["field_name"] == "aggregatedOrders"})
 assert carriers == ["MONO", "MONOS", "MOOM", "MOOMS"]
 assert "aggregated_orders_json" in {name for name, *_ in silver["sat_option_order_event_state"]["columns"]}
 for family in ("trade", "fulfillment", "allocation"):
  assert "aggregated_orders_json" not in {name for name, *_ in silver[f"sat_option_{family}_event_state"]["columns"]}


@pytest.mark.parametrize("family,parents", [("trade", ("buyDetails", "sellDetails")), ("fulfillment", ("clientDetails", "firmDetails"))])
def test_side_satellite_holds_the_fields_of_the_side_details(silver, extract, family, parents):
 families = _family_of(extract)
 expected = {row["field_name"] for row in extract
             if families[row["event_code"]] == family and row["seq"].startswith("<seq>") and row["field_name"] not in KEYLESS}
 side = silver[f"sat_option_{family}_side"]
 assert set(_cat_columns(side)) == expected
 detail = next(comment for name, _t, _nn, comment in side["columns"] if name == "detail_field")
 assert all(parent in detail for parent in parents)
 carried = {row["field_name"] for row in extract if families[row["event_code"]] == family}
 assert set(parents) <= carried
 # The side names its order in the order hub, when it names one.
 assert "option_order_hk" in {name for name, *_ in side["columns"]}
 assert "REFERENCES silver.hub_option_order (option_order_hk)" in " ".join(side["body"].split())


# ---------------------------------------------------------------------------
# 4. The reporter, the option, and the request for quote
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_event_link_carries_the_reporter(silver, extract, family):
 link = {name: not_null for name, _t, not_null, _c in silver[f"link_option_{family}_event"]["columns"]}
 assert link["cat_reporter_imid"] and link["cat_reporter_hk"] and link["firm_roe_id"] and link["event_date"]
 satellite = {name: not_null for name, _t, not_null, _c in silver[f"sat_option_{family}_event_state"]["columns"]}
 assert satellite["cat_reporter_imid_on_event"] is False
 keys = {row["include_key"] for row in extract if row["field_name"] == "CATReporterIMID" and row["seq"].isdigit()}
 assert keys == {"O"}


@pytest.mark.parametrize("family", FAMILIES)
def test_the_event_satellite_points_to_the_option_instrument(silver, family):
 satellite = silver[f"sat_option_{family}_event_state"]
 assert "option_instrument_hk" in {name for name, *_ in satellite["columns"]}
 assert "FOREIGN KEY (option_instrument_hk) REFERENCES silver.hub_option_instrument (option_instrument_hk)" in " ".join(satellite["body"].split())
 # Not the equity instrument hub.
 assert "instrument_hk" not in {name for name, *_ in satellite["columns"]} and "hub_instrument " not in satellite["body"]
 assert "option_instrument_hk" in {name for name, *_ in silver["hub_option_instrument"]["columns"]}


def test_the_order_has_its_rfq_link(silver, extract):
 # The New Option Order event is the option event that carries an RFQID.
 assert sorted({row["event_code"] for row in extract if row["field_name"] == "RFQID"}) == ["MONO"]
 link = silver["link_option_order_rfq"]
 assert [name for name, *_ in link["columns"]][:3] == ["option_order_rfq_hk", "option_order_hk", "rfq_hk"]
 body = " ".join(link["body"].split())
 assert "REFERENCES silver.hub_option_order (option_order_hk)" in body and "REFERENCES silver.hub_rfq (rfq_hk)" in body


def test_tables_referenced_outside_the_file_exist():
 core = {name.split(".")[-1] for name, *_ in find_create_tables(CORE_HUBS.read_text(encoding="utf-8"))}
 multileg = {name.split(".")[-1] for name, *_ in find_create_tables(MULTILEG_SILVER.read_text(encoding="utf-8"))}
 older = {name.split(".")[-1] for name, *_ in find_create_tables((OPTION / OLDER["delta"]).read_text(encoding="utf-8"))}
 text = (OPTION / MODEL["delta"]).read_text(encoding="utf-8")
 own = {name.split(".")[-1] for name, *_ in find_create_tables(text)}
 referenced = set(re.findall(r"REFERENCES silver\.(\w+)", text))
 reference_hubs = {"hub_venue", "hub_account", "hub_desk", "hub_trader"}
 assert referenced - own == {"hub_option_order", "hub_option_instrument", "hub_cat_reporter", "hub_rfq"} | reference_hubs
 assert {"hub_option_order", "hub_option_instrument"} <= older
 assert "hub_cat_reporter" in core and "hub_rfq" in multileg and reference_hubs <= core


# ---------------------------------------------------------------------------
# 5. The four dialects hold the same tables with the same columns
# ---------------------------------------------------------------------------
def test_four_dialects_define_the_same_tables_with_the_same_columns():
 parsed = {dialect: {**parity.parse_file(OPTION / OLDER[dialect]), **parity.parse_file(OPTION / MODEL[dialect])} for dialect in MODEL}
 new = {dialect: sorted(parity.parse_file(OPTION / MODEL[dialect])) for dialect in MODEL}
 assert all(names == sorted(set(MODEL_TABLES) - {"hub_option_order"}) for names in new.values())
 assert len(MODEL_TABLES) == 15
 for table in MODEL_TABLES:
  columns = {dialect: parsed[dialect][table] for dialect in MODEL}
  assert all(c == columns["delta"] for c in columns.values()), table
  assert len(columns["delta"]) >= 6, table
 # The Delta columns are the ones the tests above read.
 delta = {**_tables(OPTION / OLDER["delta"]), **_tables(OPTION / MODEL["delta"])}
 for table in MODEL_TABLES:
  assert {name.lower() for name, *_ in delta[table]["columns"]} == parsed["delta"][table], table


# ---------------------------------------------------------------------------
# 6. The older tables are kept, and marked
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dialect", OLDER)
def test_the_superseded_tables_are_kept_and_marked(dialect):
 text = (OPTION / OLDER[dialect]).read_text(encoding="utf-8")
 tables = parity.parse_file(OPTION / OLDER[dialect])
 for table in SUPERSEDED_TABLES:
  assert table in tables, table
  create = re.search(r"^CREATE TABLE (?:IF NOT EXISTS )?silver\." + table + r" \(", text, re.M)
  before = text[:create.start()].rstrip().splitlines()[-3:]
  assert before[0].startswith("-- SUPERSEDED 2026-12-26 by ") and MODEL[dialect] in before[0], table
 # The two hubs the model uses are not marked.
 for table in ("hub_option_order", "hub_option_instrument"):
  create = re.search(r"^CREATE TABLE (?:IF NOT EXISTS )?silver\." + table + r" \(", text, re.M)
  assert "SUPERSEDED" not in "\n".join(text[:create.start()].rstrip().splitlines()[-3:]), table
 # The superseded event link still lists the retired quote codes, where the dialect lists codes at all.
 link = text[text.index("silver.link_option_event ("):]
 link = link[:link.index(";")]
 if "'MONQ'" in link:
  assert all(f"'{code}'" in link for code in RETIRED_QUOTES)


def test_no_option_ddl_file_drops_or_alters_a_table():
 for path in sorted(OPTION.glob("*.sql")):
  assert not re.search(r"^\s*(DROP|ALTER)\b", path.read_text(encoding="utf-8"), re.M | re.I), path.name
