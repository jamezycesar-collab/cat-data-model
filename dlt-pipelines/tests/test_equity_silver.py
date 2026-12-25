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

"""The equity Silver DDL against the specification extract: every equity event has a home, and every field of its table a column."""
from __future__ import annotations

import csv
import pathlib
import re
import sys

import pytest

REPO = pathlib.Path(__file__).resolve().parents[2]
SILVER = REPO / "ddl" / "equity" / "01_equity_silver_delta.sql"
DIALECTS = [REPO / "ddl" / "equity" / name for name in (
 "01_equity_silver_delta.sql", "03_equity_silver_hive.sql",
 "07_equity_silver_fabric_lakehouse.sql", "08_equity_silver_fabric_warehouse.sql")]
REQUIREMENTS = REPO / "primary-sources" / "cat_im_equity_field_requirements.csv"
CORE_HUBS = REPO / "ddl" / "dv2" / "dv2_hubs.sql"
MULTILEG_SILVER = REPO / "ddl" / "multileg" / "01_multileg_silver_delta.sql"

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

# family -> (the identifier and the key date its events' tables carry, both required)
FAMILIES = {
 "order": ("orderID", "orderKeyDate"),
 "quote": ("quoteID", "quoteKeyDate"),
 "trade": ("tradeID", "tradeKeyDate"),
 "fulfillment": ("fulfillmentID", "fillKeyDate"),
 "allocation": ("allocationID", "allocationKeyDate"),
}
KEYLESS = {"retiredFieldPosition", "reservedForFutureUse"}
# Fields that are not satellite columns under their own name, and where they are instead.
ON_THE_LINK = {"firmROEID": "firm_roe_id", "type": "event_code", "eventTimestamp": "event_timestamp"}
JSON_COLUMNS = {"aggregatedOrders": "aggregated_orders_json", "askAggregatedOrders": "ask_aggregated_orders_json",
                "bidAggregatedOrders": "bid_aggregated_orders_json"}
SIDE_PARENTS = {"buyDetails": "trade", "sellDetails": "trade", "clientDetails": "fulfillment", "firmDetails": "fulfillment"}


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
  out[name.split(".")[-1]] = {"columns": columns, "body": body, "comment": comment.group(1) if comment else ""}
 return out


@pytest.fixture(scope="module")
def silver():
 return _tables(SILVER)


@pytest.fixture(scope="module")
def extract():
 """The fields the model carries: the pinned version's, and those it retired, kept for history."""
 sys.path.insert(0, str(REPO / "guardrails"))
 import validate_field_requirements as requirements
 return requirements.model_rows(requirements.read_csv(REQUIREMENTS), requirements.read_superseded())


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
 return re.findall(r"'(ME[A-Z]+)'", table["body"][table["body"].index("CHECK (event_code IN"):])


def _cat_columns(table) -> dict[str, tuple[str, str]]:
 """{CAT field: (column, type)} from the "CAT <field>" comments of a table."""
 return {comment.split()[1].rstrip(",."): (name, data_type) for name, data_type, _nn, comment in table["columns"] if comment.startswith("CAT ")}


# ---------------------------------------------------------------------------
# 1. Every equity event belongs to exactly one family, and its family's event
# link admits it and no other
# ---------------------------------------------------------------------------
def test_every_event_has_exactly_one_family(extract):
 families = _family_of(extract)
 assert len(families) == 39
 assert {f: sum(1 for x in families.values() if x == f) for f in FAMILIES} == {
  "order": 24, "quote": 8, "trade": 2, "fulfillment": 3, "allocation": 2}


@pytest.mark.parametrize("family", FAMILIES)
def test_event_link_admits_its_family_and_no_other(silver, extract, family):
 expected = [code for code, f in _family_of(extract).items() if f == family]
 assert _checked_codes(silver[f"link_equity_{family}_event"]) == expected


# ---------------------------------------------------------------------------
# 2. The hub's key is the key the specification gives the family
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_hub_key_is_the_specifications_key(silver, family):
 identifier, key_date = FAMILIES[family]
 hub = silver[f"hub_equity_{family}"]
 names = {name: (data_type, not_null) for name, data_type, not_null, _ in hub["columns"]}
 for column, data_type in ((f"equity_{family}_bk_{identifier}", "STRING"), (f"equity_{family}_bk_keyDate", "TIMESTAMP"),
                           (f"equity_{family}_bk_symbol", "STRING"), (f"equity_{family}_bk_imid", "STRING")):
  assert names[column] == (data_type, True), column
 assert f"Business key is ({key_date}, CATReporterIMID, symbol, {identifier})" in hub["comment"]


# ---------------------------------------------------------------------------
# 3. Every field of every event's table is somewhere: on the link, in the hub,
# in the family's satellite, in a JSON column, or in a side satellite
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_every_field_of_the_familys_events_has_a_column(silver, extract, family):
 identifier, key_date = FAMILIES[family]
 families = _family_of(extract)
 satellite = silver[f"sat_equity_{family}_event_state"]
 cat = _cat_columns(satellite)
 link = {name for name, *_ in silver[f"link_equity_{family}_event"]["columns"]}
 in_hub = {identifier, key_date, "symbol"}
 missing = []
 for row in extract:
  field = row["field_name"]
  if families[row["event_code"]] != family or not row["seq"].isdigit() or field in KEYLESS:
   continue
  if field in in_hub or field in cat or field in SIDE_PARENTS:
   continue
  if field in ON_THE_LINK and ON_THE_LINK[field] in link:
   continue
  if field in JSON_COLUMNS and JSON_COLUMNS[field] in {name for name, *_ in satellite["columns"]}:
   continue
  if field == "CATReporterIMID" and "cat_reporter_imid_on_event" in {name for name, *_ in satellite["columns"]} and "cat_reporter_imid" in link:
   continue
  missing.append((row["event_code"], field))
 assert missing == []


@pytest.mark.parametrize("family", FAMILIES)
def test_satellite_holds_no_field_the_familys_events_do_not_carry(silver, extract, family):
 families = _family_of(extract)
 carried = {row["field_name"] for row in extract if families[row["event_code"]] == family and row["seq"].isdigit()}
 extra = sorted(set(_cat_columns(silver[f"sat_equity_{family}_event_state"])) - carried)
 assert extra == []


@pytest.mark.parametrize("family,parents", [("trade", ("buyDetails", "sellDetails")), ("fulfillment", ("clientDetails", "firmDetails"))])
def test_side_satellite_holds_the_fields_of_the_side_details(silver, extract, family, parents):
 families = _family_of(extract)
 expected = {row["field_name"] for row in extract
             if families[row["event_code"]] == family and row["seq"].startswith("<seq>") and row["field_name"] not in KEYLESS}
 side = silver[f"sat_equity_{family}_side"]
 assert set(_cat_columns(side)) == expected
 detail = next(comment for name, _t, _nn, comment in side["columns"] if name == "detail_field")
 assert all(parent in detail for parent in parents)
 # The parents are fields of the family's events.
 carried = {row["field_name"] for row in extract if families[row["event_code"]] == family}
 assert set(parents) <= carried


# ---------------------------------------------------------------------------
# 4. The reporter: the link carries the IMID the record was reported under and
# its hub key, both required; what the event itself gave is optional
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("family", FAMILIES)
def test_event_link_carries_the_reporter(silver, extract, family):
 link = {name: not_null for name, _t, not_null, _c in silver[f"link_equity_{family}_event"]["columns"]}
 assert link["cat_reporter_imid"] and link["cat_reporter_hk"] and link["firm_roe_id"] and link["event_date"]
 satellite = {name: not_null for name, _t, not_null, _c in silver[f"sat_equity_{family}_event_state"]["columns"]}
 assert satellite["cat_reporter_imid_on_event"] is False
 # The specification makes CATReporterIMID optional on every equity event.
 keys = {row["include_key"] for row in extract if row["field_name"] == "CATReporterIMID" and row["seq"].isdigit()}
 assert keys == {"O"}


def test_tables_referenced_outside_the_file_exist():
 core = {name.split(".")[-1] for name, *_ in find_create_tables(CORE_HUBS.read_text(encoding="utf-8"))}
 multileg = {name.split(".")[-1] for name, *_ in find_create_tables(MULTILEG_SILVER.read_text(encoding="utf-8"))}
 own = {name.split(".")[-1] for name, *_ in find_create_tables(SILVER.read_text(encoding="utf-8"))}
 referenced = set(re.findall(r"REFERENCES silver\.(\w+)", SILVER.read_text(encoding="utf-8")))
 reference_hubs = {"hub_instrument", "hub_venue", "hub_account", "hub_desk", "hub_trader"}
 assert referenced - own == {"hub_cat_reporter", "hub_rfq"} | reference_hubs
 assert "hub_cat_reporter" in core and "hub_rfq" in multileg
 # What an event refers to in the firm's reference data: each is a hub of the core Silver model.
 assert reference_hubs <= core


# ---------------------------------------------------------------------------
# 5. The four dialect files hold the same tables
# ---------------------------------------------------------------------------
def test_four_dialects_define_the_same_tables():
 names = [sorted(name.split(".")[-1] for name, *_ in find_create_tables(path.read_text(encoding="utf-8"))) for path in DIALECTS]
 assert len(names[0]) == 19
 assert all(n == names[0] for n in names)
