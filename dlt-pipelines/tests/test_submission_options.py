# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Simple option events in the submission files: the four sources, their side details, and the option side rules.

CAT IM Tech Specs v4.2.0r4. Simple option events: Section 5.1 (PDF pp.194-264).
Option Trade: Section 5.1.10 (PDF pp.248-250). Option Order Fulfillment, its
supplement and its amendment: Section 5.1.11 (PDF pp.251-257).
fulfillmentLinkType: Table 150 (PDF p.376) and Appendix G (PDF p.420). The
side-detail errors 2108, 2115 and 2121 to 2125: Appendix E (PDF pp.390-391).

These tests need no Spark: they give the generator rows as Gold holds them.
"""
from __future__ import annotations

import bz2
import csv
import datetime
import importlib.util
import json
import pathlib
import sys
from zoneinfo import ZoneInfo

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from cat_rows import EVENT_DAY, TIMESTAMP, expected_record, full_row, mapping_rows, spec_fields  # noqa: E402

REPO = pathlib.Path(__file__).resolve().parents[2]
GENERATOR = REPO / "ddl" / "gold" / "07_submission_generator.py"
EXTRACT = REPO / "primary-sources" / "cat_im_option_field_requirements.csv"
SUPERSEDED = REPO / "primary-sources" / "cat_im_field_requirements_superseded.csv"
RUN_AT = datetime.datetime(2026, 12, 9, 18, 5, 7, 123456, tzinfo=ZoneInfo("America/New_York"))

ORDERS, TRADES = "fact_option_order_events", "fact_option_trade_events"
FULFILLMENTS, ALLOCATIONS = "fact_option_fulfillment_events", "fact_option_allocation_events"
SOURCE_OF = {ORDERS: "option_order_events", TRADES: "option_trade_events",
             FULFILLMENTS: "option_fulfillment_events", ALLOCATIONS: "option_allocation_events"}
OPTION_SOURCES = tuple(SOURCE_OF.values())
EARLIER_SOURCES = ("equity_order_events", "equity_quote_events", "equity_trade_events", "equity_fulfillment_events",
                   "equity_allocation_events", "multileg_order_events")
RETIRED_QUOTES = ["MONQ", "MORQ", "MOQR", "MOQC", "MOQM"]
EQUITY_ONLY_LINK_TYPES = ["Y", "YS", "YP", "YE", "FOR"]


def _extract() -> list[dict]:
    with EXTRACT.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _table_of() -> dict[str, str]:
    """{event code: the Gold fact that holds it}, from the key its table carries."""
    keys = {"orderID": ORDERS, "tradeID": TRADES, "fulfillmentID": FULFILLMENTS, "allocationID": ALLOCATIONS}
    top: dict[str, dict] = {}
    for row in _extract():
        if row["seq"].isdigit():
            top.setdefault(row["event_code"], {})[row["field_name"]] = row["include_key"]
    return {event: next(table for key, table in keys.items() if fields.get(key) == "R") for event, fields in top.items()}


TABLE_OF = _table_of()
EVENTS = list(TABLE_OF)


@pytest.fixture(scope="module")
def generator():
    spec = importlib.util.spec_from_file_location("submission_generator_options_under_test", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def mappings(generator):
    return generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")


# ---------------------------------------------------------------- rows as Gold holds them

ORDER_SIDE = {"orderKeyDate": TIMESTAMP, "orderID": "ORD1"}
ACCOUNT_SIDE = {"firmDesignatedID": "MM1", "accountHolderType": "O"}


def option_row(event, n=1, **values):
    """A Gold row of the event's fact with every field of its table, and the row key its sides are tied by."""
    table = TABLE_OF[event]
    keys = {TRADES: {"option_trade_event_sk": f"{event}-{n}"}, FULFILLMENTS: {"option_fulfillment_event_sk": f"{event}-{n}"}}.get(table, {})
    row = full_row(table, event, n, **keys)
    if event == "MOOT":
        row["side_details_ind"] = "BUY"            # cat_rows gives every trade NA; an Option Trade is one-sided
    if event in ("MOOF", "MOFA"):
        row["fulfillment_link_type"] = "O"         # cat_rows gives every fulfillment the equity value Y
    row.update(values)
    return row


def side(event_row, field, **values):
    """A row of fact_option_trade_sides or fact_option_fulfillment_sides."""
    key = "option_trade_event_sk" if "option_trade_event_sk" in event_row else "option_fulfillment_event_sk"
    row = {key: event_row[key], "cat_event_code": event_row["cat_event_code"], "detail_field": field}
    row.update(values)
    return row


def with_order(event_row, field, side_code, **values):
    return side(event_row, field, order_key_date=TIMESTAMP, order_id="ORD1", side=side_code, **values)


def with_account(event_row, field, side_code, **values):
    return side(event_row, field, firm_designated_id="MM1", account_holder_type="O", side=side_code, **values)


def sound_details(event_row) -> tuple[list[dict], dict]:
    """The side rows a sound record of the event has, and the detail fields they should give."""
    event = event_row["cat_event_code"]
    if event == "MOOT":
        return [with_order(event_row, "buyDetails", "B")], {"buyDetails": [dict(ORDER_SIDE, side="B")]}
    if event in ("MOOF", "MOFA"):
        return ([with_order(event_row, "clientDetails", "B"), with_order(event_row, "firmDetails", "SL")],
                {"clientDetails": [dict(ORDER_SIDE, side="B")], "firmDetails": [dict(ORDER_SIDE, side="SL")]})
    if event == "MOOFS":
        return ([with_order(event_row, "firmDetails", "SL", quantity=3)], {"firmDetails": [dict(ORDER_SIDE, side="SL", quantity=3)]})
    return [], {}


def run(generator, mappings, tmp_path, rows, details=None, **options):
    return generator.generate_order_event_files(rows, "SUBID", RUN_AT, mappings, tmp_path, details_by_source=details, **options)


def records(path) -> list[dict]:
    return [json.loads(line) for line in bz2.open(path, "rt", encoding="utf-8").read().splitlines()]


def one_record(generator, mappings, tmp_path, row, detail_rows=()):
    source = SOURCE_OF[TABLE_OF[row["cat_event_code"]]]
    [written] = run(generator, mappings, tmp_path, {source: [row]}, {source: list(detail_rows)} if detail_rows else None)
    [record] = records(written.path)
    return record


def problems(generator, mappings, tmp_path, row, detail_rows=(), source=None) -> str:
    """What the generator says is wrong with one record. The run stops and no file is written."""
    source = source or SOURCE_OF[TABLE_OF[row["cat_event_code"]]]
    with pytest.raises(generator.IncompleteRecordsError) as error:
        run(generator, mappings, tmp_path, {source: [row]}, {source: list(detail_rows)} if detail_rows else None)
    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []
    assert "No file was written" in str(error.value)
    [(listed_source, _reporter, roe, text)] = error.value.records
    assert (listed_source, roe) == (source, row["firm_roe_id"])
    return text


def expected(event, n=1, **details) -> dict:
    record = expected_record(TABLE_OF[event], event, n, **details)
    if event == "MOOT":
        record["sideDetailsInd"] = "BUY"
    if event in ("MOOF", "MOFA"):
        record["fulfillmentLinkType"] = "O"
    return record


# ---------------------------------------------------------------- 1. the four sources

def test_the_four_option_sources_follow_the_earlier_six(generator):
    assert generator.IM_SOURCES == EARLIER_SOURCES + OPTION_SOURCES
    for table, source in SOURCE_OF.items():
        assert generator.source_table(source) == table and generator.source_file_kind(source) == "OrderEvents"
    # The superseded option facts are not sources.
    tables = {table for table, _kind in generator.SOURCES.values()}
    assert not {"fact_option_executions", "fact_option_allocations"} & tables
    assert generator.DETAIL_TABLES["option_trade_events"] == (
        "fact_option_trade_sides", "option_trade_event_sk", "detail_field", ("buyDetails", "sellDetails"), None)
    assert generator.DETAIL_TABLES["option_fulfillment_events"] == (
        "fact_option_fulfillment_sides", "option_fulfillment_event_sk", "detail_field", ("clientDetails", "firmDetails"), None)


def test_the_thirty_events_are_the_events_of_the_four_facts():
    assert len(EVENTS) == 30
    assert {table: sum(1 for t in TABLE_OF.values() if t == table) for table in SOURCE_OF} == {
        ORDERS: 24, TRADES: 1, FULFILLMENTS: 3, ALLOCATIONS: 2}
    # The field mapping lists each event on its fact, and on no other option fact.
    for event, table in TABLE_OF.items():
        mapped = {m["gold_table"] for m in mapping_rows() if m["gold_table"] in SOURCE_OF and event in m["cat_event_codes"].split(",")}
        assert mapped == {table}, event


def test_the_requirements_are_also_read_from_the_option_extract(generator):
    assert "cat_im_option_field_requirements.csv" in generator.FIELD_REQUIREMENT_FILES
    requirements = generator.load_field_requirements()
    rows = _extract()
    for event in EVENTS:
        required = [r["field_name"] for r in rows if r["event_code"] == event and r["seq"].isdigit() and r["include_key"] == "R"]
        assert list(requirements[event].required) == required, event
        assert "optionID" in required and "symbol" not in required
    assert requirements["MOOT"].parents == ("buyDetails", "sellDetails")
    assert requirements["MOOT"].nested_required == {"buyDetails": ("side",), "sellDetails": ("side",)}
    assert requirements["MOOFS"].nested_required == {"firmDetails": ("orderKeyDate", "orderID", "side", "quantity")}
    # The amendment has no sub-table of its own: its rows refer to Table 87, the sub-table of MOOF (PDF p.257).
    assert generator.SIDE_DETAILS_BY_REFERENCE["MOFA"] == "MOOF"
    assert not [r for r in rows if r["event_code"] == "MOFA" and not r["seq"].isdigit()]
    assert requirements["MOFA"].nested_required == requirements["MOOF"].nested_required == {"clientDetails": ("side",), "firmDetails": ("side",)}
    assert requirements["MOFA"].parents == ("clientDetails", "firmDetails")
    # No option event has a retired field: v4.2.0 retired whole option events, not fields of the ones that remain.
    assert not [event for event in EVENTS if requirements[event].retired]


# ---------------------------------------------------------------- 2. every field of every event, in its JSON type

@pytest.mark.parametrize("event", EVENTS)
def test_every_field_of_the_events_table_is_written_in_its_json_type(generator, mappings, tmp_path, event):
    row = option_row(event)
    detail_rows, details = sound_details(row)
    record = one_record(generator, mappings, tmp_path, row, detail_rows)
    assert record == expected(event, **details)
    # Every field of the specification's table of the event is in the record, bar a side the record does not have.
    absent = set(spec_fields(event)) - set(record)
    assert absent <= {"sellDetails"}, absent
    assert record["type"] == event and record["optionID"] == "X" and "symbol" not in record
    # JSON types: a number is a number, a flag a boolean, a timestamp and a date as CAT writes them.
    assert record["eventTimestamp"] == TIMESTAMP and record["errorROEID"] == 12345678
    for name, value in record.items():
        if name.endswith(("Flag", "Ind")) and name not in ("sideDetailsInd", "representativeInd", "openCloseIndicator"):
            assert isinstance(value, (bool, str)), name
    if "quantity" in record:
        assert record["quantity"] == 12 and not isinstance(record["quantity"], str)
    if "timeInForce" in record:
        assert record["timeInForce"] == {"DAY": 20260306}
    if "handlingInstructions" in record:
        assert record["handlingInstructions"] == {"AOK": True, "DISP": 10}
    if "aggregatedOrders" in record:
        assert record["aggregatedOrders"] == [{"orderID": "AGG1", "orderKeyDate": "20260306T000000", "quantity": 800}]


def test_the_typed_fields_of_the_option_events_are_the_ones_the_generator_knows(generator):
    # Every numeric field of an option row of the mapping has a CAT number type, and every date is a CAT date.
    option = [m for m in mapping_rows() if m["gold_table"].startswith("fact_option_")]
    assert len(option) == 137
    for m in option:
        if m["data_type"] in ("DECIMAL", "BIGINT", "INT"):
            assert m["cat_json_field"] in generator.CAT_NUMBER_FIELDS, m["cat_json_field"]
        if m["data_type"] == "DATE":
            assert m["cat_json_field"] in generator.CAT_DATE_FIELDS, m["cat_json_field"]
    fields = {m["cat_json_field"] for m in option}
    assert {"timeInForce", "handlingInstructions"} <= fields & set(generator.CAT_NAME_VALUE_FIELDS)
    assert "aggregatedOrders" in fields and "aggregatedOrders" in generator.CAT_AGGREGATED_ORDERS_FIELDS


def test_an_order_type_cat_does_not_have_stops_the_run_for_an_option_order_too(generator, mappings, tmp_path):
    row = option_row("MONO", order_type="STOP")
    with pytest.raises(generator.OrderTypeError) as error:
        run(generator, mappings, tmp_path, {"option_order_events": [row]})
    assert error.value.records == [("option_order_events", "ABCD", row["firm_roe_id"], "order type 'STOP'")]
    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []


# ---------------------------------------------------------------- 3. side details from the two side tables

def test_a_trade_is_written_with_the_side_it_names(generator, mappings, tmp_path):
    row = option_row("MOOT")
    record = one_record(generator, mappings, tmp_path / "buy", row, [with_order(row, "buyDetails", "B")])
    assert record["buyDetails"] == [dict(ORDER_SIDE, side="B")] and "sellDetails" not in record
    row = option_row("MOOT", side_details_ind="SELL")
    record = one_record(generator, mappings, tmp_path / "sell", row, [with_order(row, "sellDetails", "SL", originating_imid="123:ORIG")])
    assert record["sellDetails"] == [dict(ORDER_SIDE, side="SL", originatingIMID="123:ORIG")] and "buyDetails" not in record


def test_a_fulfillment_is_written_with_its_client_and_firm_details(generator, mappings, tmp_path):
    row = option_row("MOOF")
    detail_rows, details = sound_details(row)
    record = one_record(generator, mappings, tmp_path / "f", row, detail_rows)
    assert (record["clientDetails"], record["firmDetails"]) == (details["clientDetails"], details["firmDetails"])
    # The supplement has firm details only, with their quantity as a number.
    row = option_row("MOOFS")
    record = one_record(generator, mappings, tmp_path / "s", row, sound_details(row)[0])
    assert record["firmDetails"] == [dict(ORDER_SIDE, side="SL", quantity=3)] and "clientDetails" not in record


def test_side_rows_go_to_the_event_whose_key_they_carry(generator, mappings, tmp_path):
    first, second = option_row("MOOT", 1), option_row("MOOT", 2, side_details_ind="SELL")
    sides = [with_order(second, "sellDetails", "SL"), with_order(first, "buyDetails", "B")]
    [written] = run(generator, mappings, tmp_path, {"option_trade_events": [first, second]}, {"option_trade_events": sides})
    one, two = records(written.path)
    assert "buyDetails" in one and "sellDetails" not in one and "sellDetails" in two and "buyDetails" not in two


def test_side_rows_that_are_not_the_events_are_refused(generator, mappings, tmp_path):
    # The supplement's table has firmDetails only (Table 88): a client side is not a detail field of it.
    row = option_row("MOOFS")
    detail_rows = sound_details(row)[0] + [with_order(row, "clientDetails", "B")]
    assert problems(generator, mappings, tmp_path / "a", row, detail_rows) == "'clientDetails' is not a detail field of MOOFS"
    # A side is limited to one set of details (Tables 85 and 87).
    row = option_row("MOOT")
    two = [with_order(row, "buyDetails", "B"), with_order(row, "buyDetails", "B")]
    assert "buyDetails has 2 sets of details; a side is limited to 1" in problems(generator, mappings, tmp_path / "b", row, two)
    # A side that lacks a field its sub-table requires.
    row = option_row("MOOFS")
    short = [side(row, "firmDetails", order_key_date=TIMESTAMP, order_id="ORD1", side="SL")]
    assert problems(generator, mappings, tmp_path / "c", row, short) == "missing firmDetails.quantity"


# ---------------------------------------------------------------- 4. the Option Trade (Section 5.1.10)

def test_an_option_trade_names_one_side_and_gives_only_that_side(generator, mappings, tmp_path):
    for n, (indicator, wanted, barred, code, other) in enumerate((("BUY", "buyDetails", "sellDetails", "B", "SL"),
                                                                  ("SELL", "sellDetails", "buyDetails", "SL", "B"))):
        row = option_row("MOOT", side_details_ind=indicator)
        named, unnamed = with_order(row, wanted, code), with_order(row, barred, other)
        assert one_record(generator, mappings, tmp_path / f"ok{n}", row, [named])[wanted] == [dict(ORDER_SIDE, side=code)]
        assert problems(generator, mappings, tmp_path / f"none{n}", row) == f"sideDetailsInd is {indicator}, and {wanted} are not given"
        assert problems(generator, mappings, tmp_path / f"both{n}", row, [named, unnamed]) == f"sideDetailsInd is {indicator}, and {barred} are given"
        assert problems(generator, mappings, tmp_path / f"wrong{n}", row, [unnamed]) == (
            f"sideDetailsInd is {indicator}, and {wanted} are not given; sideDetailsInd is {indicator}, and {barred} are given")


def test_an_option_trade_is_never_reported_with_both_sides(generator, mappings, tmp_path):
    # The Option Trade "is one-sided" (PDF p.248). NA is the value an equity trade gives with both of its sides.
    row = option_row("MOOT", side_details_ind="NA")
    both = [with_order(row, "buyDetails", "B"), with_order(row, "sellDetails", "SL")]
    message = "sideDetailsInd is NA: an Option Trade is one-sided, and its sideDetailsInd is BUY or SELL"
    assert problems(generator, mappings, tmp_path / "a", row, both) == message
    assert problems(generator, mappings, tmp_path / "b", row, both[:1]) == message
    # An equity trade with NA and both sides is written, as before.
    equity = full_row("fact_equity_trade_events", "MEOT", equity_trade_event_sk="T1")
    sides = [{"equity_trade_event_sk": "T1", "cat_event_code": "MEOT", "detail_field": name, "order_key_date": TIMESTAMP,
              "order_id": "ORD1", "side": code} for name, code in (("buyDetails", "B"), ("sellDetails", "SL"))]
    [written] = run(generator, mappings, tmp_path / "c", {"equity_trade_events": [equity]}, {"equity_trade_events": sides})
    assert records(written.path)[0]["sideDetailsInd"] == "NA"


def test_an_option_trade_is_manual(generator, mappings, tmp_path):
    # Table 84, row 10 (PDF p.249): "Must be marked as 'true'."
    row = option_row("MOOT")
    assert one_record(generator, mappings, tmp_path / "a", row, [with_order(row, "buyDetails", "B")])["manualFlag"] is True
    row = option_row("MOOT", manual_flag=False)
    assert problems(generator, mappings, tmp_path / "b", row, [with_order(row, "buyDetails", "B")]) == "manualFlag is not true: on an Option Trade it must be"
    # Left out, it is a required field that is missing, and is reported as that alone.
    row = option_row("MOOT", manual_flag=None)
    assert problems(generator, mappings, tmp_path / "c", row, [with_order(row, "buyDetails", "B")]) == "missing manualFlag"
    # The rule is the Option Trade's: an option fulfillment may be electronic.
    row = option_row("MOOF", manual_flag=False)
    assert one_record(generator, mappings, tmp_path / "d", row, sound_details(row)[0])["manualFlag"] is False


def test_a_side_of_an_option_trade_has_an_order_or_an_account_never_both_nor_neither(generator, mappings, tmp_path):
    # Table 85 (PDF p.250): "When orderID is populated, firmDesignatedID must be blank. When orderID is blank,
    # firmDesignatedID must be populated."
    row = option_row("MOOT")
    assert one_record(generator, mappings, tmp_path / "order", row, [with_order(row, "buyDetails", "B")])["buyDetails"] == [dict(ORDER_SIDE, side="B")]
    market_maker = option_row("MOOT", capacity="P")
    record = one_record(generator, mappings, tmp_path / "account", market_maker, [with_account(market_maker, "buyDetails", "B")])
    assert record["buyDetails"] == [dict(ACCOUNT_SIDE, side="B")]
    both = [with_order(market_maker, "buyDetails", "B", firm_designated_id="MM1", account_holder_type="O")]
    assert problems(generator, mappings, tmp_path / "both", market_maker, both) == "buyDetails has both firmDesignatedID and orderID"
    neither = [side(row, "buyDetails", side="B")]
    assert problems(generator, mappings, tmp_path / "neither", row, neither) == (
        "buyDetails has neither orderID nor firmDesignatedID: a side of an Option Trade has one of them")
    # An orderID comes with its orderKeyDate, and an FDID with its accountHolderType, as on an equity side.
    no_date = [side(row, "buyDetails", order_id="ORD1", side="B")]
    assert problems(generator, mappings, tmp_path / "date", row, no_date) == "missing buyDetails.orderKeyDate, required when orderID is given"
    no_type = [side(market_maker, "buyDetails", firm_designated_id="MM1", side="B")]
    assert problems(generator, mappings, tmp_path / "type", market_maker, no_type) == (
        "missing buyDetails.accountHolderType, required when firmDesignatedID is given")


def test_the_capacity_is_principal_when_a_side_gives_an_account(generator, mappings, tmp_path):
    # Table 84, row 16, and Table 85: "The capacity must be 'P' when firmDesignatedID field is populated."
    for n, capacity in enumerate(("A", "R", "X")):
        row = option_row("MOOT", capacity=capacity)
        assert problems(generator, mappings, tmp_path / f"no{n}", row, [with_account(row, "buyDetails", "B")]) == (
            f"capacity is {capacity}, and a side gives a firmDesignatedID: capacity must be P then")
        # With an order on the side, any capacity is written.
        assert one_record(generator, mappings, tmp_path / f"ok{n}", row, [with_order(row, "buyDetails", "B")])["capacity"] == capacity
    row = option_row("MOOT", capacity="P", side_details_ind="SELL")
    assert one_record(generator, mappings, tmp_path / "p", row, [with_account(row, "sellDetails", "SL")])["capacity"] == "P"


# ---------------------------------------------------------------- 5. fulfillmentLinkType on MOOF and MOFA (Table 150)

LINK_EVENTS = ["MOOF", "MOFA"]


def _fulfillment(event, link, firm=None, client=True, **values):
    row = option_row(event, fulfillment_link_type=link, **values)
    detail_rows = [with_order(row, "clientDetails", "B")] if client else []
    if firm == "order":
        detail_rows.append(with_order(row, "firmDetails", "SL"))
    elif firm == "account":
        detail_rows.append(with_account(row, "firmDetails", "SL"))
    elif firm is not None:
        detail_rows.append(side(row, "firmDetails", side="SL", **firm))
    return row, detail_rows


@pytest.mark.parametrize("event", LINK_EVENTS)
@pytest.mark.parametrize("link", ["O", "OML"])
def test_o_and_oml_need_the_order_of_the_firm_side(generator, mappings, tmp_path, event, link):
    row, detail_rows = _fulfillment(event, link, "order")
    record = one_record(generator, mappings, tmp_path / "ok", row, detail_rows)
    assert record["fulfillmentLinkType"] == link and record["firmDetails"] == [dict(ORDER_SIDE, side="SL")]
    # OML is an inference from Table 150, and the refusal says so; O is the specification's own word.
    note = " [INFERRED: Table 150 says the orderID in the firmDetails is that of a Multi-Leg New Order]" if link == "OML" else ""
    row, detail_rows = _fulfillment(event, link, "account")
    assert problems(generator, mappings, tmp_path / "account", row, detail_rows) == f"fulfillmentLinkType is {link}, and firmDetails.orderID is not given{note}"
    row, detail_rows = _fulfillment(event, link)
    if event == "MOFA":
        # On an amendment the side details are "Required if changed" (Table 90, PDF p.257).
        assert "firmDetails" not in one_record(generator, mappings, tmp_path / "amend", row, detail_rows)
    else:
        assert problems(generator, mappings, tmp_path / "none", row, detail_rows) == (
            f"fulfillmentLinkType is {link}, and firmDetails are not given: their orderID is required{note}")


def test_the_inference_about_oml_is_marked_in_the_code(generator):
    assert set(generator.OPTION_LINK_TYPES_WITH_FIRM_ORDER) == {"O", "OML"}
    assert generator.OPTION_LINK_TYPES_WITH_FIRM_ORDER["O"] == "" and "INFERRED" in generator.OPTION_LINK_TYPES_WITH_FIRM_ORDER["OML"]
    source = GENERATOR.read_text(encoding="utf-8")
    note = source[source.index("#     'OML' \"must be used"):source.index("#     On an amendment the side details are \"Required if changed\" (Table 90")]
    assert "[INFERRED]" in note and "does not say \"required\" of it" in note


@pytest.mark.parametrize("event", LINK_EVENTS)
def test_os_has_no_firm_details(generator, mappings, tmp_path, event):
    row, detail_rows = _fulfillment(event, "OS")
    record = one_record(generator, mappings, tmp_path / "ok", row, detail_rows)
    assert record["fulfillmentLinkType"] == "OS" and "firmDetails" not in record
    for n, firm in enumerate(("order", "account")):
        row, detail_rows = _fulfillment(event, "OS", firm)
        assert problems(generator, mappings, tmp_path / f"no{n}", row, detail_rows) == (
            "fulfillmentLinkType is OS, and firmDetails are given: with OS they go in MOOFS events")


@pytest.mark.parametrize("event", LINK_EVENTS)
@pytest.mark.parametrize("link", ["OE", "OME"])
def test_oe_and_ome_need_the_firm_account_and_its_type(generator, mappings, tmp_path, event, link):
    row, detail_rows = _fulfillment(event, link, "account")
    record = one_record(generator, mappings, tmp_path / "ok", row, detail_rows)
    assert record["fulfillmentLinkType"] == link and record["firmDetails"] == [dict(ACCOUNT_SIDE, side="SL")]
    row, detail_rows = _fulfillment(event, link, "order")
    assert problems(generator, mappings, tmp_path / "order", row, detail_rows) == (
        f"fulfillmentLinkType is {link}, and firmDetails.firmDesignatedID and firmDetails.accountHolderType are not given")
    row, detail_rows = _fulfillment(event, link, {"firm_designated_id": "MM1"})
    assert problems(generator, mappings, tmp_path / "type", row, detail_rows) == (
        f"fulfillmentLinkType is {link}, and firmDetails.accountHolderType is not given; "
        "missing firmDetails.accountHolderType, required when firmDesignatedID is given")
    row, detail_rows = _fulfillment(event, link)
    if event == "MOFA":
        assert "firmDetails" not in one_record(generator, mappings, tmp_path / "amend", row, detail_rows)
    else:
        assert problems(generator, mappings, tmp_path / "none", row, detail_rows) == (
            f"fulfillmentLinkType is {link}, and firmDetails are not given: the FDID of the firm account and its accountHolderType are required")


@pytest.mark.parametrize("event", LINK_EVENTS)
@pytest.mark.parametrize("link", EQUITY_ONLY_LINK_TYPES)
def test_an_equity_only_value_is_refused_on_an_option_fulfillment(generator, mappings, tmp_path, event, link):
    # Appendix G (PDF p.420) lists Y, YS, YP, YE and FOR under "Allowed Values for Equity Events".
    row, detail_rows = _fulfillment(event, link, "order")
    assert problems(generator, mappings, tmp_path, row, detail_rows) == (
        f"fulfillmentLinkType is {link}, a value of equity events only: an option fulfillment has O, OS, OE, OML or OME")


def test_the_equity_fulfillment_rules_stand_as_they_were(generator, mappings, tmp_path):
    assert generator.EQUITY_ONLY_LINK_TYPES == tuple(EQUITY_ONLY_LINK_TYPES)
    assert generator.LINK_TYPE_EVENTS == {"MEOF", "MEFA"} and generator.OPTION_LINK_TYPE_EVENTS == {"MOOF", "MOFA"}
    assert generator.RESTATES_DETAILS_IF_CHANGED == {"MEFA", "MOFA"}
    # Y on an equity fulfillment is written, with the firm side's order.
    row = full_row("fact_equity_fulfillment_events", "MEOF", equity_fulfillment_event_sk="F1")
    sides = [{"equity_fulfillment_event_sk": "F1", "cat_event_code": "MEOF", "detail_field": name, "order_key_date": TIMESTAMP,
              "order_id": "ORD1", "side": code} for name, code in (("clientDetails", "B"), ("firmDetails", "SL"))]
    [written] = run(generator, mappings, tmp_path, {"equity_fulfillment_events": [row]}, {"equity_fulfillment_events": sides})
    assert records(written.path)[0]["fulfillmentLinkType"] == "Y"


# ---------------------------------------------------------------- 6. the side rules options share with equity

@pytest.mark.parametrize("event", LINK_EVENTS)
def test_the_client_side_names_its_order_and_no_account(generator, mappings, tmp_path, event):
    # Errors 2121 to 2125 (PDF p.391) name no product.
    row = option_row(event)
    firm = with_order(row, "firmDetails", "SL")
    assert problems(generator, mappings, tmp_path / "a", row, [side(row, "clientDetails", side="B"), firm]) == (
        "missing clientDetails.orderID, clientDetails.orderKeyDate")
    assert problems(generator, mappings, tmp_path / "b", row, [side(row, "clientDetails", order_id="ORD1", side="B"), firm]) == (
        "missing clientDetails.orderKeyDate")
    with_fdid = with_order(row, "clientDetails", "B", firm_designated_id="CUST1", account_holder_type="A")
    assert problems(generator, mappings, tmp_path / "c", row, [with_fdid, firm]) == (
        "clientDetails has firmDesignatedID and accountHolderType, which must be blank on the client side")
    # A side that lacks its side code: the one field Table 87 requires of every side.
    assert problems(generator, mappings, tmp_path / "d", row, [side(row, "clientDetails", order_key_date=TIMESTAMP, order_id="ORD1"), firm]) == (
        "missing clientDetails.side")


def test_a_firm_side_of_a_fulfillment_has_an_order_or_an_account_not_both(generator, mappings, tmp_path):
    row = option_row("MOOF", fulfillment_link_type="OE")
    both = with_order(row, "firmDetails", "SL", firm_designated_id="MM1", account_holder_type="O")
    assert problems(generator, mappings, tmp_path / "a", row, [with_order(row, "clientDetails", "B"), both]) == (
        "firmDetails has both firmDesignatedID and orderID")
    row = option_row("MOOF")
    no_date = side(row, "firmDetails", order_id="ORD1", side="SL")
    assert problems(generator, mappings, tmp_path / "b", row, [with_order(row, "clientDetails", "B"), no_date]) == (
        "missing firmDetails.orderKeyDate, required when orderID is given")


# ---------------------------------------------------------------- 7. one file, the earlier events unchanged, and a bad record stops the run

def _earlier_rows() -> tuple[dict, dict]:
    """A row of each earlier kind (an equity order, quote, trade, fulfillment and allocation, and a multi-leg order) with its details."""
    trade = full_row("fact_equity_trade_events", "MEOT", equity_trade_event_sk="T1")
    fulfillment = full_row("fact_equity_fulfillment_events", "MEOF", equity_fulfillment_event_sk="F1")
    multileg = full_row("fact_multileg_order_events", "MLNO", multileg_order_event_sk="M1")
    rows = {
        "equity_order_events": [full_row("fact_equity_order_events", "MENO"), full_row("fact_equity_order_events", "MEOC", 2)],
        # The firm's own quote: one that represents no customer order (see test_submission_quotes.py).
        "equity_quote_events": [full_row("fact_equity_quote_events", "MENQ", representative_quote_ind=None,
                                         ask_aggregated_orders_json=None, bid_aggregated_orders_json=None)],
        "equity_trade_events": [trade],
        "equity_fulfillment_events": [fulfillment],
        "equity_allocation_events": [full_row("fact_equity_allocation_events", "MEPA")],
        "multileg_order_events": [multileg],
    }
    def equity_side(key, event, name, code):
        return {key: {"T": "T1", "F": "F1"}[key[7].upper()], "cat_event_code": event, "detail_field": name,
                "order_key_date": TIMESTAMP, "order_id": "ORD1", "side": code}
    details = {
        "equity_trade_events": [equity_side("equity_trade_event_sk", "MEOT", "buyDetails", "B"),
                                equity_side("equity_trade_event_sk", "MEOT", "sellDetails", "SL")],
        "equity_fulfillment_events": [equity_side("equity_fulfillment_event_sk", "MEOF", "clientDetails", "B"),
                                      equity_side("equity_fulfillment_event_sk", "MEOF", "firmDetails", "SL")],
        "multileg_order_events": [dict(multileg_order_event_sk="M1", leg_seq=1, leg_symbol="XYZ", leg_side="SL", leg_ratio_quantity=100),
                                  dict(multileg_order_event_sk="M1", leg_seq=2, leg_option_id="XYZ   261218C00100000",
                                       leg_open_close_indicator="O", leg_side="B", leg_ratio_quantity=1)],
    }
    return rows, details


def _option_rows() -> tuple[dict, dict]:
    rows, details = {source: [] for source in OPTION_SOURCES}, {"option_trade_events": [], "option_fulfillment_events": []}
    for event in EVENTS:
        row = option_row(event)
        source = SOURCE_OF[TABLE_OF[event]]
        rows[source].append(row)
        if source in details:
            details[source].extend(sound_details(row)[0])
    return rows, details


def _lines(path) -> list[str]:
    return bz2.open(path, "rt", encoding="utf-8").read().splitlines()


def test_equity_multileg_and_option_events_go_in_one_file_and_the_earlier_records_are_unchanged(generator, mappings, tmp_path):
    earlier_rows, earlier_details = _earlier_rows()
    option_rows, option_details = _option_rows()
    [before] = run(generator, mappings, tmp_path / "before", earlier_rows, earlier_details)
    [together] = run(generator, mappings, tmp_path / "together", {**earlier_rows, **option_rows}, {**earlier_details, **option_details})
    # One file for the reporter, of the one File Kind, named as the run of the earlier sources alone is.
    assert together.path.name == before.path.name == "SUBID_ABCD_20261209_R180507123456_OrderEvents_000001.json.bz2"
    assert before.sources == EARLIER_SOURCES and together.sources == EARLIER_SOURCES + OPTION_SOURCES
    lines = _lines(together.path)
    # The records of the earlier sources are the same lines, byte for byte, in the same order, and come first.
    assert lines[:before.record_count] == _lines(before.path) and before.record_count == 7
    # Then the 30 option events, in the order of their sources.
    option_lines = [json.loads(line) for line in lines[before.record_count:]]
    assert [r["type"] for r in option_lines] == [row["cat_event_code"] for source in OPTION_SOURCES for row in option_rows[source]]
    assert together.record_count == 7 + 30 and sorted(r["type"] for r in option_lines) == sorted(EVENTS)
    assert all("optionID" in r and r["CATReporterIMID"] == "ABCD" for r in option_lines)
    # The option sources alone give the same 30 lines.
    [alone] = run(generator, mappings, tmp_path / "alone", option_rows, option_details)
    assert _lines(alone.path) == lines[before.record_count:] and alone.sources == OPTION_SOURCES


def test_what_the_earlier_events_require_is_what_it_was(generator):
    # The requirements of the 58 earlier events are read from their own two extracts, as before the option one was added.
    requirements = generator.load_field_requirements()
    assert len(requirements) == 39 + 19 + 30
    for name in generator.FIELD_REQUIREMENT_FILES[:2]:
        with (REPO / "primary-sources" / name).open(newline="", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        for event in {r["event_code"] for r in rows}:
            assert not event.startswith("MO")
            required = [r["field_name"] for r in rows if r["event_code"] == event and r["seq"].isdigit() and r["include_key"] == "R"]
            assert list(requirements[event].required) == required, event
    assert sum(1 for event in requirements if not event.startswith("MO")) == 58
    assert requirements["MEFA"].nested_required == requirements["MEOF"].nested_required == {"clientDetails": ("side",), "firmDetails": ("side",)}


def test_a_record_that_breaks_a_rule_stops_the_run_and_no_file_is_written(generator, mappings, tmp_path):
    earlier_rows, earlier_details = _earlier_rows()
    option_rows, option_details = _option_rows()
    # One option trade among the 37 sound records says NA.
    bad = option_row("MOOT", 2, side_details_ind="NA")
    option_rows["option_trade_events"].append(bad)
    option_details["option_trade_events"].append(with_order(bad, "buyDetails", "B"))
    # And one option order lacks its optionID.
    no_option = option_row("MONO", 2, option_id=None)
    option_rows["option_order_events"].append(no_option)
    with pytest.raises(generator.IncompleteRecordsError) as error:
        run(generator, mappings, tmp_path, {**earlier_rows, **option_rows}, {**earlier_details, **option_details})
    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []
    assert "No file was written" in str(error.value)
    assert error.value.records == [
        ("option_order_events", "ABCD", no_option["firm_roe_id"], "missing optionID"),
        ("option_trade_events", "ABCD", bad["firm_roe_id"], "sideDetailsInd is NA: an Option Trade is one-sided, and its sideDetailsInd is BUY or SELL"),
    ]


# ---------------------------------------------------------------- 8. the retired option quote events

def test_the_five_retired_quote_events_are_the_ones_the_record_of_superseded_rows_has():
    with SUPERSEDED.open(newline="", encoding="utf-8") as handle:
        retired = {r["event_code"] for r in csv.DictReader(handle) if r["change"] == "event_retired" and r["event_code"].startswith("MO")}
    assert retired == set(RETIRED_QUOTES) and not retired & set(EVENTS)


@pytest.mark.parametrize("code", RETIRED_QUOTES)
@pytest.mark.parametrize("source", OPTION_SOURCES)
def test_a_retired_option_quote_is_refused_from_every_option_source(generator, mappings, tmp_path, code, source):
    # A row that carries a retired code, whatever else it holds: here, the columns of a sound New Option Order.
    row = dict(option_row("MONO"), cat_event_code=code, firm_roe_id=f"{EVENT_DAY}_{code}1")
    assert problems(generator, mappings, tmp_path, row, source=source) == (
        f"primary-sources has no field requirements for the event {code}, so the record cannot be checked")
    assert code not in generator.load_field_requirements()


def test_a_retired_quote_among_sound_records_stops_the_whole_run(generator, mappings, tmp_path):
    option_rows, option_details = _option_rows()
    option_rows["option_order_events"].append(dict(option_row("MONO"), cat_event_code="MONQ", firm_roe_id=f"{EVENT_DAY}_MONQ1"))
    with pytest.raises(generator.IncompleteRecordsError) as error:
        run(generator, mappings, tmp_path, option_rows, option_details)
    assert [r[2] for r in error.value.records] == [f"{EVENT_DAY}_MONQ1"]
    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []


# ---------------------------------------------------------------- 9. the command line

def test_the_command_line_takes_the_option_sources_by_default(generator):
    parser = generator._build_argparser()
    args = parser.parse_args(["--submitter-id", "SUBID", "--event-date", "2026-12-08", "--output-dir", "out"])
    assert args.source == list(EARLIER_SOURCES + OPTION_SOURCES)
    args = parser.parse_args(["--submitter-id", "SUBID", "--event-date", "2026-12-08", "--output-dir", "out", "--source", "option_trade_events"])
    assert args.source == ["option_trade_events"]
    assert "simple option order, trade, fulfillment and allocation events" in generator.__doc__
    source = GENERATOR.read_text(encoding="utf-8")
    assert "The option facts have no entry" not in source and "this module has never read them" not in source
