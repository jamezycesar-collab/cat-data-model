# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Equity quotes in the submission files: the eight events, their aggregated orders, retired fields, and the quote rules.

CAT IM Tech Specs v4.2.0r4, Section 4.10 (PDF pp.148-166), and the error codes
of Appendix E (PDF p.394). The rules the generator holds a quote to are quoted
beside QUOTE_EVENTS in ddl/gold/07_submission_generator.py.

These tests need no Spark: they give the generator rows as Gold holds them.
"""
from __future__ import annotations

import bz2
import csv
import datetime
import decimal
import importlib.util
import json
import pathlib
import sys
from zoneinfo import ZoneInfo

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from cat_rows import EVENT_DAY, expected_record, full_row, mapping_rows  # noqa: E402

REPO = pathlib.Path(__file__).resolve().parents[2]
GENERATOR = REPO / "ddl" / "gold" / "07_submission_generator.py"
D = decimal.Decimal
RUN_AT = datetime.datetime(2026, 3, 9, 18, 5, 7, 123456, tzinfo=ZoneInfo("America/New_York"))
QUOTES = "fact_equity_quote_events"
SOURCE = "equity_quote_events"
EVENTS = ["MENQ", "MENQS", "MERQ", "MERQS", "MEQR", "MEQC", "MEQM", "MEQS"]
PRICED = ["MENQ", "MERQ", "MEQR", "MEQM"]
ZERO, TWELVE = D("0E-18"), D("12.000000000000000000")


@pytest.fixture(scope="module")
def generator():
    spec = importlib.util.spec_from_file_location("submission_generator_quotes_under_test", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def mappings(generator):
    return generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")


# What a New Quote of a firm's own has and one representing customer orders has not, and the reverse (PDF pp.151-152).
OWN_QUOTE = dict(representative_quote_ind=None, ask_aggregated_orders_json=None, bid_aggregated_orders_json=None)
REPRESENTATIVE_QUOTE = dict(firm_designated_id=None, account_holder_type=None, unsolicited_ind=None)


def quote(event, n=1, **values):
    """A sound quote event with every field its table allows it at once. A New Quote is the firm's own unless told otherwise."""
    row = full_row(QUOTES, event, n)
    if event == "MENQ":
        row.update(OWN_QUOTE)
    row.update(values)
    return row


def run(generator, mappings, tmp_path, rows):
    return generator.generate_order_event_files({SOURCE: rows}, "SUBID", RUN_AT, mappings, tmp_path)


def text_of(path) -> str:
    return bz2.open(path, "rt", encoding="utf-8").read()


def one_record(generator, mappings, tmp_path, row) -> dict:
    [written] = run(generator, mappings, tmp_path, [row])
    [line] = text_of(written.path).splitlines()
    return json.loads(line)


def problems(generator, mappings, tmp_path, row) -> str:
    with pytest.raises(generator.IncompleteRecordsError) as error:
        run(generator, mappings, tmp_path, [row])
    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []
    [listed] = error.value.records
    assert (listed[0], listed[2]) == (SOURCE, row["firm_roe_id"])
    return listed[3]


_case = [0]


def check(generator, mappings, tmp_path, row, wrong):
    """The row is refused with exactly that fault, or, when wrong is None, written."""
    _case[0] += 1
    folder = tmp_path / f"case{_case[0]}"
    if wrong is None:
        assert one_record(generator, mappings, folder, row)["type"] == row["cat_event_code"]
    else:
        assert problems(generator, mappings, folder, row) == wrong


# ---------------------------------------------------------------- 1. the source, and a full record of each event

def test_equity_quotes_are_a_source_of_the_combined_file(generator, mappings, tmp_path):
    assert "equity_quote_events" in generator.IM_SOURCES and generator.source_table(SOURCE) == QUOTES
    assert generator.source_file_kind(SOURCE) == "OrderEvents"
    assert sorted(generator.QUOTE_EVENTS) == sorted(EVENTS)
    order = full_row("fact_equity_order_events", "MENO")
    files = generator.generate_order_event_files(
        {"equity_quote_events": [quote("MENQ"), quote("MEQC", 2)], "equity_order_events": [order]}, "SUBID", RUN_AT, mappings, tmp_path)
    # One file for the reporter, with the order and the quotes.
    assert len(files) == 1 and files[0].filename() == "SUBID_ABCD_20260309_R180507123456_OrderEvents_000001.json.bz2"
    assert files[0].sources == ("equity_order_events", "equity_quote_events")
    assert [json.loads(line)["type"] for line in text_of(files[0].path).splitlines()] == ["MENO", "MENQ", "MEQC"]


def test_every_row_of_the_quote_table_is_written(generator, mappings, tmp_path):
    # Which quotes must be reported is settled before a quote is in Gold. Nothing is left out here.
    rows = [quote(event, n) for n, event in enumerate(EVENTS, start=1)]
    [written] = run(generator, mappings, tmp_path, rows)
    assert written.record_count == 8
    assert [json.loads(line)["type"] for line in text_of(written.path).splitlines()] == EVENTS


@pytest.mark.parametrize("event", [e for e in EVENTS if e != "MENQ"])
def test_a_full_record_of_each_quote_event(generator, mappings, tmp_path, event):
    # Every field of the event's table, in its JSON type. No retired field: full_row leaves those blank.
    assert one_record(generator, mappings, tmp_path, quote(event)) == expected_record(QUOTES, event)


def test_a_full_record_of_a_new_quote_of_the_firms_own(generator, mappings, tmp_path):
    record = one_record(generator, mappings, tmp_path, quote("MENQ"))
    expected = expected_record(QUOTES, "MENQ")
    for name in ("representativeQuoteInd", "askAggregatedOrders", "bidAggregatedOrders"):
        del expected[name]
    assert record == expected
    assert {"firmDesignatedID", "accountHolderType", "unsolicitedInd"} <= set(record)


def test_a_full_record_of_a_new_quote_that_represents_customer_orders(generator, mappings, tmp_path):
    # On a Display-only Facility: the representativeQuoteInd and the orders of each side, and no account of the firm's.
    record = one_record(generator, mappings, tmp_path, full_row(QUOTES, "MENQ", **REPRESENTATIVE_QUOTE))
    expected = expected_record(QUOTES, "MENQ")
    for name in ("firmDesignatedID", "accountHolderType", "unsolicitedInd"):
        del expected[name]
    assert record == expected and record["representativeQuoteInd"] == "C"
    # The two records between them have every field of Table 38.
    own = one_record(generator, mappings, tmp_path / "own", quote("MENQ"))
    assert set(record) | set(own) == set(expected_record(QUOTES, "MENQ"))


def test_the_fields_of_each_quote_event_are_all_mapped(generator):
    # Every field of each of the eight tables has a row of the field mapping; what the mapping has beside them is retired.
    requirements = generator.load_field_requirements()
    for event in EVENTS:
        mapped = {m["cat_json_field"] for m in mapping_rows()
                  if m["gold_table"] == QUOTES and event in [c.strip() for c in m["cat_event_codes"].split(",")]}
        assert set(requirements[event].required) <= mapped, event
        assert mapped - set(expected_record(QUOTES, event)) == set(requirements[event].retired), event


# ---------------------------------------------------------------- 2. aggregated orders are arrays

def test_the_aggregated_orders_of_a_quote_are_arrays_of_objects(generator, mappings, tmp_path):
    row = full_row(QUOTES, "MENQ", **REPRESENTATIVE_QUOTE)
    [written] = run(generator, mappings, tmp_path, [row])
    line = text_of(written.path)
    # The text of the file: arrays, with the quantity a number, not a string holding JSON.
    assert '"askAggregatedOrders":[{"orderID":"ASK1","orderKeyDate":"20260306T000000","quantity":300}]' in line
    assert ('"bidAggregatedOrders":[{"orderID":"BID1","orderKeyDate":"20260306T000000"},'
            '{"orderID":"BID2","orderKeyDate":"20260306T000000"}]') in line
    assert '\\"orderID\\"' not in line
    assert generator.CAT_AGGREGATED_ORDERS_FIELDS == {"aggregatedOrders", "askAggregatedOrders", "bidAggregatedOrders"}
    # The supplement has them too.
    supplement = one_record(generator, mappings, tmp_path / "s", quote("MENQS"))
    assert isinstance(supplement["askAggregatedOrders"], list) and isinstance(supplement["bidAggregatedOrders"], list)
    # An order that lacks what Table 39 requires of it is refused, and named.
    bad = full_row(QUOTES, "MENQ", **REPRESENTATIVE_QUOTE, ask_aggregated_orders_json='[{"orderID":"ASK1"}]')
    assert problems(generator, mappings, tmp_path / "bad", bad) == "askAggregatedOrders, order 1: ['orderKeyDate'] are required"


# ---------------------------------------------------------------- 3. retired fields

def _retired() -> list[tuple[str, str]]:
    """(event, field) for each field v4.2.0 retired from an equity quote, read from the record of what it superseded."""
    with (REPO / "primary-sources" / "cat_im_field_requirements_superseded.csv").open(newline="", encoding="utf-8") as handle:
        return [(r["event_code"], r["field_name"]) for r in csv.DictReader(handle) if r["change"] == "field_retired"]


RETIRED_VALUE = {"STRING": "RFQ1", "BOOLEAN": True, "DECIMAL": D("5.000000000000000000")}


def _column(event, field):
    return next((m["gold_column"], m["data_type"]) for m in mapping_rows()
                if m["gold_table"] == QUOTES and m["cat_json_field"] == field and event in [c.strip() for c in m["cat_event_codes"].split(",")])


def test_the_retired_fields_are_the_twenty_of_the_five_events():
    retired = _retired()
    assert len(retired) == 20 and {event for event, _field in retired} == {"MENQ", "MERQ", "MEQR", "MEQC", "MEQM"}
    assert {field for _event, field in retired} == {"RFQID", "RFQFlag", "bidRelativePrice", "askRelativePrice", "validUntilDuration", "senderType"}


@pytest.mark.parametrize("event, field", _retired())
def test_a_record_that_holds_a_retired_field_is_refused(generator, mappings, tmp_path, event, field):
    column, data_type = _column(event, field)
    sound = quote(event)
    assert sound.get(column) is None                         # the sound record leaves it blank, and is written
    assert field not in one_record(generator, mappings, tmp_path / "ok", sound)
    held = quote(event, **{column: RETIRED_VALUE[data_type]})
    assert problems(generator, mappings, tmp_path / "no", held) == f"{field} is retired and must be blank"


def test_a_record_that_holds_several_retired_fields_is_listed_once_with_all_of_them(generator, mappings, tmp_path):
    held = quote("MEQR", rfq_id="RFQ1", rfq_flag=False, bid_relative_price="MID+1", ask_relative_price="MID-1",
                 sender_type="F", valid_until_duration=D("30.000000000000000000"))
    assert problems(generator, mappings, tmp_path, held) == (
        "RFQID, RFQFlag, bidRelativePrice, askRelativePrice, senderType, validUntilDuration are retired and must be blank")
    # An event with no retired field takes no notice of such a column.
    assert "RFQID" not in one_record(generator, mappings, tmp_path / "ok", quote("MEQS", rfq_id="RFQ1"))


# ---------------------------------------------------------------- 4a. errorROEID and actionType

@pytest.mark.parametrize("event", EVENTS)
@pytest.mark.parametrize("action, error_roe_id, wrong", [
    ("RPR", "12345678", None),
    ("NEW", None, None),
    ("COR", None, None),
    ("COR", "12345678", None),
    ("RPR", None, "actionType is RPR, and errorROEID is not given"),
    ("NEW", "12345678", "actionType is NEW, and errorROEID is given"),
])
def test_a_repair_names_the_error_and_a_new_record_does_not(generator, mappings, tmp_path, event, action, error_roe_id, wrong):
    # "Required when actionType is 'RPR'. Must be blank when actionType is 'NEW'." (row 2 of every quote table)
    check(generator, mappings, tmp_path, quote(event, action_type=action, error_roe_id=error_roe_id), wrong)


# ---------------------------------------------------------------- 4b. prices and quantities

NO_PRICES = dict(bid_price=None, bid_qty=None, ask_price=None, ask_qty=None)
ALL_ZERO = dict(bid_price=ZERO, bid_qty=ZERO, ask_price=ZERO, ask_qty=ZERO)
NOT_PRICED = "unpricedInd is false, and neither bidPrice nor askPrice is above 0"


@pytest.mark.parametrize("event", PRICED)
@pytest.mark.parametrize("values, wrong", [
    # A quote that is not unpriced has a bid or an ask above 0.
    (dict(unpriced_ind=False), None),                                                     # two-sided
    (dict(unpriced_ind=False, ask_price=None, ask_qty=None), None),                       # a bid only
    (dict(unpriced_ind=False, bid_price=None, bid_qty=None), None),                       # an ask only
    (dict(unpriced_ind=False, bid_price=ZERO, bid_qty=ZERO), None),                       # a zero bid beside a real ask
    (dict(unpriced_ind=False, **NO_PRICES), NOT_PRICED),
    (dict(unpriced_ind=False, **ALL_ZERO), NOT_PRICED),
    (dict(unpriced_ind=False, bid_price=ZERO, bid_qty=TWELVE, ask_price=None, ask_qty=None), NOT_PRICED),
    # A price above 0 has its quantity above 0.
    (dict(unpriced_ind=False, bid_qty=ZERO), "bidPrice is above 0, and bidQty is not"),
    (dict(unpriced_ind=False, ask_qty=ZERO), "askPrice is above 0, and askQty is not"),
    # A price and its quantity go together, on either side, also when the other side is whole
    # (errors 2005, 2006, 2009, 2010, PDF p.386).
    (dict(unpriced_ind=False, bid_qty=None), "bidPrice is given, and bidQty is not"),
    (dict(unpriced_ind=False, ask_qty=None), "askPrice is given, and askQty is not"),
    (dict(unpriced_ind=False, bid_price=None), "bidQty is given, and bidPrice is not"),
    (dict(unpriced_ind=False, ask_price=None), "askQty is given, and askPrice is not"),
    (dict(unpriced_ind=False, bid_price=ZERO, bid_qty=None), "bidPrice is given, and bidQty is not"),       # a price of 0 too
    (dict(unpriced_ind=False, ask_price=None, ask_qty=ZERO), "askQty is given, and askPrice is not"),       # and a quantity of 0
    (dict(unpriced_ind=False, bid_qty=None, ask_qty=ZERO), "bidPrice is given, and bidQty is not; askPrice is above 0, and askQty is not"),
    (dict(unpriced_ind=False, bid_qty=None, ask_price=None), "bidPrice is given, and bidQty is not; askQty is given, and askPrice is not"),
    # An unpriced quote has its prices and its quantities blank or 0 (PDF pp.149, 155, 159).
    (dict(unpriced_ind=True, **NO_PRICES), None),
    (dict(unpriced_ind=True, **ALL_ZERO), None),
    (dict(unpriced_ind=True, bid_price=ZERO, bid_qty=ZERO, ask_price=None, ask_qty=None), None),
    (dict(unpriced_ind=True, bid_price=ZERO, bid_qty=None, ask_price=None, ask_qty=None), "bidPrice is given, and bidQty is not"),
    (dict(unpriced_ind=True, ask_price=None, ask_qty=None), "unpricedInd is true, and bidPrice, bidQty are above 0"),
    (dict(unpriced_ind=True, bid_price=None, bid_qty=None), "unpricedInd is true, and askPrice, askQty are above 0"),
    (dict(unpriced_ind=True), "unpricedInd is true, and bidPrice, bidQty, askPrice, askQty are above 0"),
    (dict(unpriced_ind=True, bid_price=ZERO, bid_qty=D("10.000000000000000000"), ask_price=None, ask_qty=None),
     "unpricedInd is true, and bidQty is above 0"),                                                         # a quantity alone
    (dict(unpriced_ind=True, bid_price=ZERO, bid_qty=ZERO, ask_price=ZERO, ask_qty=D("10.000000000000000000")),
     "unpricedInd is true, and askQty is above 0"),
])
def test_the_prices_and_quantities_of_a_quote_agree_with_unpriced_ind(generator, mappings, tmp_path, event, values, wrong):
    row = quote(event, **values)
    if event == "MEQR":
        row["quote_wanted_ind"] = None        # a quote, not a request for one: see the next test
    check(generator, mappings, tmp_path, row, wrong)


def test_a_request_for_a_quote_needs_no_price(generator, mappings, tmp_path):
    # MEQR, row 23 (PDF p.161): "When quoteWantedInd is populated, bid and ask fields are not required."
    wanted = quote("MEQR", quote_wanted_ind="B", unpriced_ind=False, **NO_PRICES)
    record = one_record(generator, mappings, tmp_path / "ok", wanted)
    assert record["quoteWantedInd"] == "B" and "bidPrice" not in record and "askPrice" not in record
    # Without it, the same record is a priced quote with no price.
    check(generator, mappings, tmp_path, quote("MEQR", quote_wanted_ind=None, unpriced_ind=False, **NO_PRICES), NOT_PRICED)
    # A price that is given still needs its quantity.
    check(generator, mappings, tmp_path, quote("MEQR", quote_wanted_ind="B", unpriced_ind=False, bid_qty=None),
          "bidPrice is given, and bidQty is not")
    check(generator, mappings, tmp_path, quote("MEQR", quote_wanted_ind="B", unpriced_ind=False, bid_qty=ZERO),
          "bidPrice is above 0, and bidQty is not")


def test_the_events_with_no_prices_are_not_held_to_the_price_rules(generator, mappings, tmp_path):
    for event in ("MENQS", "MERQS", "MEQC", "MEQS"):
        assert "bidPrice" not in one_record(generator, mappings, tmp_path / event, quote(event))


# ---------------------------------------------------------------- 4c. whose quote it is

@pytest.mark.parametrize("values, wrong", [
    # The firm's own quote: no representativeQuoteInd, so an FDID, and with the FDID an account holder type.
    (dict(), None),
    (dict(unsolicited_ind=None), None),
    (dict(firm_designated_id=None, account_holder_type=None), "representativeQuoteInd is not given, and firmDesignatedID is missing"),
    (dict(account_holder_type=None), "firmDesignatedID is given, and accountHolderType is missing"),
    # A quote that represents customer orders: those two and unsolicitedInd are blank.
    (dict(representative_quote_ind="N", **REPRESENTATIVE_QUOTE), None),
    (dict(representative_quote_ind="N", account_holder_type=None, unsolicited_ind=None),
     "representativeQuoteInd is given, and firmDesignatedID must be blank"),
    (dict(representative_quote_ind="N", firm_designated_id=None, unsolicited_ind=None),
     "representativeQuoteInd is given, and accountHolderType must be blank"),
    (dict(representative_quote_ind="N", firm_designated_id=None, account_holder_type=None),
     "representativeQuoteInd is given, and unsolicitedInd must be blank"),
    (dict(representative_quote_ind="N"), "representativeQuoteInd is given, and firmDesignatedID, accountHolderType, unsolicitedInd must be blank"),
])
def test_a_new_quote_is_the_firms_own_or_represents_customer_orders(generator, mappings, tmp_path, values, wrong):
    check(generator, mappings, tmp_path, quote("MENQ", **values), wrong)


# ---------------------------------------------------------------- 4d. the orders a quote represents

ASK = '[{"orderID":"ASK1","orderKeyDate":"20260306T000000"}]'
BID = '[{"orderID":"BID1","orderKeyDate":"20260306T000000"}]'


@pytest.mark.parametrize("event", ["MENQ", "MENQS"])
@pytest.mark.parametrize("indicator, ask, bid, wrong", [
    ("A", ASK, None, None),
    ("B", None, BID, None),
    ("C", ASK, BID, None),
    ("A", None, None, "representativeQuoteInd is A, and askAggregatedOrders are not given"),
    ("A", "[]", None, "representativeQuoteInd is A, and askAggregatedOrders are not given"),      # an empty list is no orders
    ("A", None, BID, "representativeQuoteInd is A, and askAggregatedOrders are not given"),
    ("B", None, None, "representativeQuoteInd is B, and bidAggregatedOrders are not given"),
    ("B", ASK, None, "representativeQuoteInd is B, and bidAggregatedOrders are not given"),
    ("C", ASK, None, "representativeQuoteInd is C, and bidAggregatedOrders are not given"),
    ("C", None, BID, "representativeQuoteInd is C, and askAggregatedOrders are not given"),
    ("C", None, None, "representativeQuoteInd is C, and askAggregatedOrders are not given; "
                      "representativeQuoteInd is C, and bidAggregatedOrders are not given"),
])
def test_a_representative_quote_gives_the_orders_of_the_side_it_represents(generator, mappings, tmp_path, event, indicator, ask, bid, wrong):
    row = full_row(QUOTES, event, **(REPRESENTATIVE_QUOTE if event == "MENQ" else {}),
                   representative_quote_ind=indicator, ask_aggregated_orders_json=ask, bid_aggregated_orders_json=bid)
    check(generator, mappings, tmp_path, row, wrong)


def test_an_empty_list_of_a_quotes_aggregated_orders_is_left_out_of_the_record(generator, mappings, tmp_path):
    def new_quote(indicator, ask, bid):
        return full_row(QUOTES, "MENQ", **REPRESENTATIVE_QUOTE, representative_quote_ind=indicator,
                        ask_aggregated_orders_json=ask, bid_aggregated_orders_json=bid)
    # Where the field must be blank (N or S, PDF p.152), an empty list is no orders: the record is written,
    # and the field is not in it, not even as [].
    for indicator in ("N", "S"):
        row = new_quote(indicator, "[]", "[]")
        [written] = run(generator, mappings, tmp_path / f"blank{indicator}", [row])
        line = text_of(written.path)
        assert "askAggregatedOrders" not in line and "bidAggregatedOrders" not in line and "[]" not in line
    # One side with orders, the other an empty list: the side with orders is written, the other is left out.
    record = one_record(generator, mappings, tmp_path / "a", new_quote("A", ASK, "[]"))
    assert record["askAggregatedOrders"] == [{"orderID": "ASK1", "orderKeyDate": "20260306T000000"}] and "bidAggregatedOrders" not in record
    supplement = full_row(QUOTES, "MENQS", representative_quote_ind="B", ask_aggregated_orders_json="[]", bid_aggregated_orders_json=BID)
    record = one_record(generator, mappings, tmp_path / "s", supplement)
    assert "askAggregatedOrders" not in record and len(record["bidAggregatedOrders"]) == 1
    # Where the orders are required, an empty list does not meet the requirement: refused.
    check(generator, mappings, tmp_path, new_quote("C", ASK, "[]"), "representativeQuoteInd is C, and bidAggregatedOrders are not given")
    check(generator, mappings, tmp_path, full_row(QUOTES, "MENQS", representative_quote_ind="A", ask_aggregated_orders_json="[]",
                                                  bid_aggregated_orders_json=None),
          "representativeQuoteInd is A, and askAggregatedOrders are not given")
    # The aggregatedOrders of an order event is not treated so: an empty list there is written as it is.
    order = full_row("fact_equity_order_events", "MENO", aggregated_orders_json="[]")
    [written] = generator.generate_order_event_files({"equity_order_events": [order]}, "SUBID", RUN_AT, mappings, tmp_path / "order")
    assert '"aggregatedOrders":[]' in text_of(written.path)
    assert generator.QUOTE_AGGREGATED_ORDERS_FIELDS == {"askAggregatedOrders", "bidAggregatedOrders"}


@pytest.mark.parametrize("indicator", ["N", "S"])
def test_n_and_s_have_no_orders_on_a_new_quote_and_are_not_values_of_a_supplement(generator, mappings, tmp_path, indicator):
    def new_quote(ask, bid):
        return full_row(QUOTES, "MENQ", **REPRESENTATIVE_QUOTE, representative_quote_ind=indicator,
                        ask_aggregated_orders_json=ask, bid_aggregated_orders_json=bid)
    # MENQ: "Must be blank when representativeQuoteInd is 'N' or 'S'."
    check(generator, mappings, tmp_path, new_quote(None, None), None)
    check(generator, mappings, tmp_path, new_quote(ASK, None), f"representativeQuoteInd is {indicator}, and askAggregatedOrders are given")
    check(generator, mappings, tmp_path, new_quote(None, BID), f"representativeQuoteInd is {indicator}, and bidAggregatedOrders are given")
    check(generator, mappings, tmp_path, new_quote(ASK, BID),
          f"representativeQuoteInd is {indicator}, and askAggregatedOrders and bidAggregatedOrders are given")
    # MENQS: "'S' or 'N' are not valid values for this event."
    supplement = full_row(QUOTES, "MENQS", representative_quote_ind=indicator, ask_aggregated_orders_json=None, bid_aggregated_orders_json=None)
    check(generator, mappings, tmp_path, supplement, f"representativeQuoteInd is {indicator}, which is not a value of a New Quote Supplement")


# ---------------------------------------------------------------- 4e. the quote ID of a route

@pytest.mark.parametrize("event, column, field", [("MERQ", "routed_quote_id", "routedQuoteID"), ("MEQR", "received_quote_id", "receivedQuoteID")])
def test_an_electronic_route_has_its_quote_id(generator, mappings, tmp_path, event, column, field):
    # "Required when manualFlag is 'false'. Not required when manualFlag is 'true'."
    check(generator, mappings, tmp_path, quote(event, manual_flag=False), None)
    check(generator, mappings, tmp_path, quote(event, manual_flag=True, **{column: None}), None)
    check(generator, mappings, tmp_path, quote(event, manual_flag=False, **{column: None}), f"manualFlag is false, and {field} is missing")
    check(generator, mappings, tmp_path, quote(event, manual_flag=False, **{column: ""}), f"manualFlag is false, and {field} is missing")


# ---------------------------------------------------------------- 4f. the session of a Display-only Facility

@pytest.mark.parametrize("event", ["MERQ", "MERQS"])
def test_a_route_to_a_display_only_facility_has_its_session(generator, mappings, tmp_path, event):
    # "Required when destinationType is 'D'."
    check(generator, mappings, tmp_path, quote(event, destination_type="D", session="S1"), None)
    check(generator, mappings, tmp_path, quote(event, destination_type="F", session=None), None)
    check(generator, mappings, tmp_path, quote(event, destination_type="D", session=None), "destinationType is D, and session is missing")


# ---------------------------------------------------------------- 4g. sender and receiver

def test_a_quote_is_not_received_from_its_own_receiver(generator, mappings, tmp_path):
    # Error 2189 (PDF p.394): on "Quote Received events, senderIMID must not equal receiverIMID."
    check(generator, mappings, tmp_path, quote("MEQR", sender_imid="123:SNDR", receiver_imid="456:RCVR"), None)
    check(generator, mappings, tmp_path, quote("MEQR", sender_imid="123:SAME", receiver_imid="123:SAME"), "senderIMID is the same as receiverIMID")


# ---------------------------------------------------------------- 4h. the prior quote key

@pytest.mark.parametrize("values, wrong", [
    (dict(quote_id="Q2", prior_quote_id="Q1"), None),                                              # a new quoteID replaces the prior one
    (dict(prior_quote_id=None, prior_quote_key_date=None), None),                                  # the quoteID stays the same
    (dict(quote_id="Q1", prior_quote_id="Q1"), "priorQuoteID is the same as quoteID"),
    (dict(prior_quote_key_date=None), "priorQuoteID is given, and priorQuoteKeyDate is missing"),
    (dict(prior_quote_id=None), "priorQuoteKeyDate is given, and priorQuoteID is missing"),
    (dict(quote_id="Q1", prior_quote_id="Q1", prior_quote_key_date=None),
     "priorQuoteID is the same as quoteID; priorQuoteID is given, and priorQuoteKeyDate is missing"),
])
def test_a_modified_quotes_prior_key_is_whole_and_is_another_quote(generator, mappings, tmp_path, values, wrong):
    check(generator, mappings, tmp_path, quote("MEQM", **values), wrong)


# ---------------------------------------------------------------- all at once, and with the other checks

def test_several_faulty_quotes_are_all_listed_with_all_their_faults(generator, mappings, tmp_path):
    rows = [
        quote("MENQ", 1, action_type="NEW", rfq_id="RFQ1", bid_qty=None, symbol=None),
        quote("MEQC", 2),                                                              # sound
        quote("MERQ", 3, manual_flag=False, routed_quote_id=None, destination_type="D", session=None, unpriced_ind=True),
        quote("MEQM", 4, quote_id="PRIORQ1", unsolicited_ind=None),
        quote("MENQS", 5, representative_quote_ind="S"),
    ]
    with pytest.raises(generator.IncompleteRecordsError) as error:
        run(generator, mappings, tmp_path, rows)
    assert [(r[2], r[3]) for r in error.value.records] == [
        (f"{EVENT_DAY}_MENQ1", "missing symbol; RFQID is retired and must be blank; actionType is NEW, and errorROEID is given; "
                               "bidPrice is given, and bidQty is not"),
        (f"{EVENT_DAY}_MERQ3", "unpricedInd is true, and bidPrice, bidQty, askPrice, askQty are above 0; manualFlag is false, and routedQuoteID is missing; "
                               "destinationType is D, and session is missing"),
        (f"{EVENT_DAY}_MEQM4", "missing unsolicitedInd; priorQuoteID is the same as quoteID"),
        (f"{EVENT_DAY}_MENQS5", "representativeQuoteInd is S, which is not a value of a New Quote Supplement"),
    ]
    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []


# ---------------------------------------------------------------- 5. what one record cannot show

def test_what_cannot_be_told_from_one_record_is_not_refused(generator, mappings, tmp_path):
    # Each of these is something the specification asks for that needs another record, or a fact about the
    # reporter or the venue, to judge. The generator writes the record; the notes beside QUOTE_EVENTS say why.
    for name, row in {
        "manual, not said to be systematized": quote("MENQ", manual_flag=True, electronic_timestamp=None),
        "no sequence number on a cancel": quote("MEQC", seq_num=None),
        "no sequence number on a new quote": quote("MENQ", seq_num=None),
        "no originating IMID": quote("MEQS", originating_imid=None),
        "a modified quote, whatever the new quote's onlyOneQuoteFlag was": quote("MEQM"),
        "an unpriced quote with blank prices": quote("MERQ", unpriced_ind=True, **NO_PRICES),
        "an unpriced quote with all four zero": quote("MERQ", unpriced_ind=True, **ALL_ZERO),
        "an aggregated order with no quantity": full_row(QUOTES, "MENQ", **REPRESENTATIVE_QUOTE, ask_aggregated_orders_json=ASK,
                                                         bid_aggregated_orders_json=BID),
    }.items():
        check(generator, mappings, tmp_path, row, None)
    # The all-zero clear is written with its zeros, as the specification has it.
    record = one_record(generator, mappings, tmp_path / "zeros", quote("MERQ", unpriced_ind=True, **ALL_ZERO))
    assert (record["bidPrice"], record["bidQty"], record["askPrice"], record["askQty"]) == (0, 0, 0, 0)
    blank = one_record(generator, mappings, tmp_path / "blank", quote("MERQ", unpriced_ind=True, **NO_PRICES))
    assert not {"bidPrice", "bidQty", "askPrice", "askQty"} & set(blank)
