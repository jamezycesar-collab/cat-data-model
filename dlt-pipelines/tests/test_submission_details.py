# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Trades, fulfillments and multi-leg orders with their nested details, and the fields an event requires.

CAT IM Tech Specs v4.2.0r4. Trade: Section 4.11 (PDF pp.167-175). Order
Fulfillment: Section 4.12 (PDF pp.176-182). Multi-Leg Order Supplement: Section
5.2.8 (PDF pp.313-314). The JSON form of side and leg details: Table 3 (PDF
p.58). Which fields an event requires is read by the generator from the
extracts under primary-sources/.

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
import shutil
import sys
from zoneinfo import ZoneInfo

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from cat_rows import EVENT_DAY, TIMESTAMP, expected_record, full_row  # noqa: E402

REPO = pathlib.Path(__file__).resolve().parents[2]
GENERATOR = REPO / "ddl" / "gold" / "07_submission_generator.py"
D = decimal.Decimal
RUN_AT = datetime.datetime(2026, 3, 9, 18, 5, 7, 123456, tzinfo=ZoneInfo("America/New_York"))

TRADES, FULFILLMENTS, MULTILEG = "fact_equity_trade_events", "fact_equity_fulfillment_events", "fact_multileg_order_events"
# The twelve multi-leg events whose table has legDetails with Include Key R.
LEG_EVENTS = ["MLNO", "MLOR", "MLMR", "MLOA", "MLIR", "MLIM", "MLIMR", "MLCO", "MLCOM", "MLOM", "MLOMR", "MLOE"]


@pytest.fixture(scope="module")
def generator():
    spec = importlib.util.spec_from_file_location("submission_generator_details_under_test", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def mappings(generator):
    return generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")


# ---------------------------------------------------------------- rows as Gold holds them

def trade(event="MEOT", n=1, **values):
    row = full_row(TRADES, event, n, equity_trade_event_sk=f"T{n}")
    row.update(values)
    return row


def fulfillment(event="MEOF", n=1, **values):
    row = full_row(FULFILLMENTS, event, n, equity_fulfillment_event_sk=f"F{n}")
    row.update(values)
    return row


def multileg(event="MLNO", n=1, **values):
    row = full_row(MULTILEG, event, n, multileg_order_event_sk=f"M{n}")
    row.update(values)
    return row


def side(event_row, field, **values):
    """A row of fact_equity_trade_sides or fact_equity_fulfillment_sides."""
    key = "equity_trade_event_sk" if "equity_trade_event_sk" in event_row else "equity_fulfillment_event_sk"
    row = {key: event_row[key], "cat_event_code": event_row["cat_event_code"], "detail_field": field}
    row.update(values)
    return row


def with_order(event_row, field, side_code, order_id="ORD1", **values):
    return side(event_row, field, order_key_date=TIMESTAMP, order_id=order_id, side=side_code, **values)


def with_account(event_row, field, side_code, **values):
    return side(event_row, field, firm_designated_id="PROP1", account_holder_type="P", side=side_code, **values)


ORDER_SIDE = {"orderKeyDate": TIMESTAMP, "orderID": "ORD1"}
ACCOUNT_SIDE = {"firmDesignatedID": "PROP1", "accountHolderType": "P"}


def legs(event_row, order=(2, 1, 3)):
    """Three legs of fact_multileg_order_legs, handed over out of order: an option leg, a stock leg, an option leg."""
    by_seq = {
        1: dict(leg_ref_id="LEG1", leg_option_id="XYZ   260320C00100000", leg_open_close_indicator="O", leg_side="B",
                leg_ratio_quantity=D("1.000000000000000000")),
        2: dict(leg_symbol="XYZ", leg_side="SL", leg_ratio_quantity=D("100.000000000000000000")),
        3: dict(leg_ref_id="LEG3", leg_option_id="XYZ   260320P00090000", leg_open_close_indicator="C", leg_side="SL",
                leg_ratio_quantity=D("1.500000000000000000"), leg_quantity=D("3.000000000000000000"), leg_status="OPEN"),
    }
    return [dict(multileg_order_event_sk=event_row["multileg_order_event_sk"], leg_seq=seq, **by_seq[seq]) for seq in order]


# legDetails as the three legs should be written: in leg_seq order, each field in its JSON type. leg_quantity
# and leg_status are columns of the Gold table that are not fields of a CAT leg, and are not written.
LEG_DETAILS = [
    {"legRefID": "LEG1", "optionID": "XYZ   260320C00100000", "openCloseIndicator": "O", "side": "B", "legRatioQuantity": 1},
    {"symbol": "XYZ", "side": "SL", "legRatioQuantity": 100},
    {"legRefID": "LEG3", "optionID": "XYZ   260320P00090000", "openCloseIndicator": "C", "side": "SL", "legRatioQuantity": 1.5},
]


def run(generator, mappings, tmp_path, rows, details=None, **options):
    return generator.generate_order_event_files(rows, "SUBID", RUN_AT, mappings, tmp_path, details_by_source=details, **options)


def records(path) -> list[dict]:
    return [json.loads(line) for line in bz2.open(path, "rt", encoding="utf-8").read().splitlines()]


def one_record(generator, mappings, tmp_path, source, row, detail_rows=()):
    [written] = run(generator, mappings, tmp_path, {source: [row]}, {source: list(detail_rows)} if detail_rows else None)
    [record] = records(written.path)
    return record


def refused(generator, mappings, tmp_path, rows, details=None):
    with pytest.raises(generator.IncompleteRecordsError) as error:
        run(generator, mappings, tmp_path, rows, details)
    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []       # no file, not even of the records that were sound
    assert "No file was written" in str(error.value)
    return error.value.records


def problems(generator, mappings, tmp_path, source, row, detail_rows=()):
    listed = refused(generator, mappings, tmp_path, {source: [row]}, {source: list(detail_rows)} if detail_rows else None)
    assert [(r[0], r[2]) for r in listed] == [(source, row["firm_roe_id"])]
    return listed[0][3]


# ---------------------------------------------------------------- 1. the new sources

def test_trades_and_fulfillments_are_sources_and_go_in_the_combined_file(generator, mappings, tmp_path):
    # The four option sources came after these on 2026-12-26 (test_submission_options.py); the earlier six keep their order.
    assert generator.IM_SOURCES[:6] == ("equity_order_events", "equity_quote_events", "equity_trade_events", "equity_fulfillment_events",
                                        "equity_allocation_events", "multileg_order_events")
    assert generator.source_table("equity_trade_events") == TRADES and generator.source_table("equity_fulfillment_events") == FULFILLMENTS
    t, f, m = trade(), fulfillment(), multileg()
    order = full_row("fact_equity_order_events", "MENO")
    allocation = full_row("fact_equity_allocation_events", "MEPA")
    files = run(generator, mappings, tmp_path,
                {"multileg_order_events": [m], "equity_fulfillment_events": [f], "equity_trade_events": [t],
                 "equity_order_events": [order], "equity_allocation_events": [allocation]},
                {"equity_trade_events": [with_order(t, "buyDetails", "B"), with_account(t, "sellDetails", "SL")],
                 "equity_fulfillment_events": [with_order(f, "clientDetails", "B"), with_order(f, "firmDetails", "SL", "REP1")],
                 "multileg_order_events": legs(m)})
    # One file for the reporter, of the one File Kind, with the five sources' records.
    assert len(files) == 1 and files[0].filename() == "SUBID_ABCD_20260309_R180507123456_OrderEvents_000001.json.bz2"
    assert files[0].sources == tuple(s for s in generator.IM_SOURCES[:6] if s != "equity_quote_events")
    assert [r["type"] for r in records(files[0].path)] == ["MENO", "MEOT", "MEOF", "MEPA", "MLNO"]


# ---------------------------------------------------------------- 2. a full record of each event

def test_a_trade_is_written_with_both_sides(generator, mappings, tmp_path):
    row = trade("MEOT")
    record = one_record(generator, mappings, tmp_path, "equity_trade_events", row,
                        [with_order(row, "buyDetails", "B"), with_account(row, "sellDetails", "SL", bfmm_flag=False)])
    # Every field of Table 47, and each side as an array of one object (PDF p.58).
    assert record == expected_record(TRADES, "MEOT", buyDetails=[{**ORDER_SIDE, "side": "B"}],
                                     sellDetails=[{**ACCOUNT_SIDE, "side": "SL", "BFMMFlag": False}])
    # 33 fields: the 36 positions of Table 47 less its three retired ones.
    assert len(record) == 33 and record["type"] == "MEOT" and record["sideDetailsInd"] == "NA"


def test_a_trade_supplement_is_written_with_its_side_and_the_quantity_of_its_order(generator, mappings, tmp_path):
    row = trade("MEOTS")
    record = one_record(generator, mappings, tmp_path, "equity_trade_events", row,
                        [with_order(row, "buyDetails", "B", "ORD2", quantity=D("250.000000000000000000"), originating_imid="OLDF")])
    assert record == expected_record(TRADES, "MEOTS", buyDetails=[
        {"orderKeyDate": TIMESTAMP, "orderID": "ORD2", "side": "B", "quantity": 250, "originatingIMID": "OLDF"}])
    assert "sellDetails" not in record and "sideDetailsInd" not in record


def test_a_fulfillment_is_written_with_the_client_and_firm_details(generator, mappings, tmp_path):
    row = fulfillment("MEOF")
    record = one_record(generator, mappings, tmp_path, "equity_fulfillment_events", row,
                        [with_order(row, "clientDetails", "B"), with_order(row, "firmDetails", "SL", "REP1")])
    assert record == expected_record(FULFILLMENTS, "MEOF", clientDetails=[{**ORDER_SIDE, "side": "B"}],
                                     firmDetails=[{"orderKeyDate": TIMESTAMP, "orderID": "REP1", "side": "SL"}])
    assert record["fulfillmentLinkType"] == "Y"


def test_a_fulfillment_supplement_is_written_with_its_firm_details(generator, mappings, tmp_path):
    row = fulfillment("MEOFS")
    record = one_record(generator, mappings, tmp_path, "equity_fulfillment_events", row,
                        [with_order(row, "firmDetails", "SL", "REP2", quantity=D("40.500000000000000000"))])
    assert record == expected_record(FULFILLMENTS, "MEOFS", firmDetails=[
        {"orderKeyDate": TIMESTAMP, "orderID": "REP2", "side": "SL", "quantity": 40.5}])
    assert "clientDetails" not in record and "fulfillmentLinkType" not in record


def test_a_fulfillment_amendment_is_written_with_the_details_that_changed(generator, mappings, tmp_path):
    # YE: the fill came from a firm account through an unlinked system, so the firm side has the FDID (PDF p.375).
    row = fulfillment("MEFA", fulfillment_link_type="YE")
    record = one_record(generator, mappings, tmp_path, "equity_fulfillment_events", row,
                        [with_order(row, "clientDetails", "B"), with_account(row, "firmDetails", "SL")])
    # Its sides have the fields of Table 52, the sub-table of MEOF, which its own table refers to (PDF p.182).
    assert record == {**expected_record(FULFILLMENTS, "MEFA", clientDetails=[{**ORDER_SIDE, "side": "B"}],
                                        firmDetails=[{**ACCOUNT_SIDE, "side": "SL"}]), "fulfillmentLinkType": "YE"}
    # "Side Details are only required to be restated if changed": an amendment with none is written, with link type Y too.
    alone = one_record(generator, mappings, tmp_path / "alone", "equity_fulfillment_events", fulfillment("MEFA"))
    assert alone == expected_record(FULFILLMENTS, "MEFA") and alone["fulfillmentLinkType"] == "Y"


@pytest.mark.parametrize("event", LEG_EVENTS)
def test_a_multileg_order_event_is_written_with_its_legs_in_order(generator, mappings, tmp_path, event):
    row = multileg(event)
    record = one_record(generator, mappings, tmp_path, "multileg_order_events", row, legs(row))
    # Every field of the event's table, and legDetails in leg_seq order though the rows came 2, 1, 3.
    assert record == expected_record(MULTILEG, event, legDetails=LEG_DETAILS)
    assert [leg["side"] for leg in record["legDetails"]] == ["B", "SL", "SL"]


def test_the_twelve_events_are_the_ones_the_specification_requires_legs_on(generator):
    requirements = generator.load_field_requirements()
    assert sorted(e for e, r in requirements.items() if "legDetails" in r.required) == sorted(LEG_EVENTS)
    assert len(LEG_EVENTS) == 12
    # The supplement has legDetails too, with Include Key C.
    assert "legDetails" in requirements["MLOS"].parents and "legDetails" not in requirements["MLOS"].required


def test_orders_and_allocations_have_no_details(generator, mappings, tmp_path):
    order = full_row("fact_equity_order_events", "MENO")
    assert one_record(generator, mappings, tmp_path, "equity_order_events", order) == expected_record("fact_equity_order_events", "MENO")
    for source in ("equity_order_events", "equity_allocation_events"):
        with pytest.raises(generator.SubmissionError, match="has no details"):
            run(generator, mappings, tmp_path / source, {"equity_order_events": [order]}, {source: []})


# ---------------------------------------------------------------- 3. the rules on side details

@pytest.mark.parametrize("indicator, given, wrong", [
    ("BUY", ["buyDetails"], None),
    ("SELL", ["sellDetails"], None),
    ("NA", ["buyDetails", "sellDetails"], None),
    ("NA", ["buyDetails"], None),                      # the other side has several orders, which go in supplements
    ("BUY", ["buyDetails", "sellDetails"], "sideDetailsInd is BUY, and sellDetails are given"),
    ("SELL", ["buyDetails", "sellDetails"], "sideDetailsInd is SELL, and buyDetails are given"),
    # Error 2108 (PDF p.390): "If sideDetailsInd = BUY, buyDetails must be populated." Error 2115 (PDF p.391), the same of SELL.
    ("BUY", [], "sideDetailsInd is BUY, and buyDetails are not given"),
    ("SELL", [], "sideDetailsInd is SELL, and sellDetails are not given"),
    ("BUY", ["sellDetails"], "sideDetailsInd is BUY, and buyDetails are not given; sideDetailsInd is BUY, and sellDetails are given"),
    ("SELL", ["buyDetails"], "sideDetailsInd is SELL, and sellDetails are not given; sideDetailsInd is SELL, and buyDetails are given"),
])
def test_the_details_of_a_trade_agree_with_side_details_ind(generator, mappings, tmp_path, indicator, given, wrong):
    # "When sideDetailsInd is 'BUY', only the buyDetails are populated. When sideDetailsInd is 'SELL', only the sellDetails are populated."
    row = trade("MEOT", side_details_ind=indicator)
    sides = [with_order(row, name, "B" if name == "buyDetails" else "SL") for name in given]
    if wrong:
        assert problems(generator, mappings, tmp_path, "equity_trade_events", row, sides) == wrong
    else:
        record = one_record(generator, mappings, tmp_path, "equity_trade_events", row, sides)
        assert [name for name in ("buyDetails", "sellDetails") if name in record] == given


@pytest.mark.parametrize("event, link, firm, wrong", [
    # Table 150 (PDF pp.375-376). YS: "firmDetails in the MEOF and MEFA events must be blank".
    ("MEOF", "YS", None, None),                        # the firm side is in MEOFS events
    ("MEFA", "YS", None, None),
    ("MEOF", "YS", "order", "fulfillmentLinkType is YS, and firmDetails are given: with YS they go in MEOFS events"),
    ("MEFA", "YS", "order", "fulfillmentLinkType is YS, and firmDetails are given: with YS they go in MEOFS events"),
    # Y: "the orderID field in the firm side details is required to be populated."
    ("MEOF", "Y", "order", None),
    ("MEFA", "Y", "order", None),
    ("MEFA", "Y", None, None),                         # an amendment restates the details only "if changed" (PDF p.182)
    ("MEOF", "Y", None, "fulfillmentLinkType is Y, and firmDetails are not given: their orderID is required"),
    ("MEOF", "Y", "account", "fulfillmentLinkType is Y, and firmDetails.orderID is not given"),
    ("MEFA", "Y", "account", "fulfillmentLinkType is Y, and firmDetails.orderID is not given"),
    # FOR: "When a value of FOR is populated on MEOF and MEFA events, the firmDetails must be blank."
    ("MEOF", "FOR", None, None),
    ("MEFA", "FOR", None, None),
    ("MEOF", "FOR", "order", "fulfillmentLinkType is FOR, and firmDetails are given: an order routed to a foreign destination has none"),
    ("MEFA", "FOR", "account", "fulfillmentLinkType is FOR, and firmDetails are given: an order routed to a foreign destination has none"),
    # YP and YE: the firm side may be an order or a firm account.
    ("MEOF", "YP", "order", None),
    ("MEOF", "YE", "account", None),
    ("MEOF", "YE", None, None),
])
def test_the_firm_details_follow_the_fulfillment_link_type(generator, mappings, tmp_path, event, link, firm, wrong):
    row = fulfillment(event, fulfillment_link_type=link)
    firm_side = {"order": lambda: with_order(row, "firmDetails", "SL", "REP1"), "account": lambda: with_account(row, "firmDetails", "SL")}
    sides = [with_order(row, "clientDetails", "B")] + ([firm_side[firm]()] if firm else [])
    if wrong:
        assert problems(generator, mappings, tmp_path, "equity_fulfillment_events", row, sides) == wrong
    else:
        record = one_record(generator, mappings, tmp_path, "equity_fulfillment_events", row, sides)
        assert ("firmDetails" in record) is bool(firm) and record["fulfillmentLinkType"] == link


def test_the_firm_details_of_a_ys_fulfillment_are_written_in_its_supplements(generator, mappings, tmp_path):
    main = fulfillment("MEOF", 1, fulfillment_link_type="YS")
    first, second = fulfillment("MEOFS", 2), fulfillment("MEOFS", 3)
    [written] = run(generator, mappings, tmp_path, {"equity_fulfillment_events": [main, first, second]}, {"equity_fulfillment_events": [
        with_order(main, "clientDetails", "B"),
        with_order(first, "firmDetails", "SL", "REP1", quantity=D("60.000000000000000000")),
        with_order(second, "firmDetails", "SL", "REP2", quantity=D("40.000000000000000000"))]})
    meof, one, two = records(written.path)
    assert "firmDetails" not in meof and meof["fulfillmentLinkType"] == "YS"
    assert [(r["type"], r["firmDetails"][0]["orderID"], r["firmDetails"][0]["quantity"]) for r in (one, two)] == [
        ("MEOFS", "REP1", 60), ("MEOFS", "REP2", 40)]


@pytest.mark.parametrize("source, make, field", [
    ("equity_trade_events", lambda: trade("MEOT"), "buyDetails"),
    ("equity_trade_events", lambda: trade("MEOT"), "sellDetails"),
    ("equity_trade_events", lambda: trade("MEOTS"), "buyDetails"),
    # YE: a link type under which the firm side may be an order or a firm account.
    ("equity_fulfillment_events", lambda: fulfillment("MEOF", fulfillment_link_type="YE"), "firmDetails"),
    ("equity_fulfillment_events", lambda: fulfillment("MEFA", fulfillment_link_type="YE"), "firmDetails"),
])
def test_a_side_never_has_both_an_fdid_and_an_order_id(generator, mappings, tmp_path, source, make, field):
    # "When firmDesignatedID is populated, orderID must be blank. When orderID is populated, firmDesignatedID must be blank."
    row = make()
    code = "B" if field == "buyDetails" else "SL"
    quantity = {"quantity": D("10.000000000000000000")} if row["cat_event_code"] == "MEOTS" else {}
    client = [] if source == "equity_trade_events" else [with_order(row, "clientDetails", "B")]
    # One or the other is written.
    for n, sound in enumerate((with_order(row, field, code, **quantity), with_account(row, field, code, **quantity))):
        record = one_record(generator, mappings, tmp_path / f"ok{n}", source, row, client + [sound])
        assert ("orderID" in record[field][0]) != ("firmDesignatedID" in record[field][0])
    # Both together are refused.
    both = with_order(row, field, code, firm_designated_id="PROP1", account_holder_type="P", **quantity)
    assert problems(generator, mappings, tmp_path / "both", source, row, client + [both]) == f"{field} has both firmDesignatedID and orderID"


@pytest.mark.parametrize("event", ["MEOF", "MEFA"])
def test_client_details_name_the_clients_order_and_no_firm_account(generator, mappings, tmp_path, event):
    # Errors 2121 to 2125 (PDF p.391): in clientDetails "orderID must be populated", "orderKeyDate must be populated",
    # "firmDesignatedID must be blank", "accountHolderType must be blank".
    row = fulfillment(event)
    firm = [with_order(row, "firmDetails", "SL", "REP1")]

    def wrong(client, name):
        return problems(generator, mappings, tmp_path / name, "equity_fulfillment_events", row, [client] + firm)

    record = one_record(generator, mappings, tmp_path / "ok", "equity_fulfillment_events", row, [with_order(row, "clientDetails", "B")] + firm)
    assert record["clientDetails"] == [{**ORDER_SIDE, "side": "B"}]
    assert wrong(side(row, "clientDetails", order_key_date=TIMESTAMP, side="B"), "a") == "missing clientDetails.orderID"
    assert wrong(side(row, "clientDetails", order_id="ORD1", side="B"), "b") == "missing clientDetails.orderKeyDate"
    assert wrong(side(row, "clientDetails", side="B"), "c") == "missing clientDetails.orderID, clientDetails.orderKeyDate"
    assert wrong(with_order(row, "clientDetails", "B", firm_designated_id="PROP1"), "d") == (
        "clientDetails has firmDesignatedID, which must be blank on the client side")
    assert wrong(with_order(row, "clientDetails", "B", account_holder_type="P"), "e") == (
        "clientDetails has accountHolderType, which must be blank on the client side")
    # A firm account in place of the client's order: everything that is wrong with it, once.
    assert wrong(with_account(row, "clientDetails", "B"), "f") == (
        "missing clientDetails.orderID, clientDetails.orderKeyDate; "
        "clientDetails has firmDesignatedID and accountHolderType, which must be blank on the client side")


def test_an_order_id_needs_its_key_date_and_an_fdid_its_account_holder_type(generator, mappings, tmp_path):
    row = trade("MEOT")
    sound = [with_order(row, "buyDetails", "B"), with_account(row, "sellDetails", "SL")]
    assert set(one_record(generator, mappings, tmp_path / "ok", "equity_trade_events", row, sound)) >= {"buyDetails", "sellDetails"}
    # "Required if orderID is populated." / "Required if firmDesignatedID is populated."
    no_date = [side(row, "buyDetails", order_id="ORD1", side="B"), sound[1]]
    assert problems(generator, mappings, tmp_path / "a", "equity_trade_events", row, no_date) == (
        "missing buyDetails.orderKeyDate, required when orderID is given")
    no_type = [sound[0], side(row, "sellDetails", firm_designated_id="PROP1", side="SL")]
    assert problems(generator, mappings, tmp_path / "b", "equity_trade_events", row, no_type) == (
        "missing sellDetails.accountHolderType, required when firmDesignatedID is given")


def test_a_side_has_one_set_of_details_and_only_the_fields_of_its_event(generator, mappings, tmp_path):
    row = trade("MEOT")
    # "Limited to 1 set of details for each side."
    twice = [with_order(row, "buyDetails", "B", "ORD1"), with_order(row, "buyDetails", "B", "ORD2"), with_account(row, "sellDetails", "SL")]
    assert problems(generator, mappings, tmp_path / "a", "equity_trade_events", row, twice) == (
        "buyDetails has 2 sets of details; a side is limited to 1")
    # A fulfillment supplement has firm details only.
    supplement = fulfillment("MEOFS")
    quantity = dict(quantity=D("10.000000000000000000"))
    sides = [with_order(supplement, "firmDetails", "SL", **quantity), with_order(supplement, "clientDetails", "B", **quantity)]
    assert problems(generator, mappings, tmp_path / "b", "equity_fulfillment_events", supplement, sides) == (
        "'clientDetails' is not a detail field of MEOFS")
    # A trade supplement is of a buy order or of a sell order: it has one of the two.
    assert problems(generator, mappings, tmp_path / "c", "equity_trade_events", trade("MEOTS")) == (
        "a Trade Supplement has neither buyDetails nor sellDetails")


# ---------------------------------------------------------------- 4. the fields an event requires

def test_a_run_with_several_incomplete_records_lists_every_one_with_all_its_missing_fields(generator, mappings, tmp_path):
    order = full_row("fact_equity_order_events", "MENO", 1)
    del order["symbol"]                                   # a column that is not in the row
    order["side"] = None                                  # a NULL
    order["dept_type"] = ""                               # an empty text
    sound_order = full_row("fact_equity_order_events", "MENO", 2)
    t = trade("MEOT", 3, capacity=None)
    f = fulfillment("MEOF", 4)                            # no client details at all
    fs = fulfillment("MEOFS", 5)
    no_legs = multileg("MLNO", 6, order_type=None)        # no legs, and no order type
    bad_leg = multileg("MLOR", 7)
    other = multileg("MLNO", 8, cat_reporter_imid="WXYZ")
    allocation = full_row("fact_equity_allocation_events", "MEPA", 9, quantity=None, trade_date=None)
    details = {
        "equity_trade_events": [side(t, "buyDetails", order_key_date=TIMESTAMP, order_id="ORD1"), with_account(t, "sellDetails", "SL")],
        "equity_fulfillment_events": [side(fs, "firmDetails", order_key_date=TIMESTAMP, side="SL")],
        "multileg_order_events": legs(bad_leg)[:2] + [dict(multileg_order_event_sk="M7", leg_seq=3, leg_symbol="XYZ")] + legs(other),
    }
    listed = refused(generator, mappings, tmp_path, {
        "equity_order_events": [order, sound_order], "equity_trade_events": [t], "equity_fulfillment_events": [f, fs],
        "equity_allocation_events": [allocation], "multileg_order_events": [no_legs, bad_leg, other]}, details)
    # Every incomplete record, of every source, once, with all it lacks. The sound ones are not listed.
    assert listed == [
        ("equity_order_events", "ABCD", f"{EVENT_DAY}_MENO1", "missing symbol, deptType, side"),
        ("equity_trade_events", "ABCD", f"{EVENT_DAY}_MEOT3", "missing capacity, buyDetails.side"),
        ("equity_fulfillment_events", "ABCD", f"{EVENT_DAY}_MEOF4",
         "missing clientDetails; fulfillmentLinkType is Y, and firmDetails are not given: their orderID is required"),
        ("equity_fulfillment_events", "ABCD", f"{EVENT_DAY}_MEOFS5", "missing firmDetails.orderID, firmDetails.quantity"),
        ("equity_allocation_events", "ABCD", f"{EVENT_DAY}_MEPA9", "missing quantity, tradeDate"),
        ("multileg_order_events", "ABCD", f"{EVENT_DAY}_MLNO6", "missing orderType, legDetails"),
        ("multileg_order_events", "ABCD", f"{EVENT_DAY}_MLOR7", "missing legDetails[3].side, legDetails[3].legRatioQuantity"),
    ]
    # With those put right, the run writes every record.
    order.update(symbol="XYZ", side="B", dept_type="T")
    t["capacity"] = "A"
    allocation.update(quantity=D("5.000000000000000000"), trade_date=datetime.date(2026, 3, 6))
    no_legs["order_type"] = "LMT"
    details = {
        "equity_trade_events": [with_order(t, "buyDetails", "B"), with_account(t, "sellDetails", "SL")],
        "equity_fulfillment_events": [with_order(f, "clientDetails", "B"), with_order(f, "firmDetails", "SL", "REP1"),
                                      with_order(fs, "firmDetails", "SL", quantity=D("1.000000000000000000"))],
        "multileg_order_events": legs(no_legs) + legs(bad_leg) + legs(other),
    }
    files = run(generator, mappings, tmp_path, {
        "equity_order_events": [order, sound_order], "equity_trade_events": [t], "equity_fulfillment_events": [f, fs],
        "equity_allocation_events": [allocation], "multileg_order_events": [no_legs, bad_leg, other]}, details)
    assert [(x.reporter_imid, x.record_count) for x in files] == [("ABCD", 8), ("WXYZ", 1)]


def test_a_record_with_several_kinds_of_fault_is_listed_once_with_all_of_them(generator, mappings, tmp_path):
    row = trade("MEOT", side_details_ind="BUY", price=None, cat_reporter_imid="TOO LONG")
    sides = [with_order(row, "buyDetails", "B", firm_designated_id="PROP1"), with_order(row, "sellDetails", "SL")]
    [listed] = refused(generator, mappings, tmp_path, {"equity_trade_events": [row]}, {"equity_trade_events": sides})
    assert listed == ("equity_trade_events", "TOO LONG", f"{EVENT_DAY}_MEOT1", "; ".join([
        "cat_reporter_imid is 'TOO LONG', not a CAT Reporter IMID (Alphanumeric (7)), so the record has no file to go in",
        "missing price",
        "sideDetailsInd is BUY, and sellDetails are given",
        "buyDetails has both firmDesignatedID and orderID",
        "missing buyDetails.accountHolderType, required when firmDesignatedID is given",
    ]))


def test_a_value_that_cannot_be_written_is_listed_with_the_fields_that_are_missing_elsewhere(generator, mappings, tmp_path):
    bad = full_row("fact_equity_order_events", "MENO", 1, time_in_force="DAY")
    short = full_row("fact_equity_order_events", "MENO", 2, manual_flag=None)
    listed = refused(generator, mappings, tmp_path, {"equity_order_events": [bad, short]})
    assert [(r[2], r[3]) for r in listed] == [
        (f"{EVENT_DAY}_MENO1", "timeInForce: DAY needs a value of type Date, and 'DAY' gives it none"),
        (f"{EVENT_DAY}_MENO2", "missing manualFlag")]


def test_a_required_boolean_that_is_false_is_there(generator, mappings, tmp_path):
    row = full_row("fact_equity_order_events", "MENO", manual_flag=False, cust_dsp_intr_flag=False)
    record = one_record(generator, mappings, tmp_path, "equity_order_events", row)
    assert record["manualFlag"] is False and record["custDspIntrFlag"] is False


def test_route_modified_is_held_to_the_three_fields_its_table_spells_with_a_capital(generator, mappings, tmp_path):
    # Table 18 of v4.2.0r4 writes AffiliateFlag, IsoInd and DupROIDCond (PDF p.100), and so does the extract.
    with (REPO / "primary-sources" / "cat_im_equity_field_requirements.csv").open(newline="", encoding="utf-8") as handle:
        spelled = [r["field_name"] for r in csv.DictReader(handle) if r["event_code"] == "MEMR" and r["seq"] in ("27", "28", "31")]
    assert spelled == ["AffiliateFlag", "IsoInd", "DupROIDCond"]
    assert {"AffiliateFlag", "IsoInd", "DupROIDCond"} <= set(generator.load_field_requirements()["MEMR"].required)
    # A whole Route Modified event is written, with the three under the names the field mapping gives them.
    row = full_row("fact_equity_order_events", "MEMR")
    record = one_record(generator, mappings, tmp_path / "ok", "equity_order_events", row)
    assert record == expected_record("fact_equity_order_events", "MEMR")
    assert {"affiliateFlag", "isoInd", "dupROIDCond"} <= set(record) and "AffiliateFlag" not in record
    # Without them the record is refused: the capital does not hide the requirement.
    row.update(affiliate_flag=None, iso_ind=None, dup_roid_cond=None)
    assert problems(generator, mappings, tmp_path / "no", "equity_order_events", row) == "missing AffiliateFlag, IsoInd, DupROIDCond"


def test_the_requirements_are_read_from_primary_sources(generator, mappings, tmp_path):
    requirements = generator.load_field_requirements()
    # Against the extracts, read here without the generator.
    for name in generator.FIELD_REQUIREMENT_FILES:
        with (REPO / "primary-sources" / name).open(newline="", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        for event in {r["event_code"] for r in rows}:
            required = [r["field_name"] for r in rows if r["event_code"] == event and r["seq"].isdigit() and r["include_key"] == "R"]
            assert list(requirements[event].required) == required, event
    assert len(requirements) == 39 + 19 + 30          # equity, multi-leg, simple option
    assert requirements["MEOTS"].nested_required == {"buyDetails": ("side", "quantity"), "sellDetails": ("side", "quantity")}
    assert requirements["MEOFS"].nested_required == {"firmDetails": ("orderKeyDate", "orderID", "side", "quantity")}
    assert requirements["MLNO"].nested_required["legDetails"] == ("side", "legRatioQuantity")
    # The amendment has the sub-table of the fulfillment it amends.
    assert requirements["MEFA"].nested_required == requirements["MEOF"].nested_required == {"clientDetails": ("side",), "firmDetails": ("side",)}
    # Another folder gives other requirements: here, an allocation that no longer requires a symbol.
    folder = tmp_path / "requirements"
    folder.mkdir()
    for name in generator.FIELD_REQUIREMENT_FILES + (generator.FIELD_SUPERSEDED_FILE,):
        shutil.copy(REPO / "primary-sources" / name, folder / name)
    path = folder / "cat_im_equity_field_requirements.csv"
    text = path.read_text(encoding="utf-8")
    line = next(x for x in text.splitlines() if x.startswith("MEPA,") and ",symbol,R," in x)
    path.write_text(text.replace(line, line.replace(",symbol,R,", ",symbol,O,")), encoding="utf-8")
    allocation = full_row("fact_equity_allocation_events", "MEPA", symbol=None)
    assert problems(generator, mappings, tmp_path / "a", "equity_allocation_events", allocation) == "missing symbol"
    [written] = run(generator, mappings, tmp_path / "b", {"equity_allocation_events": [allocation]},
                    requirements=generator.load_field_requirements(folder))
    assert "symbol" not in records(written.path)[0]
    # No extracts, no run: a record that cannot be checked is not written.
    with pytest.raises(generator.SubmissionError, match="Field requirements not found"):
        generator.load_field_requirements(tmp_path / "nowhere")
    with pytest.raises(generator.IncompleteRecordsError, match="no field requirements for the event MEPA"):
        run(generator, mappings, tmp_path / "c", {"equity_allocation_events": [full_row("fact_equity_allocation_events", "MEPA")]}, requirements={})


def test_the_generator_and_the_validator_agree_on_whose_side_details_refer_to_whose(generator):
    sys.path.insert(0, str(REPO / "guardrails"))
    import validate_field_requirements
    assert validate_field_requirements.EQUITY_SIDE_DETAILS_BY_REFERENCE == {"MEFA": "MEOF"}
    assert validate_field_requirements.OPTION_SIDE_DETAILS_BY_REFERENCE == {"MOFA": "MOOF"}
    assert generator.SIDE_DETAILS_BY_REFERENCE == {**validate_field_requirements.EQUITY_SIDE_DETAILS_BY_REFERENCE,
                                                   **validate_field_requirements.OPTION_SIDE_DETAILS_BY_REFERENCE}


# ---------------------------------------------------------------- 5. the multi-leg supplement

def supplement(n=1, **values):
    """A Multi-Leg Order Supplement with nothing in it but what every supplement has."""
    row = multileg("MLOS", n, aggregated_orders_json=None, firm_designated_id=None, sender_imid=None, destination=None,
                   destination_type=None, routed_order_id=None, session=None, route_rejected_flag=False)
    row.update(values)
    return row


NEEDS_LEGS = ("a supplement with no aggregated orders and no FDID, whose routeRejectedFlag is false, must have legDetails, "
              "and its legs cannot be written: Gold gives it all the legs of its order, not the additional ones")
AGGREGATED = '[{"orderID":"AGG1","orderKeyDate":"20260306T000000"},{"orderID":"AGG2","orderKeyDate":"20260306T000000","quantity":25}]'


def test_a_supplement_that_adds_aggregated_orders_is_written_and_never_with_the_orders_legs(generator, mappings, tmp_path):
    row = supplement(aggregated_orders_json=AGGREGATED)
    # Gold gives the supplement all three legs of its order. They are not its own: none is written.
    record = one_record(generator, mappings, tmp_path, "multileg_order_events", row, legs(row))
    assert "legDetails" not in record
    assert record["aggregatedOrders"] == [{"orderID": "AGG1", "orderKeyDate": "20260306T000000"},
                                          {"orderID": "AGG2", "orderKeyDate": "20260306T000000", "quantity": 25}]
    assert record["type"] == "MLOS" and record["routeRejectedFlag"] is False
    # The same without leg rows in Gold.
    assert one_record(generator, mappings, tmp_path / "none", "multileg_order_events", row) == record
    # A whole supplement, every field of Table 122 but the legs.
    whole = multileg("MLOS")
    assert one_record(generator, mappings, tmp_path / "whole", "multileg_order_events", whole, legs(whole)) == expected_record(MULTILEG, "MLOS")


ROUTE_LINK = dict(routed_order_id="RO1", sender_imid="123:ABCD", destination="XNYS", destination_type="E", session="S1")


@pytest.mark.parametrize("carries", [
    dict(firm_designated_id="FDID1"),                    # the FDID that was not available when the order came
    dict(route_rejected_flag=True),                      # a route the venue rejected
    dict(route_rejected_flag=True, **ROUTE_LINK),        # the same, naming the route it is of
    dict(firm_designated_id="FDID1", **ROUTE_LINK),
])
def test_a_supplement_that_carries_something_else_is_written_without_legs(generator, mappings, tmp_path, carries):
    row = supplement(**carries)
    record = one_record(generator, mappings, tmp_path, "multileg_order_events", row, legs(row))
    assert "legDetails" not in record and "aggregatedOrders" not in record


def test_a_route_link_does_not_take_the_place_of_legs(generator, mappings, tmp_path):
    # Table 122, row 19 (PDF p.316): legDetails "Must be populated when the aggregatedOrders and firmDesignatedID fields
    # are blank and when the routeRejectedFlag is 'false'." The Route Linkage Key fields say which route the supplement
    # is of. A supplement with them and nothing else still needs legs, which cannot be written: it is refused.
    row = supplement(**ROUTE_LINK)
    assert row["route_rejected_flag"] is False and row["aggregated_orders_json"] is None and row["firm_designated_id"] is None
    assert problems(generator, mappings, tmp_path / "no", "multileg_order_events", row, legs(row)) == NEEDS_LEGS
    # The same supplement of a route that was rejected is written.
    rejected = supplement(route_rejected_flag=True, **ROUTE_LINK)
    record = one_record(generator, mappings, tmp_path / "ok", "multileg_order_events", rejected, legs(rejected))
    assert record["routedOrderID"] == "RO1" and record["routeRejectedFlag"] is True and "legDetails" not in record
    assert generator.SUPPLEMENT_CARRIES == ("aggregatedOrders", "firmDesignatedID")


def test_a_supplement_that_can_only_be_adding_legs_is_refused_and_listed(generator, mappings, tmp_path):
    needs, also_needs, sound, order = supplement(1), supplement(2), supplement(3, aggregated_orders_json=AGGREGATED), multileg("MLNO", 4)
    listed = refused(generator, mappings, tmp_path, {"multileg_order_events": [needs, sound, also_needs, order]},
                     {"multileg_order_events": legs(needs) + legs(sound) + legs(also_needs) + legs(order)})
    assert listed == [("multileg_order_events", "ABCD", f"{EVENT_DAY}_MLOS1", NEEDS_LEGS),
                      ("multileg_order_events", "ABCD", f"{EVENT_DAY}_MLOS2", NEEDS_LEGS)]
    # Without the two, the run writes the supplement that adds aggregated orders and the order with its legs.
    [written] = run(generator, mappings, tmp_path, {"multileg_order_events": [sound, order]},
                    {"multileg_order_events": legs(sound) + legs(order)})
    mlos, mlno = records(written.path)
    assert "legDetails" not in mlos and len(mlno["legDetails"]) == 3


def test_legs_that_cannot_be_ordered_are_refused(generator, mappings, tmp_path):
    row = multileg("MLNO")
    same = [dict(leg, leg_seq=1) for leg in legs(row)]
    assert problems(generator, mappings, tmp_path / "a", "multileg_order_events", row, same) == (
        "the legs cannot be put in order: leg_seq is [1, 1, 1]; missing legDetails")
    none = [dict(leg, leg_seq=None) for leg in legs(row)]
    assert problems(generator, mappings, tmp_path / "b", "multileg_order_events", row, none) == (
        "the legs cannot be put in order: leg_seq is [None, None, None]; missing legDetails")
    # Legs of another event are not this event's.
    other = legs(multileg("MLNO", 2))
    assert problems(generator, mappings, tmp_path / "c", "multileg_order_events", row, other) == "missing legDetails"
