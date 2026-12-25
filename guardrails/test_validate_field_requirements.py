"""
Tests for the reader of the specification's event field tables.

Each test gives the reader a small piece of text laid out the way the
specification lays out a table, with one of the things that make the real
tables hard to read: a page break inside a row, a number inside a
description, a sub-table, a row with no Include Key. The last tests run the
reader and the field-mapping check on the pinned PDF and the committed files.

Run: python3 guardrails/test_validate_field_requirements.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import validate_field_requirements as v  # noqa: E402

HEAD = (
    "5.2.1. Multi-Leg New Order Event Some words about the event. "
    "Table 100: Multi-Leg New Order Event Specifications Multi-Leg New Order (MLNO) "
    "Seq # Field Name Data Type Description Include Key "
    "1 actionType Choice What the record is. R "
    "2 errorROEID Unsigned Required for a repair. C "
    "3 firmROEID Text (64) The record's identifier. R "
    "4 type Message Type MLNO R "
)
FOOT = " Version 4.1.0 r15 250 Multi-Leg New Order (MLNO) Seq # Field Name Data Type Description Include Key "


def _rows(body, page=10):
    return v.extract([(page, HEAD + body)])


def _keys(rows):
    return {r["seq"]: (r["field_name"], r["include_key"]) for r in rows}


def test_plain_rows():
    rows = _rows("5 CATReporterIMID CAT Reporter IMID The reporter. O 6 orderKeyDate Timestamp The key date. R")
    assert _keys(rows)["5"] == ("CATReporterIMID", "O")
    assert _keys(rows)["6"] == ("orderKeyDate", "R")
    assert all(r["event_code"] == "MLNO" and r["section"] == "5.2.1" and r["table"] == "100" for r in rows)


def test_key_before_a_page_break_inside_the_row():
    # The last column sits at the foot of the row's first page; the description runs on.
    rows = _rows("5 solicitationFlag Boolean Originated in response to R" + FOOT + "an RFQ or other solicitation. 6 price Price The net price. C")
    assert _keys(rows)["5"] == ("solicitationFlag", "R")
    assert _keys(rows)["6"] == ("price", "C")


def test_key_after_a_page_break_between_rows():
    rows = _rows("5 quantity Real Quantity The number of units. R" + FOOT + "6 minQty Whole Quantity The minimum. C")
    assert _keys(rows)["5"] == ("quantity", "R")
    assert _keys(rows)["6"] == ("minQty", "C")


def test_appendix_letter_before_a_page_break_is_not_a_key():
    rows = _rows("5 aggregatedOrders Aggregated Orders Refer to Appendix C" + FOOT + "for the linkage requirements. O")
    assert _keys(rows)["5"] == ("aggregatedOrders", "O")


def test_number_inside_a_description_is_not_a_row():
    # "6 or" and "6 legs" follow the expected sequence number, but no data type follows them.
    rows = _rows("5 numberOfLegs Whole Quantity Must be 2 to 6 or more; 6 legs at most. R 6 priceType Choice How the price is given. C")
    assert _keys(rows)["5"] == ("numberOfLegs", "R")
    assert _keys(rows)["6"] == ("priceType", "C")
    assert len([r for r in rows if ".n." not in r["seq"]]) == 6


def test_sub_table_rows_and_the_rows_after_them():
    body = (
        "5 legDetails Leg Details See Table 101: Leg Details below. R "
        "6 deptType Choice The desk. R "
        "Table 101: Leg Details Leg Details The Leg Details associated with field: legDetails "
        "Seq # Field Name Data Type Description Include Key "
        "5.n.1 legRefID Text (64) Identifier of the leg. O "
        "5.n.2 side Choice The side of the leg. R "
    )
    keys = _keys(_rows(body))
    assert keys["5"] == ("legDetails", "R")
    assert keys["6"] == ("deptType", "R")
    assert keys["5.n.1"] == ("legRefID", "O")
    assert keys["5.n.2"] == ("side", "R")


def test_framed_sub_table():
    body = (
        "5 aggregatedOrders Aggregated Orders The orders being combined. C "
        "Aggregated Orders \u2013 Start For each order n, the following values are required. "
        "5.n.1 orderID Text (64) The order. R "
        "5.n.2 orderKeyDate Timestamp Its key date. R "
        "Aggregated Orders \u2013 End "
        "6 representativeInd Choice Whether representative. R"
    )
    keys = _keys(_rows(body))
    assert keys["5"] == ("aggregatedOrders", "C")
    assert keys["5.n.2"] == ("orderKeyDate", "R")
    assert keys["6"] == ("representativeInd", "R")


def test_rows_without_an_include_key():
    rows = _rows("5 retiredFieldPosition Field position is retired and must remain blank. 6 reservedForFutureUse Field is reserved. 7 price Price The price. C")
    keys = _keys(rows)
    assert keys["5"] == ("retiredFieldPosition", "")
    assert keys["6"] == ("reservedForFutureUse", "")
    assert keys["7"] == ("price", "C")


def test_missing_key_is_an_error_not_a_guess():
    try:
        _rows("5 price Price The net price of the order")
    except v.ExtractionError as error:
        assert "price" in str(error)
    else:
        raise AssertionError("a row with no Include Key was accepted")


def test_two_possible_keys_is_an_error_not_a_guess():
    try:
        _rows("5 price Price The price, or R" + FOOT + "the limit. C")
    except v.ExtractionError as error:
        assert "more than one" in str(error)
    else:
        raise AssertionError("a row with two different keys was accepted")


def test_next_section_ends_the_table():
    body = (
        "5 price Price The price. C "
        "Linkage Keys for this Reportable Event: Order Key: orderKeyDate, CATReporterIMID, orderID "
        "5.2.2. Multi-Leg Order Route Event Text with 6 quantity Real Quantity in it. R"
    )
    rows = _rows(body)
    assert [r["seq"] for r in rows] == ["1", "2", "3", "4", "5"]
    assert _keys(rows)["5"] == ("price", "C")


def test_page_numbers_follow_the_rows():
    rows = v.extract([(10, HEAD + "5 price Price The price. C"), (11, "6 quantity Real Quantity Units. R")])
    assert _keys(rows)["6"] == ("quantity", "R")
    assert {r["seq"]: r["pdf_page"] for r in rows}["5"] == "10"
    assert {r["seq"]: r["pdf_page"] for r in rows}["6"] == "11"


def test_shape_check_catches_a_missing_event():
    rows = _rows("5 price Price The price. C")
    assert v.check_shape(rows, {"MLNO"}) == []
    problems = v.check_shape(rows, {"MLNO", "MLOR"})
    assert any("MLOR" in p for p in problems), problems


def test_committed_csv_matches_the_pinned_pdf():
    import json
    pins = json.loads(v.PINS_FILE.read_text(encoding="utf-8"))["cat_im_spec"]
    rows = v.extract(v.section_pages(v.REPO / "primary-sources" / pins["filename"]))
    sections = v.load_event_sections("ML")
    assert v.check_shape(rows, set(sections), v.MULTILEG, sections) == []
    assert rows == v.read_csv()


def test_committed_field_mapping_agrees_with_the_csv():
    assert v.check_field_mapping(v.read_csv()) == []


def test_field_mapping_check_catches_a_wrong_row():
    rows = [dict(r) for r in v.read_csv()]
    # Make deptType optional on MLNO: the mapping calls it required, and must now be reported.
    for row in rows:
        if row["event_code"] == "MLNO" and row["field_name"] == "deptType":
            row["include_key"] = "O"
    problems = v.check_field_mapping(rows)
    assert any("dept_type" in p and "required should be N" in p for p in problems), problems
    # Take deptType off MLOA: the mapping lists MLOA for it, and must now be reported.
    rows = [r for r in v.read_csv() if not (r["event_code"] == "MLOA" and r["field_name"] == "deptType")]
    problems = v.check_field_mapping(rows)
    assert any("dept_type" in p and "the row lists" in p for p in problems), problems


# ---------------------------------------------------------------- equity events (Section 4)

EQ_HEAD = (
    "4.1. New Order Event Some words about the event. "
    "Table 16: New Order Event Field Specifications New Order (MENO) "
    "Seq # Field Name Data Type Description Include Key "
    "1 actionType Choice What the record is. R "
    "2 errorROEID Unsigned Required for a repair. C "
    "3 firmROEID Text (64) The record's identifier. R "
    "4 type Message Type MENO R "
)
EQ_FOOT = " Version 4.1.0 r15 51 New Order (MENO) Seq # Field Name Data Type Description Include Key "


def _eq_rows(body, page=88):
    return v.extract([(page, EQ_HEAD + body)], v.EQUITY)


def test_equity_plain_rows():
    rows = _eq_rows("5 CATReporterIMID CAT Reporter IMID The reporter. O 6 orderKeyDate Timestamp The key date. R")
    assert _keys(rows)["5"] == ("CATReporterIMID", "O")
    assert all(r["event_code"] == "MENO" and r["section"] == "4.1" and r["table"] == "16" for r in rows)


def test_equity_tables_are_not_read_as_multi_leg():
    # Each family reads its own captions: the multi-leg reader finds no table in equity text.
    try:
        v.extract([(88, EQ_HEAD)])
    except v.ExtractionError as error:
        assert "no multi-leg event table" in str(error)
    else:
        raise AssertionError("the multi-leg reader read an equity table")


def test_equity_sub_table_after_the_event_table():
    # Aggregated Orders, Trade Side Details and Fulfillment Side Details follow their event
    # table and number their rows <seq>.1.n. The caption is not an event table.
    body = (
        "5 askAggregatedOrders Aggregated Orders See Table 40: Aggregated Orders. C "
        "6 validUntilDuration Real Quantity How long the response stands. O "
        "Table 40: Aggregated Orders The Aggregated Order Details associated with fields: askAggregatedOrders: "
        "<seq>.1.1 orderID Text (64) The order represented. R "
        "<seq>.1.2 orderKeyDate Timestamp Its key date. R "
        "<seq>.1.3 quantity Real Quantity Required for a partial quantity. C "
        "Linkage Keys for this Reportable Event: Quote Key"
    )
    keys = _keys(_eq_rows(body))
    assert keys["5"] == ("askAggregatedOrders", "C")
    assert keys["6"] == ("validUntilDuration", "O")
    assert keys["<seq>.1.1"] == ("orderID", "R")
    assert keys["<seq>.1.3"] == ("quantity", "C")
    assert len(keys) == 9


def test_equity_side_details_data_type_starts_a_row():
    rows = _eq_rows("5 buyDetails Trade Side Details See Table 49: Trade Side Details below. C 6 fulfillmentDetails Fulfillment Side Details The firm side. R")
    assert _keys(rows)["5"] == ("buyDetails", "C")
    assert _keys(rows)["6"] == ("fulfillmentDetails", "R")


def test_equity_footnote_between_the_key_and_the_footer():
    # The row's key sits at the foot of the page, then a footnote, then the footer.
    rows = _eq_rows("5 quoteStatus Choice Whether the quote is a new event, a firm R 13 Refer to CAT FAQ J5 for additional information." + EQ_FOOT + "quote or not. 6 price Price The price. C")
    assert _keys(rows)["5"] == ("quoteStatus", "R")
    assert _keys(rows)["6"] == ("price", "C")


def test_equity_reference_to_a_section_does_not_end_the_table():
    rows = _eq_rows("5 multiLegInd Boolean Refer to Section 4.2 for guidance. R 6 price Price The price. C")
    assert _keys(rows)["6"] == ("price", "C")
    assert {r["section"] for r in rows} == {"4.1"}


def test_equity_heading_ends_the_table():
    body = (
        "5 price Price The price. C Linkage Keys for this Reportable Event: Order Key "
        "4.2. New Order Supplement Event A supplement. 6 notARow Text (10) This is prose, not a row. R"
    )
    rows = _eq_rows(body)
    assert [r["seq"] for r in rows] == ["1", "2", "3", "4", "5"]
    assert _keys(rows)["5"] == ("price", "C")


def test_shape_check_catches_a_table_read_under_the_wrong_heading():
    rows = _eq_rows("5 price Price The price. C")
    problems = v.check_shape(rows, {"MENO"}, v.EQUITY, {"MENO": "4.9"})
    assert any("MENO" in p and "4.9" in p for p in problems), problems
    assert v.check_shape(rows, {"MENO"}, v.EQUITY, {"MENO": "4.1"}) == []


def test_shape_check_catches_a_repeated_sequence_number():
    rows = _eq_rows("5 price Price The price. C")
    problems = v.check_shape(rows + [dict(rows[-1])], {"MENO"}, v.EQUITY)
    assert any("occurs twice" in p for p in problems), problems


def test_committed_equity_csv_matches_the_pinned_pdf():
    import json
    pins = json.loads(v.PINS_FILE.read_text(encoding="utf-8"))["cat_im_spec"]
    rows = v.extract(v.section_pages(v.REPO / "primary-sources" / pins["filename"], v.EQUITY), v.EQUITY)
    sections = v.load_event_sections("ME")
    assert v.check_shape(rows, set(sections), v.EQUITY, sections) == []
    assert rows == v.read_csv(v.EQUITY.csv_path)
    assert len({r["event_code"] for r in rows}) == 39


# ---------------------------------------------------------------- every table is read to its end
#
# Until 2026-12-25 two equity tables were read short: Order Modified (MEOM) to row 50 of 54, and Order
# Effective (MEOE) to row 17 of 33. A test here, "no equity table is cut short", passed all the same: it
# looked for the next row in the same pages and between the same captions as the reader, so it was blind
# where the reader was. What replaces it reads the PDF another way; see last_rows_by_headings.

def _pinned_texts():
    import json
    pins = json.loads(v.PINS_FILE.read_text(encoding="utf-8"))["cat_im_spec"]
    return v.pdf_texts(v.REPO / "primary-sources" / pins["filename"])


def test_every_event_table_of_the_pdf_is_found_by_its_headings():
    by_headings = v.last_rows_by_headings(_pinned_texts())
    # Every event of the specification has a table: 39 equity, 35 option, 25 multi-leg.
    assert len(by_headings) == 99
    assert {code[:2] for code in by_headings} == {"ME", "MO", "ML"}
    assert sum(code.startswith("ME") for code in by_headings) == 39
    assert sum(code.startswith("ML") for code in by_headings) == 25
    # The two tables that were read short, with the page their last row is on.
    assert by_headings["MEOM"] == (54, 137)
    assert by_headings["MEOE"] == (33, 197)


def test_both_extracts_reach_the_last_row_of_every_table():
    by_headings = v.last_rows_by_headings(_pinned_texts())
    for scope in v.SCOPES:
        rows = v.read_csv(scope.csv_path)
        assert v.check_last_rows(rows, by_headings) == [], scope.name
        last = {}
        for row in rows:
            if row["seq"].isdigit():
                last[row["event_code"]] = max(last.get(row["event_code"], 0), int(row["seq"]))
        assert last == {code: by_headings[code][0] for code in last}, scope.name


def test_the_rows_that_were_missing_are_in_the_extract():
    rows = {(r["event_code"], r["seq"]): (r["field_name"], r["include_key"], r["pdf_page"]) for r in v.read_csv(v.EQUITY.csv_path)}
    assert [rows[("MEOM", str(n))] for n in (51, 52, 53, 54)] == [
        ("nbboSource", "A", "137"), ("nbboTimestamp", "A", "137"), ("netPrice", "C", "137"), ("BFMMFlag", "C", "137")]
    meoe = [rows[("MEOE", str(n))][:2] for n in range(18, 34)]
    assert meoe == [
        ("quantity", "C"), ("minQty", "C"), ("orderType", "R"), ("seqNum", "A"), ("atsDisplayInd", "A"), ("displayPrice", "C"),
        ("workingPrice", "C"), ("displayQty", "C"), ("nbbPrice", "A"), ("nbbQty", "A"), ("nboPrice", "A"), ("nboQty", "A"),
        ("nbboSource", "A"), ("nbboTimestamp", "A"), ("triggerPrice", "C"), ("netPrice", "C")]
    assert rows[("MEOE", "33")][2] == "197"
    # The row before the page break keeps its key: "17 price ... Required if the field C <page> changed when ..."
    assert rows[("MEOE", "17")][:2] == ("price", "C")
    assert len(rows) == 1041


def test_a_table_read_short_is_reported():
    by_headings = v.last_rows_by_headings(_pinned_texts())
    rows = v.read_csv(v.EQUITY.csv_path)
    # The extract as it was: MEOM without its last four rows, MEOE without its last sixteen.
    short = [r for r in rows if not ((r["event_code"] == "MEOM" and r["seq"].isdigit() and int(r["seq"]) > 50)
                                     or (r["event_code"] == "MEOE" and r["seq"].isdigit() and int(r["seq"]) > 17))]
    assert len(rows) - len(short) == 20
    assert v.check_last_rows(short, by_headings) == [
        "MEOE: the table was read to row 17, and the PDF has row 33 for it on page 197; the table was not read to its end",
        "MEOM: the table was read to row 50, and the PDF has row 54 for it on page 137; the table was not read to its end",
    ]
    # An event with no table at all in the PDF is reported too.
    assert v.check_last_rows([{"event_code": "MEZZ", "seq": "1"}], by_headings) == [
        "MEZZ: no page of the PDF has the event's name over the column headings"]


def test_the_pages_read_reach_the_last_page_of_the_last_table():
    import json
    pins = json.loads(v.PINS_FILE.read_text(encoding="utf-8"))["cat_im_spec"]
    numbers = [number for number, _text in v.section_pages(v.REPO / "primary-sources" / pins["filename"], v.EQUITY)]
    # Order Effective, the last equity table, is captioned on page 194 and ends on page 197.
    assert 197 in numbers and numbers == list(range(numbers[0], numbers[-1] + 1))


HEADINGS_TEXT = "Seq # Field Name Data Type Description Include Key "
SECOND = (
    "4.2. New Order Supplement Event A supplement. "
    "Table 17: New Order Supplement Event Field Specifications New Order Supplement (MENOS) " + HEADINGS_TEXT
    + "1 actionType Choice What the record is. R "
    "2 errorROEID Unsigned Required for a repair. Must be blank when C "
)


def test_a_table_that_ends_after_the_next_one_starts_is_read_to_its_end():
    # The text of a page is not always in reading order. Here the first table's last rows come after the
    # caption and first rows of the second, under the first table's name and column headings: the order
    # the PDF gives the page where Order Modified ends and its supplement begins.
    first_page = EQ_HEAD + "5 price Price The price. C "
    second_page = (
        "Linkage Keys for this Reportable Event: Order Key " + SECOND
        + "New Order (MENO) " + HEADINGS_TEXT
        + "6 nbboSource Choice Where the quote came from. A 7 netPrice Price The net price. C "
    )
    third_page = (
        "New Order Supplement (MENOS) " + HEADINGS_TEXT + "actionType is NEW. "
        "3 firmROEID Text (64) The record's identifier. R 4 type Message Type MENOS R"
    )
    rows = v.extract([(88, first_page), (89, second_page), (90, third_page)], v.EQUITY)
    meno = [(r["seq"], r["field_name"], r["include_key"], r["section"], r["table"], r["pdf_page"]) for r in rows if r["event_code"] == "MENO"]
    assert meno[4:] == [("5", "price", "C", "4.1", "16", "88"), ("6", "nbboSource", "A", "4.1", "16", "89"), ("7", "netPrice", "C", "4.1", "16", "89")]
    menos = [(r["seq"], r["field_name"], r["include_key"], r["section"]) for r in rows if r["event_code"] == "MENOS"]
    # The supplement's second row keeps its own key, not the key of the row that follows it on the page.
    assert menos == [("1", "actionType", "R", "4.2"), ("2", "errorROEID", "C", "4.2"), ("3", "firmROEID", "R", "4.2"), ("4", "type", "R", "4.2")]


def test_the_same_page_read_without_the_repeated_headings_stops_short_and_is_reported():
    # What the reader did before: without the first table's name over its headings, rows 6 and 7 belong
    # to no table it is reading. The check on the last row is what says so.
    first_page = EQ_HEAD + "5 price Price The price. C "
    second_page = "Linkage Keys for this Reportable Event: Order Key " + SECOND + "6 nbboSource Choice Where the quote came from. A 7 netPrice Price The net price. C "
    rows = v.extract([(88, first_page), (89, second_page)], v.EQUITY)
    assert max(int(r["seq"]) for r in rows if r["event_code"] == "MENO") == 5
    with_headings = second_page.replace("6 nbboSource", "New Order (MENO) " + HEADINGS_TEXT + "6 nbboSource")
    by_headings = v.last_rows_by_headings([first_page, with_headings])
    assert by_headings["MENO"] == (7, 2)
    assert v.check_last_rows(rows, by_headings)[0].startswith("MENO: the table was read to row 5, and the PDF has row 7")


def test_the_second_read_is_not_misled_by_sub_tables_or_numbers_in_sentences():
    page = (
        EQ_HEAD + "5 buyDetails Trade Side Details See Table 49. C 6 price Price At least 100 shares, or 12 Choice options. R "
        "Table 49: Trade Side Details The details: " + HEADINGS_TEXT
        + "<seq>.1.1 orderKeyDate Timestamp The key date. C <seq>.1.2 orderID Text (64) The order. C "
        "12.n.3 quantity Real Quantity A part. C 15 reservedForFutureUse Field is Reserved for Future Use. "
    )
    # Rows 5 and 6, and the keyless row 15. Not "<seq>.1.2", not "12.n.3", and not "12 Choice".
    assert v.last_rows_by_headings([page]) == {"MENO": (15, 1)}
    # The table of contents is not a table.
    assert v.last_rows_by_headings(["4.1. New Order Event ..... 51 " + page]) == {}


def test_committed_equity_field_mapping_agrees_with_the_csv():
    assert v.check_equity_field_mapping(v.read_csv(v.EQUITY.csv_path)) == []


def test_equity_mapping_check_catches_a_wrong_row():
    rows = [dict(r) for r in v.read_csv(v.EQUITY.csv_path)]
    # Make symbol optional on MENO: the mapping calls it required, and must now be reported.
    for row in rows:
        if row["event_code"] == "MENO" and row["field_name"] == "symbol":
            row["include_key"] = "O"
    problems = v.check_equity_field_mapping(rows)
    assert any("fact_equity_order_events.symbol" in p and "required should be N" in p for p in problems), problems
    # Take quantity off MEFA: the mapping lists MEFA for it, and must now be reported.
    rows = [r for r in v.read_csv(v.EQUITY.csv_path) if not (r["event_code"] == "MEFA" and r["field_name"] == "quantity" and r["seq"].isdigit())]
    problems = v.check_equity_field_mapping(rows)
    assert any("fact_equity_fulfillment_events.quantity" in p and "the row lists" in p for p in problems), problems


def test_equity_mapping_check_catches_an_unmapped_field():
    # A field the specification adds to an event table has no mapping row, and must be reported.
    rows = [dict(r) for r in v.read_csv(v.EQUITY.csv_path)]
    extra = dict(next(r for r in rows if r["event_code"] == "MEPA" and r["field_name"] == "symbol"), field_name="newField", seq="99", include_key="C")
    problems = v.check_equity_field_mapping(rows + [extra])
    assert any("no row maps newField for fact_equity_allocation_events" in p for p in problems), problems


def test_equity_mapping_check_catches_a_side_detail_row():
    # quantity is required in the side details of MEOTS only; say so for MEOT as well and the row no longer matches.
    rows = [dict(r) for r in v.read_csv(v.EQUITY.csv_path)]
    extra = dict(next(r for r in rows if r["event_code"] == "MEOT" and r["seq"] == "<seq>.1.3"), field_name="quantity", seq="<seq>.1.9", include_key="C")
    problems = v.check_equity_field_mapping(rows + [extra])
    assert any("fact_equity_trade_sides.quantity" in p for p in problems), problems


def test_side_details_by_reference_are_what_the_pdf_says():
    # MEFA has clientDetails and firmDetails but no sub-table of its own. Its rows refer to a table by
    # number, and that table is the sub-table that follows the Order Fulfillment event (MEOF).
    import json
    import re
    pins = json.loads(v.PINS_FILE.read_text(encoding="utf-8"))["cat_im_spec"]
    words = v.normalise(v.section_pages(v.REPO / "primary-sources" / pins["filename"], v.EQUITY))
    text = " ".join(word for word in words if word != v.HEADINGS)
    starts = [(m.start(), m.group(1)) for m in re.finditer(r"Table \d+: [^\u0000]{0,150}?\((ME[A-Z]+)\) 1 actionType ", text)]
    span = {code: text[position:(starts[i + 1][0] if i + 1 < len(starts) else len(text))] for i, (position, code) in enumerate(starts)}
    for event, source in v.EQUITY_SIDE_DETAILS_BY_REFERENCE.items():
        referred = set(re.findall(r"(?:clientDetails|firmDetails|buyDetails|sellDetails) (?:Fulfillment|Trade) Side Details Refer to [A-Za-z ]+ in Table (\d+):", span[event]))
        assert len(referred) == 1, (event, referred)
        table = referred.pop()
        # The table of that number is captioned inside the source event's part of the text, and has rows there.
        assert re.search(rf"Table {table}: (?:Fulfillment|Trade) Side Details [^\u0000]{{0,400}}?<seq>\.1\.1 ", span[source]), (event, source, table)
        assert "<seq>.1.1 " not in span[event], f"{event} has a sub-table of its own"


def test_an_event_with_side_detail_fields_and_no_sub_table_is_reported():
    # Without the reference, MEFA's side details have no definition, and the check must say so.
    rows = v.read_csv(v.EQUITY.csv_path)
    saved = dict(v.EQUITY_SIDE_DETAILS_BY_REFERENCE)
    v.EQUITY_SIDE_DETAILS_BY_REFERENCE.clear()
    try:
        problems = v.check_equity_field_mapping(rows)
    finally:
        v.EQUITY_SIDE_DETAILS_BY_REFERENCE.update(saved)
    assert any(p.startswith("MEFA: its table has a side-detail field but no side-detail sub-table") for p in problems), problems[:3]


if __name__ == "__main__":
    tests = [value for name, value in globals().items() if name.startswith("test_") and callable(value)]
    failed = 0
    for test in tests:
        try:
            test()
            print(f"  PASS  {test.__name__}")
        except AssertionError as error:
            failed += 1
            print(f"  FAIL  {test.__name__}: {error}")
    print()
    print(f"{len(tests) - failed}/{len(tests)} tests passed")
    sys.exit(1 if failed else 0)
