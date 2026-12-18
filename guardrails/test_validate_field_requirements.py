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
    assert v.check_shape(rows, v.load_multileg_codes()) == []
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
