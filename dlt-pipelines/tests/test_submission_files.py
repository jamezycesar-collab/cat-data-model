# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""The files the submission generator writes, and the JSON types inside them.

CAT IM Tech Specs v4.2.0r4. Data types: Section 2.5.1, Table 3 (PDF pp.52-59).
File names: Section 6.1.1, Table 126 (PDF pp.321-322). Lines and files:
Sections 6.1.2.1 and 6.1.3 (PDF pp.322, 325). Order types: Appendix G, orderType
(PDF p.430).

These tests need no Spark: they give the generator rows as Gold holds them.
"""
from __future__ import annotations

import bz2
import datetime
import decimal
import hashlib
import importlib.util
import json
import pathlib
import re
import sys
from zoneinfo import ZoneInfo

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from cat_rows import full_row  # noqa: E402

REPO = pathlib.Path(__file__).resolve().parents[2]
GENERATOR = REPO / "ddl" / "gold" / "07_submission_generator.py"
D = decimal.Decimal
EASTERN = ZoneInfo("America/New_York")
# A run on the evening of 9 March 2026, Eastern Time, for the events of 6 March.
RUN_AT = datetime.datetime(2026, 3, 9, 18, 5, 7, 123456, tzinfo=EASTERN)
EVENT_DAY = "20260306"


@pytest.fixture(scope="module")
def generator():
    spec = importlib.util.spec_from_file_location("submission_generator_files_under_test", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module          # dataclasses look the module up by name
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def mappings(generator):
    return generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")


# Each row has a value in every column its event's fields are mapped to (cat_rows.full_row), so that it
# carries every field the event requires. What a test is about is set on top of that.

def order(n, reporter="ABCD", **values):
    """A New Order event (MENO) as fact_equity_order_events holds it."""
    row = full_row("fact_equity_order_events", "MENO", firm_roe_id=f"{EVENT_DAY}_O{n}", cat_reporter_imid=reporter,
                   action_type="NEW", error_roe_id=None, order_type="LMT", price=D("10.010000000000000000"),
                   quantity=D("500.000000000000000000"), time_in_force="DAY=20260306", handling_instructions=None,
                   ats_order_type=None, aggregated_orders_json=None)
    row.update(values)
    return row


def allocation(n, reporter="ABCD", **values):
    row = full_row("fact_equity_allocation_events", "MEPA", firm_roe_id=f"{EVENT_DAY}_A{n}", cat_reporter_imid=reporter,
                   action_type="NEW", error_roe_id=None, price=D("10.010000000000000000"), quantity=D("100.000000000000000000"),
                   trade_date=datetime.date(2026, 3, 6), settlement_date=datetime.date(2026, 3, 9))
    row.update(values)
    return row


def multileg(n, reporter="ABCD", **values):
    """A Multi-Leg New Order event (MLNO). Its two legs are given to the generator by write()."""
    row = full_row("fact_multileg_order_events", "MLNO", firm_roe_id=f"{EVENT_DAY}_M{n}", cat_reporter_imid=reporter,
                   action_type="NEW", error_roe_id=None, order_type="MKT", time_in_force="IOC",
                   quantity=D("10.000000000000000000"), handling_instructions=None, aggregated_orders_json=None,
                   multileg_order_event_sk=f"{reporter}-{n}")
    row.update(values)
    return row


def legs_of(rows) -> list[dict]:
    """Two legs for each multi-leg order, as fact_multileg_order_legs holds them."""
    return [dict(multileg_order_event_sk=row["multileg_order_event_sk"], leg_seq=seq, leg_option_id=f"XYZ   260320C0010{seq}000",
                 leg_side=side, leg_ratio_quantity=D("1.000000000000000000"))
            for row in rows for seq, side in ((1, "B"), (2, "SL"))]


def read(path) -> list[dict]:
    return [json.loads(line, parse_float=D) for line in bz2.open(path, "rt", encoding="utf-8").read().splitlines()]


def text_of(path) -> str:
    return bz2.open(path, "rt", encoding="utf-8").read()


def write(generator, mappings, tmp_path, rows_by_source, **options):
    options.setdefault("run_at", RUN_AT)
    if "multileg_order_events" in rows_by_source:
        options.setdefault("details_by_source", {"multileg_order_events": legs_of(rows_by_source["multileg_order_events"])})
    return generator.generate_order_event_files(rows_by_source, "SUBID", options.pop("run_at"), mappings, tmp_path, **options)


def no_files(tmp_path) -> bool:
    return not tmp_path.exists() or list(tmp_path.iterdir()) == []


# ---------------------------------------------------------------- 1. JSON types

def test_time_in_force_is_an_object_as_the_specification_writes_it(generator):
    # The three examples of the specification (PDF p.57), from the CSV form to the JSON form.
    assert generator.encode_record({"timeInForce": generator.cat_value("timeInForce", "DAY=20190528")}) == '{"timeInForce":{"DAY":20190528}}'
    assert generator.encode_record({"timeInForce": generator.cat_value("timeInForce", "GTT=20190528T160000.000000")}) == (
        '{"timeInForce":{"GTT":"20190528T160000.000000"}}')
    assert generator.encode_record({"timeInForce": generator.cat_value("timeInForce", "IOC")}) == '{"timeInForce":{"IOC":true}}'
    # GFD is a number of whole seconds: Unsigned.
    assert generator.encode_record({"timeInForce": generator.cat_value("timeInForce", "GFD=30")}) == '{"timeInForce":{"GFD":30}}'


def test_handling_instructions_are_an_object_as_the_specification_writes_them(generator):
    # The specification's example (PDF p.56), CSV form: AOK|DISP=10.00|TMO=...|AucResp=AuctionID456|DLVT=MM1@MM2@MM3
    value = generator.cat_value("handlingInstructions", "AOK|DISP=10.00|TMO=20190419T092316.123456789|AucResp=AuctionID456|DLVT=MM1@MM2@MM3")
    line = generator.encode_record({"handlingInstructions": value})
    assert line == ('{"handlingInstructions":{"AOK":true,"DISP":10,"TMO":"20190419T092316.123456789",'
                    '"AucResp":"AuctionID456","DLVT":["MM1","MM2","MM3"]}}')
    # 10.00 and 10 are the same Price, and it reads back as JSON.
    assert json.loads(line, parse_float=D)["handlingInstructions"]["DISP"] == D("10.00")
    # A list of values is an array even when it has one value (PDF p.56).
    assert generator.cat_value("handlingInstructions", "DLVT=MM1") == {"DLVT": ["MM1"]}
    # A quantity and a price keep their own types.
    assert generator.encode_record(generator.cat_value("handlingInstructions", "SW=17.95|SWQ=500|DISQ=100.5")) == (
        '{"SW":17.95,"SWQ":500,"DISQ":100.5}')


@pytest.mark.parametrize("field, text, reason", [
    ("timeInForce", "", "is not the text of a Name/Value Pairs field"),
    ("timeInForce", None, "is not the text of a Name/Value Pairs field"),
    ("timeInForce", {"DAY": 20190528}, "is not the text of a Name/Value Pairs field"),
    ("timeInForce", "DAY", "DAY needs a value of type Date"),
    ("timeInForce", "DAY=2019-05-28", "is not a CAT Date"),
    ("timeInForce", "DAY=20190231", "is not a calendar date"),
    ("timeInForce", "IOC=true", "it is not a Non-Boolean attribute"),
    ("timeInForce", "IOC|GTC", "only one attribute is applicable"),
    ("timeInForce", "GTT=16:00", "is not a CAT Timestamp STRING"),
    ("timeInForce", "GFD=1.5", "1 digits after the decimal point"),
    ("handlingInstructions", "AOK|", "does not begin with the Name"),
    ("handlingInstructions", "AOK|AOK", "AOK is given twice"),
    ("handlingInstructions", "AOK DISP=10", "does not begin with the Name"),
    ("handlingInstructions", "DISP=ten", "is not a number"),
    ("handlingInstructions", "SWQ=-5", "is not a number"),
    ("handlingInstructions", "DLVT=MM1@@MM3", "an empty value"),
    ("handlingInstructions", "AucResp=Auction ID", "is not a value of type Alphanumeric (40)"),
    ("handlingInstructions", "DLVF=" + "X" * 17, "is not a value of type Text 16"),
])
def test_text_that_is_not_name_value_pairs_is_refused(generator, field, text, reason):
    with pytest.raises(generator.SubmissionError, match=re.escape(reason)):
        generator.cat_value(field, text)


def test_ats_order_type_is_an_array(generator):
    # PDF p.57: "atsOrderType":["PEG","midPEG"]; in CSV, PEG|midPEG.
    assert generator.encode_record({"atsOrderType": generator.cat_value("atsOrderType", "PEG|midPEG")}) == '{"atsOrderType":["PEG","midPEG"]}'
    assert generator.cat_value("atsOrderType", "PEG") == ["PEG"]
    for bad in ("", "PEG||midPEG", ["PEG"], None):
        with pytest.raises(generator.SubmissionError):
            generator.cat_value("atsOrderType", bad)


def test_aggregated_orders_are_an_array_of_objects(generator):
    # The three orders of the specification's example (PDF pp.58-59), as Gold holds them: JSON text.
    held = ('[{"orderID":"O1234","orderKeyDate":"20190419T000000"},'
            ' {"orderKeyDate":"20190419T092316.123456789","orderID":"O1235"},'
            ' {"orderID":"O1236","orderKeyDate":"20190419T092316.123456789","quantity":"800"},'
            ' {"orderID":"O1237","orderKeyDate":"20190419T000000","quantity":12.5000000,"originatingIMID":"OLDF"}]')
    line = generator.encode_record({"aggregatedOrders": generator.cat_value("aggregatedOrders", held)})
    assert line == ('{"aggregatedOrders":[{"orderID":"O1234","orderKeyDate":"20190419T000000"},'
                    '{"orderID":"O1235","orderKeyDate":"20190419T092316.123456789"},'
                    # quantity is a Real Quantity, a NUMBER, whether Gold holds it as text or as a number
                    '{"orderID":"O1236","orderKeyDate":"20190419T092316.123456789","quantity":800},'
                    '{"orderID":"O1237","orderKeyDate":"20190419T000000","quantity":12.5,"originatingIMID":"OLDF"}]}')
    assert generator.cat_value("aggregatedOrders", "[]") == []


@pytest.mark.parametrize("text, reason", [
    ("O1234@20190419T000000", "is not JSON"),
    ('{"orderID":"O1"}', "is not a JSON array of objects"),
    ('["O1"]', "is not a JSON array of objects"),
    ('[{"orderID":"O1"}]', "['orderKeyDate'] are required"),
    ('[{"orderID":"O1","orderKeyDate":"20190419T000000","side":"B"}]', "['side'] are not elements"),
    ('[{"orderID":"O1","orderKeyDate":"2019-04-19"}]', "is not a CAT Timestamp STRING"),
    ('[{"orderID":"O1","orderKeyDate":"20190419T000000","quantity":-1}]', "is negative"),
    ('[{"orderID":7,"orderKeyDate":"20190419T000000"}]', "orderID is 7, not text"),
])
def test_aggregated_orders_that_cannot_be_written_are_refused(generator, text, reason):
    with pytest.raises(generator.SubmissionError, match=re.escape(reason)):
        generator.cat_value("aggregatedOrders", text)


def test_error_roe_id_is_a_number(generator):
    # PDF p.323: {"actionType":"RPR","errorROEID":12345678, ...}. Gold holds error_roe_id as a STRING.
    assert generator.encode_record({"errorROEID": generator.cat_value("errorROEID", "12345678")}) == '{"errorROEID":12345678}'
    assert generator.cat_value("errorROEID", 12345678) == "12345678"
    assert generator.CAT_NUMBER_FIELDS["errorROEID"] == "Unsigned"
    for bad in ("E12345678", "12345678.5", "-1", " 12345678", ""):
        with pytest.raises(generator.SubmissionError):
            generator.cat_value("errorROEID", bad)


def test_a_record_carries_every_structured_field_in_its_json_type(generator, mappings, tmp_path):
    row = order(1, action_type="RPR", error_roe_id="12345678", handling_instructions="AOK|DISP=10.00|DLVT=MM1@MM2",
                ats_order_type="PEG|midPEG",
                aggregated_orders_json='[{"orderID":"O1234","orderKeyDate":"20260306T000000","quantity":"800"}]')
    [written] = write(generator, mappings, tmp_path, {"equity_order_events": [row]})
    line = text_of(written.path).strip()
    for part in ('"errorROEID":12345678', '"timeInForce":{"DAY":20260306}', '"handlingInstructions":{"AOK":true,"DISP":10,"DLVT":["MM1","MM2"]}',
                 '"atsOrderType":["PEG","midPEG"]', '"aggregatedOrders":[{"orderID":"O1234","orderKeyDate":"20260306T000000","quantity":800}]',
                 '"orderType":"LMT"', '"price":10.01', '"quantity":500'):
        assert part in line, (part, line)
    [record] = read(written.path)
    assert isinstance(record["timeInForce"], dict) and isinstance(record["handlingInstructions"], dict)
    assert isinstance(record["atsOrderType"], list) and isinstance(record["aggregatedOrders"], list)
    assert isinstance(record["errorROEID"], int) and not isinstance(record["errorROEID"], bool)
    # A multi-leg order has the same types.
    [other] = write(generator, mappings, tmp_path, {"multileg_order_events": [multileg(1, handling_instructions="AON")]}, group="G2")
    assert '"timeInForce":{"IOC":true}' in text_of(other.path) and '"handlingInstructions":{"AON":true}' in text_of(other.path)


# ---------------------------------------------------------------- 2. files

def test_the_three_sources_of_one_reporter_and_day_go_in_one_file(generator, mappings, tmp_path):
    rows = {"equity_order_events": [order(1), order(2)], "equity_allocation_events": [allocation(1)],
            "multileg_order_events": [multileg(1)]}
    files = write(generator, mappings, tmp_path, rows)
    assert len(files) == 1 and [p.name for p in tmp_path.iterdir()] == [files[0].filename()]
    assert files[0].sources == ("equity_order_events", "equity_allocation_events", "multileg_order_events")
    assert [r["type"] for r in read(files[0].path)] == ["MENO", "MENO", "MEPA", "MLNO"]
    assert files[0].record_count == 4
    # What a file per source would have done: three files with one name.
    names = {generator.SubmissionMetadata("SUBID", "ABCD", datetime.date(2026, 3, 6), source).filename()
             for source in ("equity_order_events", "equity_allocation_events", "multileg_order_events")}
    assert len(names) == 1
    # And that way of writing Industry Member events is closed.
    meta = generator.SubmissionMetadata("SUBID", "ABCD", datetime.date(2026, 3, 6), "equity_order_events")
    with pytest.raises(generator.SubmissionError, match="generate_order_event_files"):
        generator.generate_submission([order(1)], meta, mappings, tmp_path)


def test_the_name_has_the_run_date_not_the_event_date(generator, mappings, tmp_path):
    [written] = write(generator, mappings, tmp_path, {"equity_order_events": [order(1)]})
    # Table 126: <CAT Submitter ID>_<CAT Reporter IMID>_<File Generation Date>_[<Group>_]<File Kind>_<File Number>.json.bz2
    assert written.filename() == "SUBID_ABCD_20260309_R180507123456_OrderEvents_000001.json.bz2"
    assert written.generation_date == datetime.date(2026, 3, 9)
    assert read(written.path)[0]["firmROEID"].startswith(EVENT_DAY)      # the events are of 6 March
    assert re.fullmatch(r"[A-Za-z0-9]{1,20}", written.group)             # Group: Alphanumeric (20)


def test_the_run_date_is_the_date_in_eastern_time(generator):
    utc = datetime.timezone.utc
    # 03:30 UTC on 10 March is 23:30 on 9 March in New York.
    assert generator.run_generation_date_and_group(datetime.datetime(2026, 3, 10, 3, 30, tzinfo=utc)) == (
        datetime.date(2026, 3, 9), "R233000000000")
    # The same moment gives the same date and Group whatever zone it is given in.
    moment = datetime.datetime(2026, 3, 10, 3, 30, 0, 5, tzinfo=utc)
    assert generator.run_generation_date_and_group(moment) == generator.run_generation_date_and_group(moment.astimezone(ZoneInfo("Asia/Kolkata")))
    with pytest.raises(generator.SubmissionError, match="no time zone"):
        generator.run_generation_date_and_group(datetime.datetime(2026, 3, 9, 18, 0))


def test_two_reporters_get_a_file_each_and_are_never_mixed(generator, mappings, tmp_path):
    rows = {"equity_order_events": [order(1, "ABCD"), order(2, "WXYZ"), order(3, "ABCD")],
            "equity_allocation_events": [allocation(1, "WXYZ")], "multileg_order_events": [multileg(1, "ABCD")]}
    files = write(generator, mappings, tmp_path, rows)
    assert [(f.reporter_imid, f.file_number, f.record_count) for f in files] == [("ABCD", 1, 3), ("WXYZ", 1, 2)]
    assert [f.filename() for f in files] == ["SUBID_ABCD_20260309_R180507123456_OrderEvents_000001.json.bz2",
                                             "SUBID_WXYZ_20260309_R180507123456_OrderEvents_000001.json.bz2"]
    for f in files:
        # "All events within the file must be for the same CAT Reporter IMID" (PDF p.325), and the
        # CATReporterIMID of a record "must equal the CATReporterIMID in the filename".
        assert {r["CATReporterIMID"] for r in read(f.path)} == {f.reporter_imid}
    assert [r["firmROEID"] for r in read(files[0].path)] == [f"{EVENT_DAY}_O1", f"{EVENT_DAY}_O3", f"{EVENT_DAY}_M1"]
    assert [r["firmROEID"] for r in read(files[1].path)] == [f"{EVENT_DAY}_O2", f"{EVENT_DAY}_A1"]


@pytest.mark.parametrize("reporter", [None, "", "TOOLONG8", "AB CD", "AB_CD"])
def test_a_record_with_no_usable_reporter_stops_the_run(generator, mappings, tmp_path, reporter):
    with pytest.raises(generator.SubmissionError, match="not a CAT Reporter IMID"):
        write(generator, mappings, tmp_path, {"equity_order_events": [order(1), order(2, reporter)]})
    assert no_files(tmp_path)


def test_a_re_run_does_not_reuse_a_name(generator, mappings, tmp_path):
    rows = {"equity_order_events": [order(1)]}
    [first] = write(generator, mappings, tmp_path, rows)
    # The same day, a moment later: another Group, so another name, with no state kept between the runs.
    [second] = write(generator, mappings, tmp_path, rows, run_at=RUN_AT + datetime.timedelta(microseconds=1))
    assert first.filename() != second.filename() and first.generation_date == second.generation_date
    assert (first.group, second.group) == ("R180507123456", "R180507123457")
    # Into another folder too: the name does not depend on what the first run left where.
    [elsewhere] = write(generator, mappings, tmp_path / "other", rows, run_at=RUN_AT + datetime.timedelta(seconds=1))
    assert elsewhere.filename() not in {first.filename(), second.filename()}
    # A name already there is never written over, even when the Group is given by hand.
    before = first.path.read_bytes()
    with pytest.raises(generator.SubmissionError, match="A file name is used once"):
        write(generator, mappings, tmp_path, {"equity_order_events": [order(1), order(2)]}, group=first.group)
    assert first.path.read_bytes() == before
    assert sorted(p.name for p in tmp_path.iterdir() if p.is_file()) == sorted([first.filename(), second.filename()])


def test_a_file_is_split_only_at_the_size_limit_with_rising_numbers(generator, mappings, tmp_path):
    # Records of about 3,500 bytes; a limit of 8,190 bytes holds two of them and not three.
    plain = len((generator.encode_record(generator.shape_row(order(1), generator.mappings_for("fact_equity_order_events", "MENO", mappings))) + "\n").encode())
    entries = (3500 - plain) // 10                        # a value is written as "MM10001", with its comma
    orders = [order(n, handling_instructions="DLVT=" + "@".join(f"MM{n}{i:04d}" for i in range(entries))) for n in range(1, 6)]
    sizes = [len((generator.encode_record(generator.shape_row(o, generator.mappings_for("fact_equity_order_events", "MENO", mappings))) + "\n").encode())
             for o in orders]
    assert all(2 * size <= generator.MAX_RECORD_BYTES < 3 * size for size in sizes)
    files = write(generator, mappings, tmp_path, {"equity_order_events": orders, "multileg_order_events": [multileg(1)]},
                  max_file_bytes=generator.MAX_RECORD_BYTES)
    assert [(f.file_number, f.record_count) for f in files] == [(1, 2), (2, 2), (3, 2)]
    assert [f.filename().split("_")[-1] for f in files] == ["000001.json.bz2", "000002.json.bz2", "000003.json.bz2"]
    assert all(f.uncompressed_size <= generator.MAX_RECORD_BYTES for f in files)
    # Nothing is lost or repeated, and the order is kept.
    assert [r["firmROEID"] for f in files for r in read(f.path)] == [f"{EVENT_DAY}_O{n}" for n in range(1, 6)] + [f"{EVENT_DAY}_M1"]
    # Each file is its own BZip2 file, and its size and checksum are of what it holds.
    for f in files:
        raw = bz2.open(f.path, "rb").read()
        assert (len(raw), hashlib.sha256(raw).hexdigest()) == (f.uncompressed_size, f.sha256)
    # Without the limit they are one file.
    [whole] = write(generator, mappings, tmp_path / "whole", {"equity_order_events": orders, "multileg_order_events": [multileg(1)]})
    assert whole.record_count == 6 and generator.MAX_FILE_BYTES == 100 * 10 ** 9


def test_a_run_with_no_records_writes_nothing(generator, mappings, tmp_path):
    with pytest.raises(generator.SubmissionError, match="empty submission"):
        write(generator, mappings, tmp_path, {"equity_order_events": []})
    with pytest.raises(generator.SubmissionError, match="not a source of Industry Member events"):
        write(generator, mappings, tmp_path, {"cais_submission": [order(1)]})
    assert no_files(tmp_path)


# ---------------------------------------------------------------- 3. limits

def test_a_record_over_8190_bytes_is_refused_and_nothing_is_written(generator, mappings, tmp_path):
    def with_bytes(n, target):
        """An order whose line is exactly target bytes, new-line included."""
        base = order(n, handling_instructions="DLVT=X")
        size = len((generator.encode_record(generator.shape_row(base, generator.mappings_for("fact_equity_order_events", "MENO", mappings))) + "\n").encode())
        return order(n, handling_instructions="DLVT=" + "X" * (target - size + 1))
    at_limit, over = with_bytes(1, 8190), with_bytes(2, 8191)
    [written] = write(generator, mappings, tmp_path / "ok", {"equity_order_events": [at_limit]})
    assert written.uncompressed_size == 8190 == generator.MAX_RECORD_BYTES
    with pytest.raises(generator.RecordTooLongError) as refused:
        write(generator, mappings, tmp_path / "refused", {"equity_order_events": [order(9), over, at_limit], "multileg_order_events": [multileg(1)]})
    assert refused.value.records == [("equity_order_events", "ABCD", f"{EVENT_DAY}_O2", "8191 bytes")]
    assert "8190 bytes" in str(refused.value) and "No file was written" in str(refused.value)
    assert no_files(tmp_path / "refused")
    assert isinstance(refused.value, generator.SubmissionError)


@pytest.mark.parametrize("value, written", [
    # PDF p.54: "Real Quantity fields with a value less than or equal to 0.0000009 must be rounded up to 0.000001."
    (D("0.0000009"), "0.000001"),
    (D("0.0000001"), "0.000001"),
    (D("0.000000000000000001"), "0.000001"),      # the smallest value a Gold DECIMAL(38, 18) holds
    # "For all other Real Quantity field values, truncate values beyond 6 six decimal places."
    (D("1.2345678"), "1.234567"),
    (D("1.2345679"), "1.234567"),                 # cut, not rounded to 1.234568
    (D("0.9999999"), "0.999999"),                 # cut, not rounded up to 1
    (D("0.0000019"), "0.000001"),
    (D("999999999999.9999999"), "999999999999.999999"),
    (D("100.333333333333333333"), "100.333333"),
    # Values that already fit are written as they are.
    (D("0.000001"), "0.000001"),
    (D("0.5"), "0.5"),
    (D("300.000000000000000000"), "300"),
    # Between 0.0000009 and 0.000001 the specification's two sentences leave a gap; such a value is rounded up, not cut to 0.
    (D("0.00000095"), "0.000001"),
    # An exact zero stays zero: nothing is not turned into something.
    (D("0"), "0"),
    (D("0.000000000000000000"), "0"),
    (0, "0"),
])
def test_a_real_quantity_is_rounded_up_or_truncated_as_the_specification_says(generator, value, written):
    assert generator.cat_number(value, "Real Quantity", "quantity") == written
    # The same through a field, and in a line of a file.
    assert generator.encode_record({"quantity": generator.cat_value("quantity", value)}) == '{"quantity":%s}' % written


def test_the_real_quantity_rule_changes_no_other_type_and_no_other_limit(generator):
    # A Price with too many decimals is still refused, not cut: the rule is Real Quantity's alone.
    with pytest.raises(generator.SubmissionError, match="9 digits after the decimal point"):
        generator.cat_number(D("1.123456789"), "Price", "price")
    with pytest.raises(generator.SubmissionError, match="1 digits after the decimal point"):
        generator.cat_number(D("100.5"), "Whole Quantity", "minQty")
    # A Real Quantity that is negative or too large is still refused.
    with pytest.raises(generator.SubmissionError, match="is negative"):
        generator.cat_number(D("-0.0000001"), "Real Quantity", "quantity")
    with pytest.raises(generator.SubmissionError, match="13 digits before the decimal point"):
        generator.cat_number(D("1234567890123.1234567"), "Real Quantity", "quantity")


def test_a_small_quantity_does_not_stop_the_file(generator, mappings, tmp_path):
    rows = [order(1, quantity=D("0.000000400000000000")), order(2, quantity=D("12.345678900000000000")), order(3)]
    [written] = write(generator, mappings, tmp_path, {"equity_order_events": rows})
    records = read(written.path)
    assert [r["quantity"] for r in records] == [D("0.000001"), D("12.345678"), D("500")]
    assert '"quantity":0.000001,' in text_of(written.path).splitlines()[0]
    # A Gold zero, padded as DECIMAL(38, 18) pads it, is written as 0.
    assert generator.encode_record({"leavesQty": generator.cat_value("leavesQty", D("0E-18"))}) == '{"leavesQty":0}'


# ---------------------------------------------------------------- 4. order types

def test_only_cats_three_order_types_reach_a_file(generator, mappings, tmp_path):
    assert generator.CAT_ORDER_TYPES == ("CAB", "LMT", "MKT")
    rows = {"equity_order_events": [order(1, order_type="LMT"), order(2, order_type="MKT"), order(3, order_type="CAB")]}
    [written] = write(generator, mappings, tmp_path, rows)
    assert [r["orderType"] for r in read(written.path)] == ["LMT", "MKT", "CAB"]


def test_any_other_order_type_stops_the_run_and_every_such_record_is_listed(generator, mappings, tmp_path):
    rows = {"equity_order_events": [order(1), order(2, order_type="STOP"), order(3, "WXYZ", order_type="PEGGED"), order(4, order_type="lmt")],
            "equity_allocation_events": [allocation(1)],
            "multileg_order_events": [multileg(1), multileg(2, order_type="STOP_LIMIT")]}
    with pytest.raises(generator.OrderTypeError) as refused:
        write(generator, mappings, tmp_path, rows)
    # Every record with another type, by firmROEID and type, of every source and reporter. Case matters: lmt is not LMT.
    assert refused.value.records == [
        ("equity_order_events", "ABCD", f"{EVENT_DAY}_O2", "order type 'STOP'"),
        ("equity_order_events", "WXYZ", f"{EVENT_DAY}_O3", "order type 'PEGGED'"),
        ("equity_order_events", "ABCD", f"{EVENT_DAY}_O4", "order type 'lmt'"),
        ("multileg_order_events", "ABCD", f"{EVENT_DAY}_M2", "order type 'STOP_LIMIT'"),
    ]
    message = str(refused.value)
    for firm_roe_id, order_type in ((f"{EVENT_DAY}_O2", "STOP"), (f"{EVENT_DAY}_O3", "PEGGED"), (f"{EVENT_DAY}_M2", "STOP_LIMIT")):
        assert f"firmROEID {firm_roe_id}: order type '{order_type}'" in message
    assert "CAB, LMT, MKT" in message and "No file was written" in message and "4 record(s)" in message
    # No file at all: not one without the refused records, and not the other reporter's either.
    assert no_files(tmp_path)


def test_the_order_types_are_listed_before_any_other_fault_is_reported(generator, mappings, tmp_path):
    # The first record cannot be written for another reason; the list of order types is still complete.
    rows = {"equity_order_events": [order(1, time_in_force="DAY"), order(2, order_type="STOP"), order(3, order_type="ALGO")]}
    with pytest.raises(generator.OrderTypeError) as refused:
        write(generator, mappings, tmp_path, rows)
    assert [r[2] for r in refused.value.records] == [f"{EVENT_DAY}_O2", f"{EVENT_DAY}_O3"]
    # With the order types put right, the other fault stops the run, and names the record.
    rows = {"equity_order_events": [order(1, time_in_force="DAY"), order(2), order(3)]}
    with pytest.raises(generator.IncompleteRecordsError, match=f"firmROEID {EVENT_DAY}_O1: timeInForce: DAY needs a value of type Date"):
        write(generator, mappings, tmp_path, rows)
    assert no_files(tmp_path)


def test_an_event_with_no_order_type_is_not_held_to_one(generator, mappings, tmp_path):
    # An allocation has no orderType; a column of that name in its row is not a CAT field of the event.
    [written] = write(generator, mappings, tmp_path, {"equity_allocation_events": [allocation(1, order_type="STOP")]})
    assert "orderType" not in read(written.path)[0]


def test_the_translation_table_is_not_applied(generator):
    # ontology/mapping/order_type_translation.csv translates the pipeline's order types. This module does not read it.
    source = GENERATOR.read_text(encoding="utf-8")
    code = "\n".join(line for line in source.splitlines() if not line.lstrip().startswith("#"))
    assert "order_type_translation" not in code and "ontology" not in code


# ---------------------------------------------------------------- the command line

def test_the_command_line_writes_industry_member_sources_together_and_cais_alone(generator):
    parser = generator._build_argparser()
    args = parser.parse_args(["--submitter-id", "SUBID", "--event-date", "2026-03-06", "--output-dir", "out"])
    assert args.source == ["equity_order_events", "equity_quote_events", "equity_trade_events", "equity_fulfillment_events",
                           "equity_allocation_events", "multileg_order_events",
                           "option_order_events", "option_trade_events", "option_fulfillment_events", "option_allocation_events"]
    assert args.group is None and args.max_file_bytes == generator.MAX_FILE_BYTES
    base = ["--submitter-id", "SUBID", "--event-date", "2026-03-06", "--output-dir", "out", "--dry-run"]
    mapping = ["--field-mapping", str(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")]
    assert generator.main(base + mapping) == 0
    # A reporter or a file number given by hand has no place in an Industry Member run.
    assert generator.main(base + mapping + ["--reporter-crd", "ABCD"]) == 2
    assert generator.main(base + mapping + ["--file-number", "7"]) == 2
    # CAIS is written alone, and needs its reporter.
    assert generator.main(base + mapping + ["--source", "cais_submission", "equity_order_events"]) == 2
    assert generator.main(base + mapping + ["--source", "cais_submission"]) == 2
    assert generator.main(base + mapping + ["--source", "cais_submission", "--reporter-crd", "ABCD"]) == 0
