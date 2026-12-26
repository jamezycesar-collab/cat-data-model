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

"""The timestamps, numbers and dates the submission generator writes. Files and JSON types: test_submission_files.py.

CAT IM Tech Specs v4.1.0r15, data type Timestamp (PDF p.54): a STRING of at
most 25 characters, 'YYYYMMDD HHMMSS.CCCNNNNNN', the date and the time
separated by a space or the letter T, in Eastern Time. The specification gives
one moment in both of its forms, which is used below as the reference pair:
the STRING 20170107T213000.123456789 and the NUMBER 1483842600123456789,
nanoseconds since 1970 in UTC.
"""
from __future__ import annotations

import datetime
import decimal
import importlib.util
import json
import pathlib
import re
import sys
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from cat_rows import full_row  # noqa: E402

REPO = pathlib.Path(__file__).resolve().parents[2]
GENERATOR = REPO / "ddl" / "gold" / "07_submission_generator.py"
UTC = datetime.timezone.utc
CAT_TIMESTAMP = re.compile(r"^\d{8}T\d{6}\.\d{9}$")
SESSION_ZONES = ["UTC", "America/New_York", "Asia/Kolkata", "America/Los_Angeles"]


@pytest.fixture(scope="module")
def generator():
    spec = importlib.util.spec_from_file_location("submission_generator_under_test", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module          # dataclasses look the module up by name
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.appName("ws8-submission-generator").getOrCreate()


def _utc(year, month, day, hour=0, minute=0, second=0, microsecond=0):
    return datetime.datetime(year, month, day, hour, minute, second, microsecond, tzinfo=UTC)


def _micros(moment: datetime.datetime) -> int:
    """Microseconds since 1970 of a moment: what a Spark TIMESTAMP holds, whatever the session's time zone."""
    return (moment - _utc(1970, 1, 1)) // datetime.timedelta(microseconds=1)


# ---------------------------------------------------------------- a moment, as a datetime

def test_the_specifications_own_moment_is_written_as_the_specification_writes_it(generator):
    # 1483842600123456789 ns since 1970 in UTC is 20170107T213000.123456789 in Eastern Time. A datetime
    # holds microseconds, so the last three digits cannot be kept.
    moment = _utc(1970, 1, 1) + datetime.timedelta(microseconds=1483842600123456789 // 1000)
    assert generator.cat_timestamp(moment) == "20170107T213000.123456000"
    # In summer Eastern Time is four hours behind UTC, not five.
    assert generator.cat_timestamp(_utc(2019, 6, 17, 4, 1, 20)) == "20190617T000120.000000000"


def test_every_timestamp_is_25_characters_with_nine_fractional_digits(generator):
    for moment in (_utc(2026, 3, 6, 15, 0, 0), _utc(2026, 3, 6, 15, 0, 0, 1), _utc(2026, 12, 31, 23, 59, 59, 999999)):
        written = generator.cat_timestamp(moment)
        assert len(written) == 25 and CAT_TIMESTAMP.match(written), written
        assert written.endswith("000")       # nothing finer than a microsecond reaches the generator


def test_the_same_moment_is_the_same_string_whatever_zone_the_datetime_is_in(generator):
    moment = _utc(2026, 3, 6, 15, 30, 0, 250000)
    written = {generator.cat_timestamp(moment.astimezone(ZoneInfo(zone))) for zone in SESSION_ZONES}
    assert written == {"20260306T103000.250000000"}


def test_the_clocks_going_forward_are_followed(generator):
    # 8 March 2026: 01:59:59 Eastern Standard Time is followed by 03:00:00 Eastern Daylight Time.
    assert generator.cat_timestamp(_utc(2026, 3, 8, 6, 59, 59, 999999)) == "20260308T015959.999999000"
    assert generator.cat_timestamp(_utc(2026, 3, 8, 7, 0, 0)) == "20260308T030000.000000000"


def test_the_repeated_hour_gives_two_moments_the_same_string(generator):
    # 1 November 2026: 01:30 happens twice in Eastern Time, an hour apart. The STRING form has no way to
    # say which, so both moments are written alike. This is a property of the form, recorded here so
    # that a change to it is noticed; the NUMBER form of the specification would keep them apart.
    first, second = _utc(2026, 11, 1, 5, 30), _utc(2026, 11, 1, 6, 30)
    assert first != second
    assert generator.cat_timestamp(first) == generator.cat_timestamp(second) == "20261101T013000.000000000"
    # Either side of the repeated hour is unambiguous.
    assert generator.cat_timestamp(_utc(2026, 11, 1, 4, 59, 59)) == "20261101T005959.000000000"
    assert generator.cat_timestamp(_utc(2026, 11, 1, 7, 0, 0)) == "20261101T020000.000000000"


def test_a_datetime_with_no_time_zone_is_refused_not_guessed(generator):
    with pytest.raises(generator.SubmissionError, match="no time zone"):
        generator.cat_timestamp(datetime.datetime(2026, 3, 6, 10, 0, 0))
    with pytest.raises(generator.SubmissionError, match="no time zone"):
        json.dumps({"eventTimestamp": datetime.datetime(2026, 3, 6, 10, 0, 0)}, default=generator._json_default)


# ---------------------------------------------------------------- numbers and dates
#
# CAT IM Tech Specs v4.1.0r15, Table 3 (PDF pp.52-54). Price is Numeric (10,8); Real Quantity is Numeric
# (12,6), with no trailing zeros and never negative; Whole Quantity is Numeric (12,0), never negative;
# Unsigned is 0 to 18,446,744,073,709,551,615; Date is "An 8-digit integer representing the date in
# YYYYMMDD". Each is a JSON NUMBER, and "Values must represent the exact value".

D = decimal.Decimal


@pytest.mark.parametrize("value, cat_type, written", [
    # As a Gold DECIMAL(38, 18) holds them: the zeros it pads with are not part of the value.
    (D("101.250000000000000000"), "Price", "101.25"),
    (D("100.000000000000000000"), "Real Quantity", "100"),
    (D("0.250000000000000000"), "Real Quantity", "0.25"),
    (D("100.000000000000000000"), "Whole Quantity", "100"),
    # The limits themselves, taken from the specification's own range for Price.
    (D("9999999999.99999999"), "Price", "9999999999.99999999"),
    (D("-9999999999.99999999"), "Price", "-9999999999.99999999"),
    (D("999999999999.999999"), "Real Quantity", "999999999999.999999"),
    (D("999999999999"), "Whole Quantity", "999999999999"),
    (18_446_744_073_709_551_615, "Unsigned", "18446744073709551615"),
    # "Numeric values must always include a digit in the portion before the decimal".
    (D(".25"), "Price", "0.25"),
    (D("-.5"), "Price", "-0.5"),
    # Never an exponent, and no sign on a zero.
    (D("1E+2"), "Whole Quantity", "100"),
    (D("1E-8"), "Price", "0.00000001"),
    (D("-0.000"), "Price", "0"),
    (D("0"), "Real Quantity", "0"),
    (7, "Unsigned", "7"),
])
def test_a_number_is_written_exactly_in_the_form_of_its_type(generator, value, cat_type, written):
    number = generator.cat_number(value, cat_type)
    assert number == written
    # It is the same value, digit for digit, and it reads as JSON.
    assert D(str(number)) == D(value)
    assert json.loads(generator.encode_record({"f": number}), parse_float=D, parse_int=D) == {"f": D(value)}


@pytest.mark.parametrize("value, cat_type, reason", [
    (D("1.123456789"), "Price", "9 digits after the decimal point"),          # one digit too many: not rounded
    (D("12345678901"), "Price", "11 digits before the decimal point"),
    (D("1234567890123"), "Real Quantity", "13 digits before the decimal point"),
    (D("100.5"), "Whole Quantity", "1 digits after the decimal point"),      # no decimal fraction component
    (D("-1"), "Real Quantity", "is negative"),
    (D("-1"), "Whole Quantity", "is negative"),
    (-1, "Unsigned", "is negative"),
    (18_446_744_073_709_551_616, "Unsigned", "above the largest Unsigned"),
    (D("NaN"), "Price", "not a finite number"),
    (D("Infinity"), "Price", "not a finite number"),
    (0.1, "Price", "a float cannot be written as an exact Price"),            # 0.1 is not one tenth
    ("101.25", "Price", "a str cannot be written"),
    (True, "Unsigned", "a bool cannot be written"),
])
def test_a_value_that_does_not_fit_its_type_is_refused_not_rounded(generator, value, cat_type, reason):
    # One exception, which the specification makes itself: a Real Quantity with more than six decimals is
    # cut to six, and one too small for six decimals becomes 0.000001. test_submission_files.py has it.
    with pytest.raises(generator.SubmissionError, match=re.escape(reason)):
        generator.cat_number(value, cat_type, "field")


def test_no_digit_is_lost_where_a_float_would_lose_one(generator):
    # 0.1 + 0.2 in floating point is 0.30000000000000004, and 9999999999.99999999 is not a float at all.
    assert generator.cat_number(D("0.1") + D("0.2"), "Price") == "0.3"
    exact = D("9999999999.99999999")
    assert float(exact) != exact
    assert generator.cat_number(exact, "Price") == "9999999999.99999999"
    assert generator.encode_record({"price": generator.cat_number(exact, "Price")}) == '{"price":9999999999.99999999}'


def test_a_date_is_the_eight_digit_integer(generator):
    assert generator.cat_date(datetime.date(2026, 3, 6)) == "20260306"
    assert json.loads(generator.encode_record({"tradeDate": generator.cat_date(datetime.date(2026, 12, 31))})) == {"tradeDate": 20261231}
    # A moment is not a calendar date, and a year that would need a leading zero has no 8-digit integer.
    for wrong in (datetime.datetime(2026, 3, 6, tzinfo=UTC), "2026-03-06", 20260306, datetime.date(999, 1, 1)):
        with pytest.raises(generator.SubmissionError):
            generator.cat_date(wrong, "tradeDate")


def test_each_field_is_written_as_its_own_type(generator):
    record = {
        "price": generator.cat_value("price", D("101.250000000000000000")),
        "quantity": generator.cat_value("quantity", D("100.000000000000000000")),
        "minQty": generator.cat_value("minQty", D("100.000000000000000000")),
        "clearingFirm": generator.cat_value("clearingFirm", 1234),
        "tradeDate": generator.cat_value("tradeDate", datetime.date(2026, 3, 6)),
        "cancelFlag": generator.cat_value("cancelFlag", False),
        "side": generator.cat_value("side", "B"),
    }
    assert generator.encode_record(record) == (
        '{"price":101.25,"quantity":100,"minQty":100,"clearingFirm":1234,"tradeDate":20260306,"cancelFlag":false,"side":"B"}')
    # A whole quantity with a fraction is refused by the field's own type.
    with pytest.raises(generator.SubmissionError, match="minQty"):
        generator.cat_value("minQty", D("100.5"))


def test_a_number_or_date_in_a_field_of_unknown_type_is_refused_not_written_as_text(generator):
    for value in (D("1.5"), 1.5, datetime.date(2026, 3, 6)):
        with pytest.raises(generator.SubmissionError, match="does not know the CAT data type"):
            generator.cat_value("someNewField", value)
    with pytest.raises(generator.SubmissionError, match="outside a field"):
        json.dumps({"x": [D("1.5")]}, default=generator._json_default)


def test_valid_until_duration_is_a_real_quantity(generator):
    # The specification's revision history says the field was changed from Numeric (4, 6) to Real Quantity.
    # One table, Table 134 (MLQR), still shows the old type; the owner decided on 2026-12-24 to write Real
    # Quantity everywhere.
    assert generator.CAT_NUMBER_FIELDS["validUntilDuration"] == "Real Quantity"
    assert generator.CAT_SUPERSEDED_NUMBER_TYPES["validUntilDuration"][0] == "Numeric (4,6)"
    assert generator.cat_value("validUntilDuration", D("30.500000000000000000")) == "30.5"
    # Five digits before the point: more than Numeric (4,6) had, and fine for a Real Quantity.
    assert generator.cat_value("validUntilDuration", D("86400")) == "86400"
    with pytest.raises(generator.SubmissionError, match="is negative"):
        generator.cat_value("validUntilDuration", D("-1"))


def test_a_field_the_specification_does_not_settle_would_be_refused(generator, monkeypatch):
    # No field is held back at present. The way of holding one back still works.
    assert generator.CAT_UNSETTLED_NUMBER_FIELDS == {}
    monkeypatch.setitem(generator.CAT_UNSETTLED_NUMBER_FIELDS, "someField", ("Price", "Real Quantity"))
    with pytest.raises(generator.SubmissionError, match="more than one data type"):
        generator.cat_value("someField", D("30"))


def test_the_clearing_firm_and_the_correspondent_crd_are_unsigned_numbers(generator):
    record = {"clearingFirm": generator.cat_value("clearingFirm", 123), "correspondentCRD": generator.cat_value("correspondentCRD", 7654321)}
    assert generator.encode_record(record) == '{"clearingFirm":123,"correspondentCRD":7654321}'
    # Text is not a number, whatever digits it holds. "0123" has no Unsigned form of its own: a JSON number
    # cannot begin with a zero.
    with pytest.raises(generator.SubmissionError, match="a str cannot be written"):
        generator.cat_value("clearingFirm", "0123")


# ---------------------------------------------------------------- a moment, as Gold holds it

MOMENTS = {
    "the pair in the specification": (_utc(2017, 1, 8, 2, 30, 0, 123456), "20170107T213000.123456000"),
    "summer": (_utc(2019, 6, 17, 4, 1, 20), "20190617T000120.000000000"),
    "before the clocks go forward": (_utc(2026, 3, 8, 6, 59, 59, 999999), "20260308T015959.999999000"),
    "after the clocks go forward": (_utc(2026, 3, 8, 7, 0, 0), "20260308T030000.000000000"),
    "first 01:30": (_utc(2026, 11, 1, 5, 30), "20261101T013000.000000000"),
    "second 01:30": (_utc(2026, 11, 1, 6, 30), "20261101T013000.000000000"),
    "late on the Eastern day": (_utc(2026, 3, 7, 4, 30), "20260306T233000.000000000"),
}


def _gold_rows(spark):
    """A frame shaped like a Gold fact: instants built from microseconds, so no time zone is involved in making them."""
    selects = [f"SELECT '{name}' AS firm_roe_id, timestamp_micros({_micros(moment)}) AS event_timestamp, "
               f"CAST(NULL AS TIMESTAMP) AS cancel_timestamp, DATE'2026-03-06' AS event_date, CAST(101.25 AS DECIMAL(38,18)) AS price"
               for name, (moment, _expected) in MOMENTS.items()]
    return spark.sql(" UNION ALL ".join(selects))


@pytest.mark.parametrize("zone", SESSION_ZONES)
def test_rows_read_from_spark_carry_eastern_timestamps_in_any_session_time_zone(spark, generator, zone):
    setting = "spark.sql.session.timeZone"
    before = spark.conf.get(setting)
    spark.conf.set(setting, zone)
    try:
        rows = {r["firm_roe_id"]: r for r in generator.collect_cat_rows(spark, _gold_rows(spark))}
        assert spark.conf.get(setting) == zone, "the session's time zone was not put back"
    finally:
        spark.conf.set(setting, before)
    assert {name: row["event_timestamp"] for name, row in rows.items()} == {name: expected for name, (_m, expected) in MOMENTS.items()}
    for row in rows.values():
        assert CAT_TIMESTAMP.match(row["event_timestamp"])
        # A timestamp that is not there stays not there, and nothing else is touched.
        assert row["cancel_timestamp"] is None
        assert (row["event_date"], row["price"]) == (datetime.date(2026, 3, 6), decimal.Decimal("101.25"))


def test_spark_and_python_write_a_moment_the_same_way(spark, generator):
    from_spark = {r["firm_roe_id"]: r["event_timestamp"] for r in generator.collect_cat_rows(spark, _gold_rows(spark))}
    assert from_spark == {name: generator.cat_timestamp(moment) for name, (moment, _expected) in MOMENTS.items()}


def test_the_session_time_zone_is_put_back_when_the_read_fails(spark, generator):
    setting = "spark.sql.session.timeZone"
    before = spark.conf.get(setting)

    class Broken:
        schema = _gold_rows(spark).schema

        def select(self, *columns):
            raise RuntimeError("the table could not be read")

    with pytest.raises(RuntimeError):
        generator.collect_cat_rows(spark, Broken())
    assert spark.conf.get(setting) == before


def test_why_the_conversion_is_done_in_spark(spark, generator):
    # Collected as it is, a Gold TIMESTAMP is a datetime with no time zone: the moment cannot be told from
    # it, and the serialiser refuses it. This is what the generator did before, and it took such a value as UTC.
    plain = _gold_rows(spark).filter("firm_roe_id = 'summer'").collect()[0]["event_timestamp"]
    assert isinstance(plain, datetime.datetime) and plain.tzinfo is None
    with pytest.raises(generator.SubmissionError, match="no time zone"):
        generator.cat_timestamp(plain)


def test_a_file_holds_the_timestamp_in_the_specifications_form(spark, generator, tmp_path):
    import bz2
    row = next(r for r in generator.collect_cat_rows(spark, _gold_rows(spark)) if r["firm_roe_id"] == "late on the Eastern day")
    # A whole New Order event, with the timestamp Spark read: an event must carry every field it requires.
    row = full_row("fact_equity_order_events", "MENO", firm_roe_id="20260306_1", cat_reporter_imid="MYID",
                   action_type="NEW", error_roe_id=None, event_timestamp=row["event_timestamp"])
    mappings = generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")
    [meta] = generator.generate_order_event_files({"equity_order_events": [row]}, "SUBID", datetime.datetime(2026, 3, 9, 18, 0, tzinfo=ZoneInfo("America/New_York")), mappings, tmp_path)
    written = json.loads(bz2.open(meta.path, "rt", encoding="utf-8").read())
    # 04:30 UTC on 7 March is 23:30 on 6 March in Eastern Time: the Event Date of the record.
    assert written["eventTimestamp"] == "20260306T233000.000000000"
    assert written["firmROEID"].startswith(written["eventTimestamp"][:8])


def test_a_file_holds_numbers_and_dates_as_json_numbers(spark, generator, tmp_path):
    import bz2
    # An allocation as Gold holds it: DECIMAL(38, 18) and DATE columns, read through Spark.
    gold = spark.sql(
        "SELECT 'MEPA' AS cat_event_code, '20260306_9' AS firm_roe_id, timestamp_micros(1772794800000000) AS event_timestamp, "
        "CAST(101.25 AS DECIMAL(38,18)) AS price, CAST(300 AS DECIMAL(38,18)) AS quantity, "
        "DATE'2026-03-06' AS trade_date, DATE'2026-03-09' AS settlement_date, false AS cancel_flag")
    row = generator.collect_cat_rows(spark, gold)[0]
    assert (row["price"], row["trade_date"]) == (D("101.250000000000000000"), datetime.date(2026, 3, 6))
    mappings = generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")
    row = full_row("fact_equity_allocation_events", "MEPA", **row, cat_reporter_imid="MYID", action_type="NEW", error_roe_id=None)
    [meta] = generator.generate_order_event_files({"equity_allocation_events": [row]}, "SUBID", datetime.datetime(2026, 3, 9, 18, 0, tzinfo=ZoneInfo("America/New_York")), mappings, tmp_path)
    line = bz2.open(meta.path, "rt", encoding="utf-8").read().strip()
    # The text of the file, not a parsed value: a number has no quotes and no padding.
    for part in ('"price":101.25', '"quantity":300', '"tradeDate":20260306', '"settlementDate":20260309', '"cancelFlag":false'):
        assert part in line, (part, line)
    assert json.loads(line)["eventTimestamp"] == "20260306T060000.000000000"


def test_the_sides_and_legs_of_a_days_events_are_read_and_no_other_days(spark, generator, monkeypatch):
    import uuid
    database = f"details_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE DATABASE {database}")
    try:
        spark.sql("SELECT * FROM VALUES (1L, DATE'2026-03-06'), (2L, DATE'2026-03-07'), (3L, DATE'2026-03-06') "
                  "AS t(equity_trade_event_sk, event_date)").write.saveAsTable(f"{database}.fact_equity_trade_events")
        spark.sql("SELECT * FROM VALUES (1L, 'buyDetails', 'ORD1', timestamp_micros(1772794800000000)), "
                  "(1L, 'sellDetails', 'ORD2', timestamp_micros(1772794800000000)), "
                  "(2L, 'buyDetails', 'ORD3', timestamp_micros(1772794800000000)) "
                  "AS t(equity_trade_event_sk, detail_field, order_id, order_key_date)").write.saveAsTable(f"{database}.fact_equity_trade_sides")
        spark.sql("SELECT * FROM VALUES (7L, DATE'2026-03-06'), (8L, DATE'2026-03-05') AS t(multileg_order_event_sk, event_date)"
                  ).write.saveAsTable(f"{database}.fact_multileg_order_events")
        spark.sql("SELECT * FROM VALUES (7L, 2, 'SL'), (7L, 1, 'B'), (8L, 1, 'B') AS t(multileg_order_event_sk, leg_seq, leg_side)"
                  ).write.saveAsTable(f"{database}.fact_multileg_order_legs")
        monkeypatch.setattr(generator, "GOLD_SCHEMA", database)
        day = datetime.date(2026, 3, 6)
        sides = generator.collect_details_from_gold(spark, "equity_trade_events", day)
        # The two sides of the trade of 6 March. Not the side of the 7 March trade; trade 3 has none.
        assert sorted((s["equity_trade_event_sk"], s["detail_field"], s["order_id"]) for s in sides) == [
            (1, "buyDetails", "ORD1"), (1, "sellDetails", "ORD2")]
        # A timestamp inside the details is the CAT string, in Eastern Time, like one of the event.
        assert {s["order_key_date"] for s in sides} == {"20260306T060000.000000000"}
        legs = generator.collect_details_from_gold(spark, "multileg_order_events", day)
        assert sorted((leg["multileg_order_event_sk"], leg["leg_seq"], leg["leg_side"]) for leg in legs) == [(7, 1, "B"), (7, 2, "SL")]
    finally:
        spark.sql(f"DROP DATABASE {database} CASCADE")
