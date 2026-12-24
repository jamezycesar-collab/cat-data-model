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

"""The timestamps the submission generator writes.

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


def test_dates_and_decimals_are_written_as_before(generator):
    # Not changed here. The specification has Date as an 8-digit NUMBER and Price as a NUMBER; this module
    # writes both as strings. Recorded so that the difference is visible, not because it is right.
    written = json.loads(json.dumps({"d": datetime.date(2026, 3, 6), "p": decimal.Decimal("101.25")}, default=generator._json_default))
    assert written == {"d": "2026-03-06", "p": "101.25"}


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
    row.update(cat_event_code="MENO", firm_roe_id="20260306_1")
    mappings = generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")
    meta = generator.SubmissionMetadata("SUBID", "MYID", datetime.date(2026, 3, 7), "equity_order_events")
    generator.generate_submission([row], meta, mappings, tmp_path)
    written = json.loads(bz2.open(tmp_path / meta.filename(), "rt", encoding="utf-8").read())
    # 04:30 UTC on 7 March is 23:30 on 6 March in Eastern Time: the Event Date of the record.
    assert written["eventTimestamp"] == "20260306T233000.000000000"
    assert written["firmROEID"].startswith(written["eventTimestamp"][:8])
