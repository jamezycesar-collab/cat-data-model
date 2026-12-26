# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""The key dates of a multi-leg order and quote: midnight Eastern on the key date, whatever the session's time zone.

orderKeyDate and quoteKeyDate are Timestamps in CAT, and Gold holds them as
TIMESTAMP. The Silver hubs hold a DATE. Until 2026-12-26 the notebook cast
that date to a timestamp, which is midnight in the session's time zone: on a
session in UTC the key date of 16 November was 7 PM Eastern on 15 November,
and the submission generator, which writes Eastern Time, sent the day before.

The tests run the notebook in three session time zones, on a winter and a
summer key date, and follow the value through the submission generator.
"""
from __future__ import annotations

import datetime
import importlib.util
import pathlib
import sys
import uuid
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from test_multileg_pipeline import (  # noqa: E402
 CORE_LINKS_DDL, DIM_DDL, GOLD_DDL, NOTEBOOK, OPERATIONAL_DDL, SILVER_DDL, _create, _literal, _notebook_constants, _tables)
from test_multileg_repairs import _load, _q  # noqa: E402

REPO = pathlib.Path(__file__).resolve().parents[2]
GENERATOR = REPO / "ddl" / "gold" / "07_submission_generator.py"
EASTERN = ZoneInfo("America/New_York")
T = "TIMESTAMP'2026-03-06 10:00:00'"
# key date -> (the season, the offset of Eastern Time from UTC on that day)
KEY_DATES = {"2026-11-16": ("winter", -5), "2026-07-15": ("summer", -4)}


def _midnight_eastern_epoch(day: str) -> int:
 return int(datetime.datetime.fromisoformat(day).replace(tzinfo=EASTERN).timestamp())


def _cat_text(day: str) -> str:
 """Midnight on the day as the generator writes a timestamp: the CAT STRING form, in Eastern Time."""
 return day.replace("-", "") + "T000000.000000000"


@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return SparkSession.builder.appName("multileg-key-dates").getOrCreate()


@pytest.fixture(scope="module")
def generator():
 spec = importlib.util.spec_from_file_location("submission_generator_key_dates_under_test", GENERATOR)
 module = importlib.util.module_from_spec(spec)
 sys.modules[spec.name] = module
 spec.loader.exec_module(module)
 return module


@pytest.fixture(scope="module", params=["UTC", "America/New_York", "Asia/Kolkata"])
def loaded(spark, generator, request):
 """The notebook run in one session time zone over an order and a quote of each key date, and their rows as the generator reads them."""
 zone = request.param
 before = spark.conf.get("spark.sql.session.timeZone")
 spark.conf.set("spark.sql.session.timeZone", zone)
 suffix = uuid.uuid4().hex[:8]
 silver_db, gold_db = f"mlk_silver_{suffix}", f"mlk_gold_{suffix}"
 try:
  spark.sql(f"CREATE DATABASE {silver_db}")
  spark.sql(f"CREATE DATABASE {gold_db}")
  silver = _tables(SILVER_DDL)
  _create(spark, silver_db, silver)
  _create(spark, gold_db, _tables(DIM_DDL), only={"dim_party", "dim_cat_reporter", "dim_event_type", "dim_venue", "dim_instrument"})
  _create(spark, gold_db, _tables(OPERATIONAL_DDL), only={"cat_feedback_error"})
  _create(spark, silver_db, _tables(CORE_LINKS_DDL), only={"link_cat_delete_instruction"})
  constants = _notebook_constants()

  def insert(database, table, **values):
   spark.sql(f"INSERT INTO {database}.{table} ({', '.join(values)}) VALUES ({', '.join(str(v) for v in values.values())})")

  def needed(table, code, rules):
   types_of = dict(silver[table][0])
   return {name[: -len("_required")]: _literal(types_of[name[: -len("_required")]]) for name, rule in rules.items()
           if f"'{code}'" in rule.split(" OR ")[0]}

  forever = dict(effective_start_date="DATE'2020-01-01'", effective_end_date="DATE'9999-12-31'")
  insert(gold_db, "dim_party", dim_party_sk=7, party_id_bk="'P7'", **forever)
  insert(gold_db, "dim_cat_reporter", dim_cat_reporter_sk=71, cat_reporter_imid="'ABCD'", party_id_bk="'P7'", **forever)
  for sk, code in ((1, "MLNO"), (2, "MLNQ")):
   insert(gold_db, "dim_event_type", dim_event_type_sk=sk, cat_event_code=_q(code))
  insert(silver_db, "hub_rfq", rfq_hk="'RHK1'", rfq_bk="'RFQ-1'", load_dts=T, record_source="'t'", dv2_source_hk="'s'")
  for day, (season, offset) in KEY_DATES.items():
   # The event is at noon Eastern on the key date. The key date itself is a DATE in the hub.
   noon = f"TIMESTAMP'{day} {12 - offset:02d}:00:00+00:00'"
   insert(silver_db, "hub_multileg_order", multileg_order_hk=_q(f"O-{season}"), multileg_order_bk_orderID=_q(f"ORD-{season}"),
          multileg_order_bk_keyDate=f"DATE'{day}'", multileg_order_bk_imid="'ABCD'", load_dts=T, record_source="'t'", dv2_source_hk="'s'")
   insert(silver_db, "link_multileg_event", multileg_event_hk=_q(f"E-{season}"), multileg_order_hk=_q(f"O-{season}"),
          firm_roe_id=_q(day.replace("-", "") + "_order"), event_code="'MLNO'", event_timestamp=noon, event_type_hk="'e'",
          load_dts=T, record_source="'src-file'", dv2_source_hk="'batch-1'")
   insert(silver_db, "sat_multileg_event_state", multileg_event_hk=_q(f"E-{season}"), load_dts=T, hash_diff="'h'", record_source="'t'",
          action_type="'NEW'", **needed("sat_multileg_event_state", "MLNO", constants["ORDER_REQUIRED"]))
   insert(silver_db, "hub_multileg_quote", multileg_quote_hk=_q(f"Q-{season}"), multileg_quote_bk_quoteID=_q(f"QUO-{season}"),
          multileg_quote_bk_keyDate=f"DATE'{day}'", multileg_quote_bk_imid="'ABCD'", multileg_quote_bk_rfqID="'RFQ-1'",
          load_dts=T, record_source="'t'", dv2_source_hk="'s'")
   insert(silver_db, "link_multileg_quote_event", multileg_quote_event_hk=_q(f"QE-{season}"), multileg_quote_hk=_q(f"Q-{season}"),
          firm_roe_id=_q(day.replace("-", "") + "_quote"), event_code="'MLNQ'", event_timestamp=noon, event_date=f"DATE'{day}'",
          load_dts=T, record_source="'src-file'", dv2_source_hk="'batch-1'")
   quote_values = needed("sat_multileg_quote_event_state", "MLNQ", constants["QUOTE_REQUIRED"])
   quote_values["rfq_id"] = "'RFQ-1'"
   insert(silver_db, "sat_multileg_quote_event_state", multileg_quote_event_hk=_q(f"QE-{season}"), load_dts=T, hash_diff="'h'",
          record_source="'t'", action_type="'NEW'", **quote_values)

  result, _rules = _load(spark, silver_db, gold_db)
  facts = {"order": result["fact_multileg_order_events"], "quote": result["fact_multileg_quote_events"]}
  key_column = {"order": "order_key_date", "quote": "quote_key_date"}
  # The instant Gold holds, as seconds since 1970, which no time zone changes.
  epochs = {kind: {r["firm_roe_id"]: r["epoch"] for r in frame.select("firm_roe_id", F.unix_timestamp(key_column[kind]).alias("epoch")).collect()}
            for kind, frame in facts.items()}
  # The rows as the submission generator collects them from Gold: its timestamps as CAT STRINGs.
  collected = {kind: {r["firm_roe_id"]: r for r in generator.collect_cat_rows(spark, frame)} for kind, frame in facts.items()}
  session_zone_after = spark.conf.get("spark.sql.session.timeZone")
  yield zone, epochs, collected, session_zone_after
 finally:
  spark.sql(f"DROP DATABASE IF EXISTS {silver_db} CASCADE")
  spark.sql(f"DROP DATABASE IF EXISTS {gold_db} CASCADE")
  spark.conf.set("spark.sql.session.timeZone", before)


@pytest.mark.parametrize("day", KEY_DATES)
@pytest.mark.parametrize("kind", ["order", "quote"])
def test_the_key_date_is_midnight_eastern_in_every_session_time_zone(loaded, kind, day):
 zone, epochs, _collected, _ = loaded
 roe = day.replace("-", "") + "_" + kind
 # Midnight Eastern is 05:00 UTC in winter and 04:00 UTC in summer. The instant is the same in every session.
 assert epochs[kind][roe] == _midnight_eastern_epoch(day), (zone, kind, day)
 offset = KEY_DATES[day][1]
 assert datetime.datetime.fromtimestamp(epochs[kind][roe], datetime.timezone.utc).strftime("%Y-%m-%d %H:%M") == f"{day} {-offset:02d}:00"


@pytest.mark.parametrize("day", KEY_DATES)
@pytest.mark.parametrize("kind", ["order", "quote"])
def test_the_generator_reads_the_key_date_as_the_key_date(loaded, generator, kind, day):
 zone, _epochs, collected, session_zone_after = loaded
 roe = day.replace("-", "") + "_" + kind
 column = {"order": "order_key_date", "quote": "quote_key_date"}[kind]
 row = collected[kind][roe]
 # As collected from Gold: the CAT Timestamp STRING in Eastern Time. The day is the key date, not the day before.
 assert row[column] == _cat_text(day), (zone, kind, day, row[column])
 # And as the field of the record, through the field mapping.
 table, code, field = {"order": ("fact_multileg_order_events", "MLNO", "orderKeyDate"),
                       "quote": ("fact_multileg_quote_events", "MLNQ", "quoteKeyDate")}[kind]
 mappings = generator.load_field_mappings(REPO / "ddl" / "gold" / "06_cat_field_mapping.csv")
 record = generator._shape_present(row, generator.mappings_for(table, code, mappings))
 assert record[field] == _cat_text(day), (zone, kind, day)
 assert record["firmROEID"] == roe and record["type"] == code
 # The event itself is at noon Eastern on that day, and the generator left the session's time zone as it found it.
 assert record["eventTimestamp"] == day.replace("-", "") + "T120000.000000000"
 assert session_zone_after == zone


def test_the_notebook_takes_no_key_date_in_the_session_time_zone():
 source = NOTEBOOK.read_text(encoding="utf-8")
 assert 'eastern_midnight("multileg_order_bk_keyDate").alias("order_key_date"),' in source
 assert 'eastern_midnight("multileg_quote_bk_keyDate").alias("quote_key_date"),' in source
 assert """return F.expr(f"make_timestamp(year({date_column}), month({date_column}), day({date_column}), 0, 0, 0, '{CAT_TIME_ZONE}')")""" in source
 code = "\n".join(line for line in source.splitlines() if not line.lstrip().startswith("#"))
 assert '.cast("timestamp")' not in code
 # The hubs hold a DATE and the facts a TIMESTAMP: the time of day is not kept, and the notebook says so.
 silver, gold = _tables(SILVER_DDL), _tables(GOLD_DDL)
 assert dict(silver["hub_multileg_order"][0])["multileg_order_bk_keyDate"] == "DATE"
 assert dict(silver["hub_multileg_quote"][0])["multileg_quote_bk_keyDate"] == "DATE"
 assert dict(gold["fact_multileg_order_events"][0])["order_key_date"] == "TIMESTAMP"
 assert dict(gold["fact_multileg_quote_events"][0])["quote_key_date"] == "TIMESTAMP"
 assert "# OPEN: the time of day. Silver keeps the date of the key only" in source
