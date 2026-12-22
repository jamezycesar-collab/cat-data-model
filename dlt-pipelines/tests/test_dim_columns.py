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

"""The six SCD2 dimension notebooks against the Gold DDL: each publishes the DDL's columns, in its order, with its types, from Silver columns the Silver DDL defines."""
from __future__ import annotations

import ast
import datetime
import decimal

import pytest
from pyspark.sql import SparkSession

from dim_notebook_harness import BUSINESS_KEY, DAY_1, DIMS, GOLD, SILVER, Silver, notebook_source, run_notebook

# Columns of the Gold DDL that Silver has no source for. The notebooks write
# them empty. A column leaves this list when Silver gains its source and the
# notebook reads it. Nothing else may be empty in the run below.
EMPTY = {
 "account": {"account_holder_party_id_bk"},
 "cat_reporter": set(),
 "desk": {"desk_type", "parent_desk_id_bk", "lei"},
 "instrument": set(),
 "party": {"cat_imid"},
 "trader": set(),
 "venue": {"venue_type", "market_category"},
}

# Where each text column of a dimension comes from: Silver table and column.
SOURCES = {
 "account": {
  "account_id_bk": "hub_account.account_bk",
  "account_type": "sat_account_details.account_type",
  "custodian_party_id_bk": "hub_party.party_bk",
  "clearing_member_party_id_bk": "hub_party.party_bk",
  "prime_broker_party_id_bk": "hub_party.party_bk",
  "base_currency": "sat_account_details.base_currency",
  "account_status": "sat_account_status.account_status",
 },
 "cat_reporter": {
  "cat_reporter_imid": "hub_cat_reporter.cat_reporter_bk",
  "party_id_bk": "hub_party.party_bk",
 },
 "desk": {
  "desk_id_bk": "hub_desk.desk_bk",
  "desk_name": "sat_desk_details.desk_name",
  "desk_hierarchy_path": "sat_desk_details.desk_hierarchy_path",
  "supervisor_party_id_bk": "hub_party.party_bk",
 },
 "instrument": {
  "instrument_id_bk": "hub_instrument.instrument_bk",
  "isin": "sat_instrument_identifiers.isin",
  "cusip": "sat_instrument_identifiers.cusip",
  "sedol": "sat_instrument_identifiers.sedol",
  "figi": "sat_instrument_identifiers.figi",
  "symbol": "sat_instrument_details.ticker",
  "security_id": "sat_instrument_identifiers.isin",
  "asset_class": "sat_instrument_classification.asset_class",
  "cfi_code": "sat_instrument_details.cfi_code",
  "instrument_type": "sat_instrument_classification.instrument_type",
  "primary_exchange_mic": "sat_instrument_details.primary_listing_mic",
  "issuer_party_id_bk": "hub_party.party_bk",
  "currency": "sat_instrument_details.primary_currency",
  "option_type": "sat_instrument_derivative_terms.option_type",
  "option_style": "sat_instrument_derivative_terms.exercise_style",
 },
 "party": {
  "party_id_bk": "hub_party.party_bk",
  "lei": "sat_party_details.lei",
  "crd": "sat_party_cat_ids.crd",
  "fdid": "sat_party_cat_ids.fdid",
  "party_type": "sat_party_details.party_type",
  "party_status": "sat_party_details.party_status",
  "legal_form": "sat_party_details.legal_form",
  "incorporation_country": "sat_party_details.jurisdiction_country",
  "domicile_country": "sat_party_details.domicile_country",
  "tax_residency": "sat_party_classification.tax_jurisdiction",
  "ultimate_parent_party_id": "hub_party.party_bk",
  "mifid_ii_category": "sat_party_details.mifid_ii_category",
 },
 "trader": {
  "trader_id_bk": "hub_trader.trader_bk",
  "cat_trader_id": "sat_trader_registration.cat_trader_id",
  "given_name_hash": "sat_trader_details.given_name_hash",
  "family_name_hash": "sat_trader_details.family_name_hash",
  "desk_id_bk": "hub_desk.desk_bk",
  "manager_trader_id_bk": "hub_trader.trader_bk",
  "license_status": "sat_trader_registration.license_status",
 },
 "venue": {
  "venue_id_bk": "hub_venue.venue_bk",
  "mic": "sat_venue_details.mic_segment",
  "operating_mic": "sat_venue_details.mic_code",
  "venue_name": "sat_venue_details.venue_name",
  "venue_category": "sat_venue_details.venue_type",
  "country_code": "sat_venue_details.country_code",
 },
}
# Columns that are not a plain copy of one text column: flags, dates, numbers and one derived label.
OTHER = {
 "account": {"cat_large_trader_flag": True},
 "cat_reporter": {},
 "desk": {},
 "instrument": {"security_id_source": "ISIN", "maturity_date": DAY_1, "strike_price": decimal.Decimal("105.50000000")},
 "party": {"g_sib_flag": True, "pep_flag": True},
 "trader": {"series_7_holder": True, "series_24_holder": True},
 "venue": {},
}


def _schema_constant(dim: str) -> list[tuple[str, str]]:
 """DIM_<NAME>_SCHEMA of one notebook, read without running it."""
 for node in ast.parse(notebook_source(dim)).body:
  if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == f"DIM_{dim.upper()}_SCHEMA":
   return [tuple(pair) for pair in ast.literal_eval(node.value)]
 raise AssertionError(f"dlt_dim_{dim}.py has no DIM_{dim.upper()}_SCHEMA")


def _attributes(dim: str) -> list[str]:
 names = [name for name, _ in GOLD[f"dim_{dim}"]]
 return names[2:names.index("effective_start_date")]


# ---------------------------------------------------------------------------
# 1. The notebook's schema is the DDL's: same columns, same order, same types
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", DIMS)
def test_notebook_schema_is_the_ddl(dim):
 assert _schema_constant(dim) == GOLD[f"dim_{dim}"]


@pytest.mark.parametrize("dim", DIMS)
def test_notebook_publishes_through_its_schema(dim):
 select = f"keyed.select(*[F.col(name).cast(data_type).alias(name) for name, data_type in DIM_{dim.upper()}_SCHEMA])"
 assert select in notebook_source(dim).split(f"def dim_{dim}():", 1)[1]


# ---------------------------------------------------------------------------
# 2. Every attribute of every dimension is accounted for above, and every
# source named is a column of the Silver DDL
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", DIMS)
def test_every_attribute_has_a_stated_source_or_is_stated_empty(dim):
 stated = (set(SOURCES[dim]) - {BUSINESS_KEY[dim]}) | set(OTHER[dim]) | EMPTY[dim]
 assert stated == set(_attributes(dim))


def test_named_silver_sources_are_in_the_silver_ddl():
 named = {source for sources in SOURCES.values() for source in sources.values()}
 missing = sorted(s for s in named if s.split(".")[1] not in {name for name, _ in SILVER.get(s.split(".")[0], [])})
 assert missing == []


# ---------------------------------------------------------------------------
# 3. A run. Silver is built from the Silver DDL, with one row in every table
# the notebook reads. Every text value says which Silver column it is.
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-dim-columns").getOrCreate()
)


@pytest.fixture(scope="module")
def runs(spark):
 out = {}
 for dim in DIMS:
  silver = Silver(spark, dim)
  try:
   silver.seed()
   published, _, flow = run_notebook(spark, dim, silver)
   out[dim] = (published.dtypes, [r.asDict() for r in published.collect()], flow)
  finally:
   silver.drop()
 return out


@pytest.mark.parametrize("dim", DIMS)
def test_published_table_has_the_ddl_columns_and_types(runs, dim):
 dtypes, rows, _ = runs[dim]
 assert dtypes == [(name, data_type.lower()) for name, data_type in GOLD[f"dim_{dim}"]]
 assert len(rows) == 1


@pytest.mark.parametrize("dim", DIMS)
def test_only_the_columns_silver_cannot_supply_are_empty(runs, dim):
 row = runs[dim][1][0]
 assert {name for name, value in row.items() if value is None} == EMPTY[dim]


@pytest.mark.parametrize("dim", DIMS)
def test_columns_come_from_the_silver_columns_named(runs, dim):
 row = runs[dim][1][0]
 assert {name: row[name] for name in SOURCES[dim]} == SOURCES[dim]
 assert {name: row[name] for name in OTHER[dim]} == OTHER[dim]


@pytest.mark.parametrize("dim", DIMS)
def test_the_one_snapshot_gives_one_current_version(runs, dim):
 row = runs[dim][1][0]
 assert (row["effective_start_date"], row["effective_end_date"], row["is_current"]) == (DAY_1, datetime.date(9999, 12, 31), True)
 assert row[f"dim_{dim}_sk"] is not None and len(row["row_hash"]) == 64
 assert row["record_source"].endswith(f".hub_{dim}")


# ---------------------------------------------------------------------------
# 4. A change to any attribute starts a new version: every column between the
# business key and the effective dates is tracked, and row_hash covers them
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", DIMS)
def test_every_attribute_is_tracked(runs, dim):
 flow = runs[dim][2]
 assert flow["keys"] == [BUSINESS_KEY[dim]]
 assert flow["track_history_column_list"] == _attributes(dim) + ["row_hash", "dv2_source_hk"]
