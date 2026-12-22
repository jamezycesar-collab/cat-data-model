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

"""The six SCD2 dimension notebooks against the Gold DDL: each publishes the DDL's columns, in its order, with its types."""
from __future__ import annotations

import ast
import datetime
import decimal
import pathlib
import re
import sys
import types
import uuid

import pytest
from pyspark.sql import SparkSession, functions as F

REPO = pathlib.Path(__file__).resolve().parents[2]
DIM_PIPELINES = REPO / "dlt-pipelines" / "dim_pipelines"
DIM_DDL = REPO / "ddl" / "gold" / "01_dim_tables.sql"
SILVER_DDL = [REPO / "ddl" / "dv2" / name for name in ("dv2_hubs.sql", "dv2_satellites.sql", "dv2_pit_tables.sql", "dv2_reference.sql")]

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

DIMS = ["account", "desk", "instrument", "party", "trader", "venue"]

# Columns of the DDL that Silver has no source for. The notebooks write them
# empty. A column leaves this list when Silver gains its source and the
# notebook reads it. Nothing else may be empty in the run below.
EMPTY = {
 "account": {"account_holder_party_id_bk", "prime_broker_party_id_bk"},
 "desk": {"desk_type", "parent_desk_id_bk", "lei"},
 "instrument": {"sedol"},
 "party": set(),
 "trader": {"manager_trader_id_bk", "license_status", "series_7_holder", "series_24_holder"},
 "venue": {"market_category"},
}

# Where a column is read from: Silver tables and columns the Silver DDL defines.
SOURCES = {
 "account": {"base_currency": "sat_account_details.base_currency"},
 "desk": {"supervisor_party_id_bk": "hub_party.party_bk"},
 "instrument": {
  "instrument_type": "sat_instrument_classification.instrument_type",
  "issuer_party_id_bk": "hub_party.party_bk",
  "currency": "sat_instrument_details.primary_currency",
  "option_type": "sat_instrument_derivative_terms.option_type",
  "option_style": "sat_instrument_derivative_terms.exercise_style",
 },
 "venue": {"operating_mic": "ref_mic_dv.operating_mic", "venue_type": "sat_venue_details.venue_type"},
}
# Read from Silver as well, but not as a plain copy of one column.
ALSO_READ = [
 "sat_instrument_details.maturity_date", "sat_instrument_derivative_terms.expiration_date",
 "sat_instrument_derivative_terms.strike_price", "sat_instrument_derivative_terms.instrument_hk",
 "sat_instrument_derivative_terms.load_date", "pit_instrument.sat_instrument_derivative_terms_load_date",
 "sat_instrument_details.issuer_party_hk", "sat_desk_details.supervisor_party_hk", "hub_party.party_hk",
 "ref_mic_dv.mic_code", "ref_mic_dv.is_active",
]


def _columns(path: pathlib.Path) -> dict[str, list[tuple[str, str]]]:
 """{table: [(column, type)]} for one DDL file, columns in declared order."""
 out = {}
 for name, body, *_ in find_create_tables(path.read_text(encoding="utf-8")):
  columns = []
  for part in re.split(r",\s*\n", re.sub(r"--[^\n]*", "", body)):
   m = re.match(r"\s*(\w+)\s+([A-Za-z]+(?:\s*\([^)]*\))?)", part)
   if m and m.group(1).upper() not in ("CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "REFERENCES"):
    columns.append((m.group(1), m.group(2)))
  out[name.split(".")[-1]] = columns
 return out


GOLD = _columns(DIM_DDL)


def _schema_constant(dim: str) -> list[tuple[str, str]]:
 """DIM_<NAME>_SCHEMA of one notebook, read without running it."""
 source = (DIM_PIPELINES / f"dlt_dim_{dim}.py").read_text(encoding="utf-8")
 for node in ast.parse(source).body:
  if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == f"DIM_{dim.upper()}_SCHEMA":
   return [tuple(pair) for pair in ast.literal_eval(node.value)]
 raise AssertionError(f"dlt_dim_{dim}.py has no DIM_{dim.upper()}_SCHEMA")


# ---------------------------------------------------------------------------
# 1. The notebook's schema is the DDL's: same columns, same order, same types
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", DIMS)
def test_notebook_schema_is_the_ddl(dim):
 assert _schema_constant(dim) == GOLD[f"dim_{dim}"]


@pytest.mark.parametrize("dim", DIMS)
def test_notebook_publishes_through_its_schema(dim):
 source = (DIM_PIPELINES / f"dlt_dim_{dim}.py").read_text(encoding="utf-8")
 select = f"keyed.select(*[F.col(name).cast(data_type).alias(name) for name, data_type in DIM_{dim.upper()}_SCHEMA])"
 assert select in source.split(f"def dim_{dim}():", 1)[1]


# ---------------------------------------------------------------------------
# 2. The Silver columns the notebooks were pointed at exist in the Silver DDL
# ---------------------------------------------------------------------------
def test_named_silver_sources_are_in_the_silver_ddl():
 silver = {}
 for path in SILVER_DDL:
  for table, columns in _columns(path).items():
   silver[table] = {name for name, _ in columns}
 named = ALSO_READ + [source for sources in SOURCES.values() for source in sources.values()]
 missing = [s for s in named if s.split(".")[1] not in silver.get(s.split(".")[0], set())]
 assert missing == []


# ---------------------------------------------------------------------------
# 3. A run: the notebook is loaded with a stand-in for dlt and one row in each
# Silver table it reads. Every text value says where it came from.
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark() -> SparkSession:
 return (
 SparkSession.builder.appName("ws8-dim-columns").getOrCreate()
)


def _value(table: str, column: str):
 if column == "is_active" or column.endswith(("_flag", "_holder")):
  return True
 if column == "cdc_sequence":
  return datetime.datetime(2026, 3, 2, 9, 0)
 if column == "cdc_operation":
  return "UPSERT"
 if column.endswith("_date"):
  return datetime.date(2030, 1, 15)
 if column.endswith("price"):
  return decimal.Decimal("105.50000000")
 if column.endswith(("_hk", "_pk")) or column in ("mic", "mic_code"):
  return "k"  # keys join
 return f"{table}.{column}"


def _silver_reads(source: str) -> dict[str, set[str]]:
 """{silver table: columns the notebook reads from it}."""
 table_of = dict(re.findall(r'(\w+) = \(?\s*spark\.table\(f"\{SILVER_DB\}\.(\w+)"\)', source))
 alias_of = {alias: table_of[var] for var, alias in re.findall(r'(\w+)\.alias\("(\w+)"\)', source) if var in table_of}
 reads = {table: set() for table in table_of.values()}
 for alias, column in re.findall(r'F\.col\("(\w+)\.(\w+)"\)', source):
  reads[alias_of[alias]].add(column)
 if "ref_mic_dv" in reads:
  reads["ref_mic_dv"] |= {"is_active", "mic_code", "operating_mic"}
 return reads


def _run(spark, dim: str):
 path = DIM_PIPELINES / f"dlt_dim_{dim}.py"
 source = path.read_text(encoding="utf-8")
 silver_db = f"dimcols_{uuid.uuid4().hex[:10]}"
 spark.sql(f"CREATE DATABASE {silver_db}")
 for table, columns in _silver_reads(source).items():
  names = sorted(columns)
  spark.createDataFrame([tuple(_value(table, c) for c in names)], names).write.saveAsTable(f"{silver_db}.{table}")

 datasets, changes = {}, {}
 dlt = types.ModuleType("dlt")

 def dataset(**options):
  def wrap(function):
   datasets[options["name"]] = function
   return function
  return wrap

 def read(name):
  if name in datasets:
   return datasets[name]()
  # The history table, as apply_changes leaves it for one open version.
  spec = changes[name]
  frame = read(spec["source"])
  return (frame.withColumn("__START_AT", spec["sequence_by"]).withColumn("__END_AT", F.lit(None).cast("timestamp"))
          .drop(*spec["except_column_list"]))

 def apply_changes(target, **spec):
  changes[target] = spec

 dlt.table = dlt.view = dataset
 dlt.expect_all_or_fail = lambda rules: (lambda function: function)
 dlt.read = dlt.read_stream = read
 dlt.create_streaming_table = lambda **options: None
 dlt.apply_changes = apply_changes

 before = spark.conf.get("silver_database", None)
 spark.conf.set("silver_database", silver_db)
 real_dlt = sys.modules.get("dlt")
 sys.modules["dlt"] = dlt
 try:
  exec(compile(source, str(path), "exec"), {"spark": spark, "__name__": f"dim_{dim}_notebook"})
  published = read(f"dim_{dim}")
  rows = published.collect()
  return published.dtypes, rows, changes[f"dim_{dim}_scd2"]
 finally:
  if real_dlt is None:
   sys.modules.pop("dlt", None)
  else:
   sys.modules["dlt"] = real_dlt
  spark.conf.set("silver_database", before) if before is not None else spark.conf.unset("silver_database")
  spark.sql(f"DROP DATABASE {silver_db} CASCADE")


@pytest.fixture(scope="module")
def runs(spark):
 return {dim: _run(spark, dim) for dim in DIMS}


@pytest.mark.parametrize("dim", DIMS)
def test_published_table_has_the_ddl_columns_and_types(runs, dim):
 dtypes, rows, _ = runs[dim]
 assert dtypes == [(name, data_type.lower()) for name, data_type in GOLD[f"dim_{dim}"]]
 assert len(rows) == 1


@pytest.mark.parametrize("dim", DIMS)
def test_only_the_columns_silver_cannot_supply_are_empty(runs, dim):
 _, rows, _ = runs[dim]
 row = rows[0].asDict()
 assert {name for name, value in row.items() if value is None} == EMPTY[dim]


@pytest.mark.parametrize("dim", sorted(SOURCES))
def test_columns_come_from_the_silver_columns_named(runs, dim):
 _, rows, _ = runs[dim]
 row = rows[0].asDict()
 assert {name: row[name] for name in SOURCES[dim]} == SOURCES[dim]


def test_instrument_takes_expiry_and_strike_from_the_derivative_terms(runs):
 row = runs["instrument"][1][0].asDict()
 assert row["strike_price"] == decimal.Decimal("105.50000000")
 assert row["maturity_date"] == datetime.date(2030, 1, 15)


# ---------------------------------------------------------------------------
# 4. A change to any attribute starts a new version: apply_changes tracks every
# column between the business key and the effective dates, and row_hash covers them
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dim", DIMS)
def test_every_attribute_is_tracked(runs, dim):
 _, _, spec = runs[dim]
 ddl = [name for name, _ in GOLD[f"dim_{dim}"]]
 attributes = ddl[2:ddl.index("effective_start_date")]
 assert spec["track_history_column_list"] == attributes + ["row_hash", "dv2_source_hk"]
