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

"""Run a dimension notebook locally: Silver tables built from the Silver DDL, and a stand-in for dlt that keeps SCD2 history from snapshots."""
from __future__ import annotations

import datetime
import decimal
import pathlib
import re
import sys
import types
import uuid

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

REPO = pathlib.Path(__file__).resolve().parents[2]
DIM_PIPELINES = REPO / "dlt-pipelines" / "dim_pipelines"
DIM_DDL = REPO / "ddl" / "gold" / "01_dim_tables.sql"
SILVER_DDL = [REPO / "ddl" / "dv2" / name for name in ("dv2_hubs.sql", "dv2_satellites.sql", "dv2_links.sql", "dv2_pit_tables.sql")]

sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

DIMS = ["account", "cat_reporter", "desk", "instrument", "party", "trader", "venue"]
# The business key column of each dimension in Gold.
BUSINESS_KEY = {dim: f"{dim}_id_bk" for dim in DIMS} | {"cat_reporter": "cat_reporter_imid"}
LOADED = datetime.datetime(2026, 3, 1, 6, 0)  # load date of the first satellite rows
DAY_1 = datetime.date(2026, 3, 2)


def ddl_columns(path: pathlib.Path) -> dict[str, list[tuple[str, str]]]:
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


def silver_ddl() -> dict[str, list[tuple[str, str]]]:
 tables = {}
 for path in SILVER_DDL:
  tables.update(ddl_columns(path))
 return tables


GOLD = ddl_columns(DIM_DDL)
SILVER = silver_ddl()


def notebook_source(dim: str) -> str:
 return (DIM_PIPELINES / f"dlt_dim_{dim}.py").read_text(encoding="utf-8")


def silver_tables_read(dim: str) -> list[str]:
 """The Silver tables a notebook names, in spark.table(...) or as its snapshot feed."""
 return sorted(set(re.findall(r'f"\{SILVER_DB\}\.(\w+)"', notebook_source(dim))))


def default_value(table: str, column: str, data_type: str, key: str, day: datetime.date):
 """A value for one Silver column. Text says where it came from, so a Gold value shows its source."""
 kind = data_type.upper()
 if column == "load_end_date":
  return None  # the row is current
 if column.endswith("_hk"):
  return key  # every hash key is the same, so every join finds its row
 if kind == "BOOLEAN":
  return True
 if kind == "TIMESTAMP":
  return LOADED
 if kind == "DATE":
  return day
 if kind.startswith("DECIMAL"):
  return decimal.Decimal("105.5")
 return f"{table}.{column}"


def default_row(table: str, key: str = "k", day: datetime.date = DAY_1, **values) -> dict:
 row = {name: default_value(table, name, data_type, key, day) for name, data_type in SILVER[table]}
 unknown = set(values) - set(row)
 assert not unknown, f"{table} has no column {sorted(unknown)} in the Silver DDL"
 row.update(values)
 return row


class Silver:
 """A scratch database holding the Silver tables one notebook reads, with the Silver DDL's columns and types."""

 def __init__(self, spark, dim: str):
  self.spark, self.dim = spark, dim
  self.database = f"dimsilver_{uuid.uuid4().hex[:10]}"
  spark.sql(f"CREATE DATABASE {self.database}")
  self.tables = silver_tables_read(dim)
  for table in self.tables:
   assert table in SILVER, f"dlt_dim_{dim}.py reads {table}, which the Silver DDL does not define"
   columns = ", ".join(f"{name} {data_type}" for name, data_type in SILVER[table])
   spark.sql(f"CREATE TABLE {self.database}.{table} ({columns}) USING parquet")

 def insert(self, table: str, **values):
  row = default_row(table, **values)
  schema = self.spark.table(f"{self.database}.{table}").schema
  self.spark.createDataFrame([tuple(row[f.name] for f in schema)], schema).write.insertInto(f"{self.database}.{table}")

 def seed(self, key: str = "k", day: datetime.date = DAY_1):
  """One row in every table the notebook reads, all for one key on one snapshot day."""
  for table in self.tables:
   self.insert(table, key=key, day=day)

 def drop(self):
  self.spark.sql(f"DROP DATABASE {self.database} CASCADE")


def _history_from_snapshots(spark, source, keys, tracked):
 """What apply_changes_from_snapshot leaves in an SCD2 target: each snapshot is compared with the one before."""
 closed, current, schema, latest = [], {}, None, None
 while True:
  nxt = source(latest)
  if nxt is None:
   break
  frame, version = nxt
  assert latest is None or version > latest, "snapshot versions must increase"
  schema = frame.schema
  rows = {tuple(r[k] for k in keys): r.asDict() for r in frame.collect()}
  assert len(rows) == frame.count(), "a snapshot holds one row per key"
  for key, row in rows.items():
   if key not in current:
    current[key] = dict(row, __START_AT=version)
   elif any(current[key][c] != row[c] for c in tracked):
    closed.append(dict(current[key], __END_AT=version))
    current[key] = dict(row, __START_AT=version)
   else:
    current[key].update(row)  # columns that are not tracked change in place
  for key in [k for k in current if k not in rows]:
   closed.append(dict(current.pop(key), __END_AT=version))  # gone from the snapshot: closed
  latest = version
 assert schema is not None, "the first call of a snapshot source must return a snapshot"
 full = StructType(schema.fields + [StructField("__START_AT", StringType()), StructField("__END_AT", StringType())])
 rows = closed + [dict(r, __END_AT=None) for r in current.values()]
 return spark.createDataFrame([tuple(r[f.name] for f in full) for r in rows], full)


def run_notebook(spark, dim: str, silver: Silver):
 """Load one notebook with a stand-in for dlt. Returns (published dim, history table, apply_changes_from_snapshot arguments)."""
 path = DIM_PIPELINES / f"dlt_dim_{dim}.py"
 datasets, rules, flows, cache = {}, {}, {}, {}
 dlt = types.ModuleType("dlt")

 def dataset(**options):
  def wrap(function):
   datasets[options["name"]] = function
   return function
  return wrap

 def expectations(expected):
  def wrap(function):
   rules[next(n for n, f in datasets.items() if f is function)] = dict(expected)
   return function
  return wrap

 def create_streaming_table(name, expect_all_or_fail=None, **options):
  rules[name] = dict(expect_all_or_fail or {})

 def apply_changes_from_snapshot(target, **spec):
  flows[target] = spec

 def read(name):
  if name not in cache:
   if name in flows:
    spec = flows[name]
    assert spec["stored_as_scd_type"] == 2
    frame = _history_from_snapshots(spark, spec["source"], spec["keys"], spec["track_history_column_list"])
   else:
    frame = datasets[name]()
   for rule, condition in rules.get(name, {}).items():
    broken = frame.filter(~F.coalesce(F.expr(condition), F.lit(False))).count()
    assert broken == 0, f"{name}: {broken} rows break {rule}"
   cache[name] = frame.cache()
  return cache[name]

 dlt.table = dlt.view = dataset
 dlt.expect_all_or_fail = expectations
 dlt.read = read
 dlt.create_streaming_table = create_streaming_table
 dlt.apply_changes_from_snapshot = apply_changes_from_snapshot

 before = spark.conf.get("silver_database", None)
 spark.conf.set("silver_database", silver.database)
 real_dlt = sys.modules.get("dlt")
 sys.modules["dlt"] = dlt
 try:
  exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), {"spark": spark, "__name__": f"dim_{dim}_notebook"})
  published = read(f"dim_{dim}")
  published.count()
  return published, read(f"dim_{dim}_scd2"), flows[f"dim_{dim}_scd2"]
 finally:
  if real_dlt is None:
   sys.modules.pop("dlt", None)
  else:
   sys.modules["dlt"] = real_dlt
  spark.conf.set("silver_database", before) if before is not None else spark.conf.unset("silver_database")
