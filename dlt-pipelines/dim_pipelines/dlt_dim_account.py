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

"""SCD2 dim_account pipeline. Reads the daily Silver snapshot of the account hub and its satellites and keeps SCD2 history with apply_changes_from_snapshot."""
import dlt
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DateType, StringType, TimestampType

SILVER_DB = spark.conf.get("silver_database", "silver")

# The dimension's columns, in the order and with the types ddl/gold/01_dim_tables.sql
# declares. dlt-pipelines/tests/test_dim_columns.py fails if the two differ.
DIM_ACCOUNT_SCHEMA = [
 ("dim_account_sk", "BIGINT"),
 ("account_id_bk", "STRING"),
 ("account_type", "STRING"),
 ("account_holder_party_id_bk", "STRING"),
 ("custodian_party_id_bk", "STRING"),
 ("clearing_member_party_id_bk", "STRING"),
 ("prime_broker_party_id_bk", "STRING"),
 ("base_currency", "STRING"),
 ("account_status", "STRING"),
 ("cat_large_trader_flag", "BOOLEAN"),
 ("effective_start_date", "DATE"),
 ("effective_end_date", "DATE"),
 ("is_current", "BOOLEAN"),
 ("row_hash", "STRING"),
 ("dv2_source_hk", "STRING"),
 ("load_date", "TIMESTAMP"),
 ("record_source", "STRING"),
]
# What a version is made of: every column between the business key and the effective dates.
DIM_ACCOUNT_ATTRIBUTES = [name for name, _ in DIM_ACCOUNT_SCHEMA[2:DIM_ACCOUNT_SCHEMA.index(("effective_start_date", "DATE"))]]

# ---------------------------------------------------------------------------
# The change feed. Silver's point-in-time table holds one snapshot of the
# dimension's keys a day: for each key, the load date of the row of each
# satellite in force that day. apply_changes_from_snapshot is given the
# snapshots one day at a time, oldest first, with the day (an ISO date) as
# the version, and works out what changed: a new key opens a version, a
# changed attribute closes one and opens the next, and a key missing from a
# later snapshot is closed. __START_AT and __END_AT hold those days.
# Silver keeps its snapshots for a limited time (pit_retention_days). A day
# that aged out before the pipeline ran cannot be replayed: its changes are
# dated to the next snapshot still there.
# This block is kept identical in the six SCD2 dimension notebooks;
# dlt-pipelines/tests/test_dim_snapshots.py checks that.
# ---------------------------------------------------------------------------
def satellite_as_of(alias, hub_key, load_date_column):
 """Join condition: the satellite row the snapshot points at for this key."""
 return (F.col(f"pit.{hub_key}") == F.col(f"{alias}.{hub_key}")) & (F.col(f"pit.{load_date_column}") == F.col(f"{alias}.load_date"))

def snapshot_feed(pit_table, snapshot_of):
 """Source for apply_changes_from_snapshot: (the rows of the next snapshot day, that day), or None when there is none."""
 def next_snapshot_and_version(latest_version):
  days = spark.table(pit_table).select("snapshot_date").distinct()
  if latest_version is not None:
   days = days.filter(F.col("snapshot_date") > F.lit(latest_version).cast("date"))
  day = days.agg(F.min("snapshot_date")).first()[0]
  if day is None:
   return None
  return snapshot_of(day), day.isoformat()
 return next_snapshot_and_version

def account_snapshot(snapshot_date):
 """dim_account's rows as Silver had them on one snapshot day: one row per account."""
 pit = spark.table(f"{SILVER_DB}.pit_account").filter(F.col("snapshot_date") == F.lit(snapshot_date))
 hub = spark.table(f"{SILVER_DB}.hub_account")
 sd = spark.table(f"{SILVER_DB}.sat_account_details")
 ss = spark.table(f"{SILVER_DB}.sat_account_status")
 sc = spark.table(f"{SILVER_DB}.sat_account_custodian")
 party = spark.table(f"{SILVER_DB}.hub_party")

 return (
  pit.alias("pit")
  .join(hub.alias("h"), F.col("pit.account_hk") == F.col("h.account_hk"))
  .join(sd.alias("sd"), satellite_as_of("sd", "account_hk", "sat_account_details_load_date"), "left")
  .join(ss.alias("ss"), satellite_as_of("ss", "account_hk", "sat_account_status_load_date"), "left")
  .join(sc.alias("sc"), satellite_as_of("sc", "account_hk", "sat_account_custodian_load_date"), "left")
  .join(party.alias("custodian"), F.col("sc.custodian_party_hk") == F.col("custodian.party_hk"), "left")
  .join(party.alias("clearing"), F.col("sc.clearing_member_party_hk") == F.col("clearing.party_hk"), "left")
  .join(party.alias("prime"), F.col("sc.prime_broker_party_hk") == F.col("prime.party_hk"), "left")
  .select(
   F.col("h.account_bk").alias("account_id_bk"),
   F.col("sd.account_type").alias("account_type"),
   # Silver links an account to its owners (link_party_account, role OWNER),
   # and an account can have several. The DDL has room for one holder and no
   # rule says which. The column is written empty until there is one.
   F.lit(None).cast("string").alias("account_holder_party_id_bk"),
   F.col("custodian.party_bk").alias("custodian_party_id_bk"),
   F.col("clearing.party_bk").alias("clearing_member_party_id_bk"),
   F.col("prime.party_bk").alias("prime_broker_party_id_bk"),
   F.col("sd.base_currency").alias("base_currency"),
   F.col("ss.account_status").alias("account_status"),
   F.col("sd.cat_large_trader_flag").alias("cat_large_trader_flag"),
   F.col("h.account_hk").alias("dv2_source_hk"),
  )
  .withColumn(
   "row_hash",
   F.sha2(F.concat_ws("|", *[F.coalesce(F.col(name).cast("string"), F.lit("")) for name in DIM_ACCOUNT_ATTRIBUTES]), 256),
  )
  .withColumn("record_source", F.lit(f"{SILVER_DB}.hub_account"))
 )

# ---------------------------------------------------------------------------
# SCD2 history. apply_changes_from_snapshot writes __START_AT and __END_AT; the
# effective dates, is_current and the surrogate key are set below, when the
# dimension is published. The rules stop the pipeline on a violation.
# ---------------------------------------------------------------------------
dlt.create_streaming_table(
 name="dim_account_scd2",
 comment="Gold SCD2 account dimension: version history as apply_changes_from_snapshot writes it, before the surrogate key",
 table_properties={
  "delta.enableChangeDataFeed": "true",
  "scd_type": "2",
  "subject_area": "gold_dim",
 },
 expect_all_or_fail={
  "account_id_bk_not_null": "account_id_bk IS NOT NULL",
  "row_hash_sha256_len": "length(row_hash) = 64",
 },
)

dlt.apply_changes_from_snapshot(
 target="dim_account_scd2",
 source=snapshot_feed(f"{SILVER_DB}.pit_account", account_snapshot),
 keys=["account_id_bk"],
 stored_as_scd_type=2,
 track_history_column_list=[*DIM_ACCOUNT_ATTRIBUTES, "row_hash", "dv2_source_hk"],
)

# ---------------------------------------------------------------------------
# Surrogate key. It is deterministic: the same business key and
# version start give the same key on every run and after a full refresh, so
# fact rows keep pointing at the version they were loaded against. The key is
# set here, after apply_changes, because __START_AT is fixed for the life of a
# version; a column set before apply_changes is either tracked, and then every
# change record starts a new version, or untracked, and then it is overwritten
# in place. This block is kept identical in the six SCD2 dimension notebooks;
# dlt-pipelines/tests/test_surrogate_keys.py checks that.
# ---------------------------------------------------------------------------
SURROGATE_KEY_SEPARATOR = "\u001f"

def _stable_string(df, name):
 """The column as a string that does not depend on the session time zone."""
 if isinstance(df.schema[name].dataType, TimestampType):
  return F.unix_micros(F.col(name)).cast("string")
 return F.col(name).cast("string")

def with_surrogate_key(df, sk_col, key_cols, version_start_col="__START_AT"):
 """Add sk_col: the 64-bit xxHash of the business key and the version start. NULL if any part is NULL."""
 parts = list(key_cols) + [version_start_col]
 all_present = F.lit(True)
 for name in parts:
  all_present = all_present & F.col(name).isNotNull()
 hashed = F.xxhash64(F.concat_ws(SURROGATE_KEY_SEPARATOR, *[_stable_string(df, n) for n in parts]))
 return df.withColumn(sk_col, F.when(all_present, hashed))

# ---------------------------------------------------------------------------
# Validity. The dimension is kept at the grain of a day, as its DDL declares
# it: effective_start_date and effective_end_date are dates, and a fact finds
# its version with event_date BETWEEN the two. The history keeps a version
# from __START_AT up to, but not including, __END_AT, so:
#  - the version in force on a day is the one in force at the end of that
#    day. Of several versions that start on one day, only the last is
#    published; the others stay in the *_scd2 history table.
#  - effective_end_date is the day before __END_AT, so the windows of two
#    versions of one business key never share a day. A current version ends
#    on 9999-12-31.
#  - a version that was closed on the day it started covers no day and is not
#    published.
# This block is kept identical in the six SCD2 dimension notebooks;
# dlt-pipelines/tests/test_dim_validity.py checks that.
# ---------------------------------------------------------------------------
OPEN_END_DATE = "9999-12-31"

def with_validity(df, key_cols, version_start_col="__START_AT", version_end_col="__END_AT"):
 """One row per business key and start day, with effective_start_date, effective_end_date and is_current."""
 for name in (version_start_col, version_end_col):
  if not isinstance(df.schema[name].dataType, (DateType, TimestampType, StringType)):
   raise TypeError(
    f"{name} is {df.schema[name].dataType.simpleString()}: the version or sequence the history is built on "
    "must be a date, a timestamp or an ISO date string for the dimension to have effective dates"
   )
 start_day = F.to_date(F.col(version_start_col))
 last_of_the_day = Window.partitionBy(*key_cols, start_day).orderBy(F.col(version_start_col).desc())
 end_day = F.when(F.col(version_end_col).isNull(), F.lit(OPEN_END_DATE).cast("date")).otherwise(
  F.date_sub(F.to_date(F.col(version_end_col)), 1))
 return (
  df.withColumn("_rank_in_day", F.row_number().over(last_of_the_day))
  .filter(F.col("_rank_in_day") == 1)
  .drop("_rank_in_day")
  .withColumn("effective_start_date", start_day)
  .withColumn("effective_end_date", end_day)
  .withColumn("is_current", F.col(version_end_col).isNull())
  .filter(F.col("effective_end_date") >= F.col("effective_start_date"))
 )

@dlt.expect_all_or_fail({
 "dim_account_sk_not_null": "dim_account_sk IS NOT NULL",
 "effective_window_valid": "effective_start_date IS NOT NULL AND effective_end_date >= effective_start_date",
 "is_current_not_null": "is_current IS NOT NULL",
})
@dlt.table(
 name="dim_account",
 comment="Gold SCD2 account dimension, with its surrogate key and effective dates",
 table_properties={"scd_type": "2", "subject_area": "gold_dim"},
 partition_cols=["is_current"],
)
def dim_account():
 versions = with_validity(dlt.read("dim_account_scd2"), ["account_id_bk"])
 keyed = with_surrogate_key(versions, "dim_account_sk", ["account_id_bk"])
 # load_date is set here and not in the snapshot, where it would differ every day
 # and rewrite every row of the history.
 keyed = keyed.withColumn("load_date", F.current_timestamp())
 return keyed.select(*[F.col(name).cast(data_type).alias(name) for name, data_type in DIM_ACCOUNT_SCHEMA])
