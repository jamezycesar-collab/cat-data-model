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

"""SCD2 dim_party pipeline. Reads the daily Silver snapshot of the party hub and its satellites and keeps SCD2 history with apply_changes_from_snapshot."""
import dlt
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DateType, StringType, TimestampType

SILVER_DB = spark.conf.get("silver_database", "silver")

# The dimension's columns, in the order and with the types ddl/gold/01_dim_tables.sql
# declares. dlt-pipelines/tests/test_dim_columns.py fails if the two differ.
DIM_PARTY_SCHEMA = [
 ("dim_party_sk", "BIGINT"),
 ("party_id_bk", "STRING"),
 ("lei", "STRING"),
 ("cat_imid", "STRING"),
 ("crd", "STRING"),
 ("fdid", "STRING"),
 ("party_type", "STRING"),
 ("party_status", "STRING"),
 ("legal_form", "STRING"),
 ("incorporation_country", "STRING"),
 ("domicile_country", "STRING"),
 ("tax_residency", "STRING"),
 ("ultimate_parent_party_id", "STRING"),
 ("g_sib_flag", "BOOLEAN"),
 ("pep_flag", "BOOLEAN"),
 ("mifid_ii_category", "STRING"),
 ("effective_start_date", "DATE"),
 ("effective_end_date", "DATE"),
 ("is_current", "BOOLEAN"),
 ("row_hash", "STRING"),
 ("dv2_source_hk", "STRING"),
 ("load_date", "TIMESTAMP"),
 ("record_source", "STRING"),
]
# What a version is made of: every column between the business key and the effective dates.
DIM_PARTY_ATTRIBUTES = [name for name, _ in DIM_PARTY_SCHEMA[2:DIM_PARTY_SCHEMA.index(("effective_start_date", "DATE"))]]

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

def party_snapshot(snapshot_date):
 """dim_party's rows as Silver had them on one snapshot day: one row per party."""
 pit = spark.table(f"{SILVER_DB}.pit_party").filter(F.col("snapshot_date") == F.lit(snapshot_date))
 hub = spark.table(f"{SILVER_DB}.hub_party")
 sd = spark.table(f"{SILVER_DB}.sat_party_details")
 sc = spark.table(f"{SILVER_DB}.sat_party_classification")
 si = spark.table(f"{SILVER_DB}.sat_party_cat_ids")
 sr = spark.table(f"{SILVER_DB}.sat_party_regulatory")
 # The ultimate parent comes from the party hierarchy: the link whose control
 # satellite row in force on the snapshot day carries ultimate_parent_flag.
 # The rule for "in force" is the one the point-in-time tables are built with.
 as_of = F.lit(snapshot_date).cast("timestamp")
 control = spark.table(f"{SILVER_DB}.sat_link_party_hierarchy_control").filter(
  F.col("ultimate_parent_flag") & (F.col("load_date") <= as_of) & (F.col("load_end_date").isNull() | (F.col("load_end_date") > as_of)))
 ultimate_parent = (
  spark.table(f"{SILVER_DB}.link_party_hierarchy").alias("l")
  .join(control.alias("c"), F.col("l.link_hk") == F.col("c.link_hk"))
  .join(hub.alias("p"), F.col("l.parent_party_hk") == F.col("p.party_hk"))
  .groupBy(F.col("l.child_party_hk").alias("child_party_hk"))
  .agg(F.max(F.col("p.party_bk")).alias("ultimate_parent_party_id"))
 )

 return (
  pit.alias("pit")
  .join(hub.alias("h"), F.col("pit.party_hk") == F.col("h.party_hk"))
  .join(sd.alias("sd"), satellite_as_of("sd", "party_hk", "sat_party_details_load_date"), "left")
  .join(sc.alias("sc"), satellite_as_of("sc", "party_hk", "sat_party_classification_load_date"), "left")
  .join(si.alias("si"), satellite_as_of("si", "party_hk", "sat_party_cat_ids_load_date"), "left")
  .join(sr.alias("sr"), satellite_as_of("sr", "party_hk", "sat_party_regulatory_load_date"), "left")
  .join(ultimate_parent.alias("up"), F.col("pit.party_hk") == F.col("up.child_party_hk"), "left")
  .select(
   F.col("h.party_bk").alias("party_id_bk"),
   F.col("sd.lei").alias("lei"),
   # A firm can report under several CAT IMIDs (CAT IM 2.4.1), so the IMID is not
   # an attribute of the party: dim_cat_reporter holds one row per IMID and
   # names its party. This column is written empty. It leaves the DDL when the
   # three core event facts carry the reporter themselves.
   F.lit(None).cast("string").alias("cat_imid"),
   F.col("si.crd").alias("crd"),
   F.col("si.fdid").alias("fdid"),
   F.col("sd.party_type").alias("party_type"),
   F.col("sd.party_status").alias("party_status"),
   F.col("sd.legal_form").alias("legal_form"),
   F.col("sd.jurisdiction_country").alias("incorporation_country"),
   F.col("sd.domicile_country").alias("domicile_country"),
   F.col("sc.tax_jurisdiction").alias("tax_residency"),
   F.col("up.ultimate_parent_party_id").alias("ultimate_parent_party_id"),
   F.col("sr.g_sib_flag").alias("g_sib_flag"),
   F.col("sc.pep_flag").alias("pep_flag"),
   F.col("sd.mifid_ii_category").alias("mifid_ii_category"),
   F.col("h.party_hk").alias("dv2_source_hk"),
  )
  .withColumn(
   "row_hash",
   F.sha2(F.concat_ws("|", *[F.coalesce(F.col(name).cast("string"), F.lit("")) for name in DIM_PARTY_ATTRIBUTES]), 256),
  )
  .withColumn("record_source", F.lit(f"{SILVER_DB}.hub_party"))
 )

# ---------------------------------------------------------------------------
# SCD2 history. apply_changes_from_snapshot writes __START_AT and __END_AT; the
# effective dates, is_current and the surrogate key are set below, when the
# dimension is published. The rules stop the pipeline on a violation.
# ---------------------------------------------------------------------------
dlt.create_streaming_table(
 name="dim_party_scd2",
 comment="Gold SCD2 party dimension: version history as apply_changes_from_snapshot writes it, before the surrogate key",
 table_properties={
  "delta.enableChangeDataFeed": "true",
  "scd_type": "2",
  "subject_area": "gold_dim",
 },
 expect_all_or_fail={
  "party_id_bk_not_null": "party_id_bk IS NOT NULL",
  "party_type_not_null": "party_type IS NOT NULL",
  "row_hash_sha256_len": "length(row_hash) = 64",
 },
)

dlt.apply_changes_from_snapshot(
 target="dim_party_scd2",
 source=snapshot_feed(f"{SILVER_DB}.pit_party", party_snapshot),
 keys=["party_id_bk"],
 stored_as_scd_type=2,
 track_history_column_list=[*DIM_PARTY_ATTRIBUTES, "row_hash", "dv2_source_hk"],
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
 "dim_party_sk_not_null": "dim_party_sk IS NOT NULL",
 "effective_window_valid": "effective_start_date IS NOT NULL AND effective_end_date >= effective_start_date",
 "is_current_not_null": "is_current IS NOT NULL",
})
@dlt.table(
 name="dim_party",
 comment="Gold SCD2 party dimension, with its surrogate key and effective dates",
 table_properties={"scd_type": "2", "subject_area": "gold_dim"},
 partition_cols=["is_current"],
)
def dim_party():
 versions = with_validity(dlt.read("dim_party_scd2"), ["party_id_bk"])
 keyed = with_surrogate_key(versions, "dim_party_sk", ["party_id_bk"])
 # load_date is set here and not in the snapshot, where it would differ every day
 # and rewrite every row of the history.
 keyed = keyed.withColumn("load_date", F.current_timestamp())
 return keyed.select(*[F.col(name).cast(data_type).alias(name) for name, data_type in DIM_PARTY_SCHEMA])
