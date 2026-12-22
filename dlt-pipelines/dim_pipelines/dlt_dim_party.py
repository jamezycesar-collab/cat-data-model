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

"""SCD2 dim_party pipeline. Reads the party hub and satellites, applies SCD2 via apply_changes, enforces the expected set of natural-key columns."""
import dlt
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DateType, TimestampType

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
# Step 1 - curate view of current & versioned party details from Silver
# ---------------------------------------------------------------------------
@dlt.view(
 name="v_party_cdc",
 comment="Curated Silver view producing SCD2-ready CDC stream for dim_party",
)
def v_party_cdc():
 hub = spark.table(f"{SILVER_DB}.hub_party")
 pit = spark.table(f"{SILVER_DB}.pit_party")
 sd = spark.table(f"{SILVER_DB}.sat_party_details")
 sc = spark.table(f"{SILVER_DB}.sat_party_cat_ids")
 sr = spark.table(f"{SILVER_DB}.sat_party_regulatory")

 return (
 pit.alias("pit").join(hub.alias("h"), F.col("pit.party_hk") == F.col("h.party_hk")).join(sd.alias("sd"),
 F.col("pit.sat_party_details_pk") == F.col("sd.sat_party_details_pk")).join(sc.alias("sc"),
 F.col("pit.sat_party_cat_ids_pk") == F.col("sc.sat_party_cat_ids_pk"),
 "left").join(sr.alias("sr"),
 F.col("pit.sat_party_regulatory_pk") == F.col("sr.sat_party_regulatory_pk"),
 "left").select(
 F.col("h.party_id_bk").alias("party_id_bk"),
 F.col("sd.lei").alias("lei"),
 F.col("sc.cat_imid").alias("cat_imid"),
 F.col("sc.crd").alias("crd"),
 F.col("sc.fdid").alias("fdid"),
 F.col("sd.party_type").alias("party_type"),
 F.col("sd.party_status").alias("party_status"),
 F.col("sd.legal_form").alias("legal_form"),
 F.col("sd.incorporation_country").alias("incorporation_country"),
 F.col("sd.domicile_country").alias("domicile_country"),
 F.col("sd.tax_residency").alias("tax_residency"),
 F.col("sr.ultimate_parent_party_id").alias("ultimate_parent_party_id"),
 F.col("sr.g_sib_flag").alias("g_sib_flag"),
 F.col("sd.pep_flag").alias("pep_flag"),
 F.col("sd.mifid_ii_category").alias("mifid_ii_category"),
 F.col("pit.cdc_operation").alias("cdc_operation"),
 F.col("pit.cdc_sequence").alias("cdc_sequence"),
 F.col("h.party_hk").alias("dv2_source_hk"),
).withColumn(
 "row_hash",
 F.sha2(
 F.concat_ws(
 "|",
 F.coalesce(F.col("lei"), F.lit("")),
 F.coalesce(F.col("cat_imid"), F.lit("")),
 F.coalesce(F.col("crd"), F.lit("")),
 F.coalesce(F.col("fdid"), F.lit("")),
 F.col("party_type"),
 F.coalesce(F.col("party_status"), F.lit("")),
 F.coalesce(F.col("legal_form"), F.lit("")),
 F.coalesce(F.col("incorporation_country"),F.lit("")),
 F.coalesce(F.col("domicile_country"), F.lit("")),
 F.coalesce(F.col("tax_residency"), F.lit("")),
 F.coalesce(F.col("ultimate_parent_party_id"), F.lit("")),
 F.coalesce(F.col("g_sib_flag").cast("string"), F.lit("")),
 F.coalesce(F.col("pep_flag").cast("string"), F.lit("")),
 F.coalesce(F.col("mifid_ii_category"), F.lit("")),
),
 256,
),
).withColumn("record_source", F.lit(f"{SILVER_DB}.hub_party")).withColumn("load_date", F.current_timestamp())
)

# ---------------------------------------------------------------------------
# Step 2 - SCD2 history (DLT apply_changes writes __START_AT and __END_AT; the
# effective dates and is_current are set below, when the dimension is published)
# ---------------------------------------------------------------------------
dlt.create_streaming_table(
 name="dim_party_scd2",
 comment="Gold SCD2 party dimension: version history as apply_changes writes it, before the surrogate key",
 table_properties={
 "delta.enableChangeDataFeed": "true",
 "scd_type": "2",
 "subject_area": "gold_dim",
 },
)

# Hard-fail expectations (block pipeline on violation)
@dlt.expect_all_or_fail(
 {
 "party_id_bk_not_null": "party_id_bk IS NOT NULL",
 "party_type_not_null": "party_type IS NOT NULL",
 "row_hash_sha256_len": "length(row_hash) = 64",
 }
)
@dlt.view(name="v_party_cdc_validated", comment="Hard-fail DQ gate upstream of apply_changes")
def v_party_cdc_validated():
 return dlt.read_stream("v_party_cdc")

dlt.apply_changes(
 target="dim_party_scd2",
 source="v_party_cdc_validated",
 keys=["party_id_bk"],
 sequence_by=F.col("cdc_sequence"),
 stored_as_scd_type=2,
 track_history_column_list=[
 "lei", "cat_imid", "crd", "fdid", "party_type", "party_status",
 "legal_form", "incorporation_country", "domicile_country", "tax_residency",
 "ultimate_parent_party_id", "g_sib_flag", "pep_flag", "mifid_ii_category",
 "row_hash", "dv2_source_hk",
 ],
 apply_as_deletes=F.expr("cdc_operation = 'DELETE'"),
 except_column_list=["cdc_operation", "cdc_sequence"],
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
# its version with event_date BETWEEN the two. apply_changes keeps a version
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
  if not isinstance(df.schema[name].dataType, (DateType, TimestampType)):
   raise TypeError(
    f"{name} is {df.schema[name].dataType.simpleString()}: the sequence apply_changes is given "
    "must be a date or a timestamp for the dimension to have effective dates"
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
 return keyed.select(*[F.col(name).cast(data_type).alias(name) for name, data_type in DIM_PARTY_SCHEMA])
