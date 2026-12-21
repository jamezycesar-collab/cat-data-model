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

"""SCD2 dim_instrument pipeline. Tracks instrument attributes across time via apply_changes against the instrument satellite."""
import dlt
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DateType, TimestampType

SILVER_DB = spark.conf.get("silver_database", "silver")

@dlt.view(name="v_instrument_cdc")
def v_instrument_cdc():
 hub = spark.table(f"{SILVER_DB}.hub_instrument")
 pit = spark.table(f"{SILVER_DB}.pit_instrument")
 sd = spark.table(f"{SILVER_DB}.sat_instrument_details")
 si = spark.table(f"{SILVER_DB}.sat_instrument_identifiers")
 sc = spark.table(f"{SILVER_DB}.sat_instrument_classification")

 return (
 pit.alias("pit").join(hub.alias("h"), F.col("pit.instrument_hk") == F.col("h.instrument_hk")).join(sd.alias("sd"), F.col("pit.sat_instrument_details_pk") == F.col("sd.sat_instrument_details_pk")).join(si.alias("si"), F.col("pit.sat_instrument_identifiers_pk") == F.col("si.sat_instrument_identifiers_pk"), "left").join(sc.alias("sc"), F.col("pit.sat_instrument_classification_pk") == F.col("sc.sat_instrument_classification_pk"), "left").select(
 F.col("h.instrument_id_bk").alias("instrument_id_bk"),
 F.col("si.isin").alias("isin"),
 F.col("si.cusip").alias("cusip"),
 F.col("si.figi").alias("figi"),
 F.col("sd.symbol").alias("symbol"),
 F.coalesce(F.col("si.isin"), F.col("si.cusip"), F.col("si.figi")).alias("security_id"),
 F.when(F.col("si.isin").isNotNull(), F.lit("ISIN")).when(F.col("si.cusip").isNotNull(), F.lit("CUSIP")).when(F.col("si.figi").isNotNull(), F.lit("FIGI")).otherwise(F.lit(None)).alias("security_id_source"),
 F.col("sc.asset_class").alias("asset_class"),
 F.col("sc.cfi_code").alias("cfi_code"),
 F.col("sd.issuer_party_id").alias("issuer_party_id"),
 F.col("sd.currency_code").alias("currency_code"),
 F.col("sd.primary_listing_mic").alias("primary_listing_mic"),
 F.col("pit.cdc_operation").alias("cdc_operation"),
 F.col("pit.cdc_sequence").alias("cdc_sequence"),
 F.col("h.instrument_hk").alias("dv2_source_hk"),
).withColumn(
 "row_hash",
 F.sha2(
 F.concat_ws(
 "|",
 F.coalesce(F.col("isin"), F.lit("")),
 F.coalesce(F.col("cusip"), F.lit("")),
 F.coalesce(F.col("figi"), F.lit("")),
 F.coalesce(F.col("symbol"), F.lit("")),
 F.coalesce(F.col("asset_class"), F.lit("")),
 F.coalesce(F.col("cfi_code"), F.lit("")),
 F.coalesce(F.col("issuer_party_id"), F.lit("")),
 F.coalesce(F.col("currency_code"), F.lit("")),
 F.coalesce(F.col("primary_listing_mic"),F.lit("")),
),
 256,
),
).withColumn("record_source", F.lit(f"{SILVER_DB}.hub_instrument")).withColumn("load_date", F.current_timestamp())
)

dlt.create_streaming_table(
 name="dim_instrument_scd2",
 comment="Gold SCD2 instrument dimension: version history as apply_changes writes it, before the surrogate key",
 table_properties={
 "delta.enableChangeDataFeed": "true",
 "scd_type": "2",
 "subject_area": "gold_dim",
 },
)

@dlt.expect_all_or_fail(
 {
 "instrument_id_bk_not_null": "instrument_id_bk IS NOT NULL",
 "row_hash_sha256_len": "length(row_hash) = 64",
 "security_id_source_enum":
 "security_id_source IS NULL OR security_id_source IN ('ISIN','CUSIP','FIGI')",
 }
)
@dlt.view(name="v_instrument_cdc_validated")
def v_instrument_cdc_validated():
 return dlt.read_stream("v_instrument_cdc")

dlt.apply_changes(
 target="dim_instrument_scd2",
 source="v_instrument_cdc_validated",
 keys=["instrument_id_bk"],
 sequence_by=F.col("cdc_sequence"),
 stored_as_scd_type=2,
 track_history_column_list=[
 "isin", "cusip", "figi", "symbol", "security_id", "security_id_source",
 "asset_class", "cfi_code", "issuer_party_id", "currency_code",
 "primary_listing_mic", "row_hash", "dv2_source_hk",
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
 "dim_instrument_sk_not_null": "dim_instrument_sk IS NOT NULL",
 "effective_window_valid": "effective_start_date IS NOT NULL AND effective_end_date >= effective_start_date",
 "is_current_not_null": "is_current IS NOT NULL",
})
@dlt.table(
 name="dim_instrument",
 comment="Gold SCD2 instrument dimension, with its surrogate key and effective dates",
 table_properties={"scd_type": "2", "subject_area": "gold_dim"},
 partition_cols=["is_current"],
)
def dim_instrument():
 versions = with_validity(dlt.read("dim_instrument_scd2"), ["instrument_id_bk"])
 return with_surrogate_key(versions, "dim_instrument_sk", ["instrument_id_bk"]).drop("__START_AT", "__END_AT")
