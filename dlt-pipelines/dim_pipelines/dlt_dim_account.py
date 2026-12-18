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

"""SCD2 dim_account pipeline. Account attributes (CAIS, customer type, AP) via apply_changes."""
import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

SILVER_DB = spark.conf.get("silver_database", "silver")

@dlt.view(name="v_account_cdc")
def v_account_cdc():
 hub = spark.table(f"{SILVER_DB}.hub_account")
 pit = spark.table(f"{SILVER_DB}.pit_account")
 sd = spark.table(f"{SILVER_DB}.sat_account_details")
 sc = spark.table(f"{SILVER_DB}.sat_account_custodian")

 return (
 pit.alias("pit").join(hub.alias("h"), F.col("pit.account_hk") == F.col("h.account_hk")).join(sd.alias("sd"), F.col("pit.sat_account_details_pk") == F.col("sd.sat_account_details_pk")).join(sc.alias("sc"), F.col("pit.sat_account_custodian_pk") == F.col("sc.sat_account_custodian_pk"), "left").select(
 F.col("h.account_id_bk").alias("account_id_bk"),
 F.col("sd.account_type").alias("account_type"),
 F.col("sd.account_status").alias("account_status"),
 F.col("sc.custodian_id").alias("custodian_id"),
 F.col("sc.clearing_member_id").alias("clearing_member_id"),
 F.col("sd.cat_large_trader_flag").alias("cat_large_trader_flag"),
 F.col("pit.load_date_effective").alias("effective_start_date"),
 F.col("pit.cdc_operation").alias("cdc_operation"),
 F.col("pit.cdc_sequence").alias("cdc_sequence"),
 F.col("h.account_hk").alias("dv2_source_hk"),
).withColumn(
 "row_hash",
 F.sha2(
 F.concat_ws("|",
 F.coalesce(F.col("account_type"), F.lit("")),
 F.coalesce(F.col("account_status"), F.lit("")),
 F.coalesce(F.col("custodian_id"), F.lit("")),
 F.coalesce(F.col("clearing_member_id"), F.lit("")),
 F.coalesce(F.col("cat_large_trader_flag").cast("string"), F.lit("")),
),
 256,
),
).withColumn("record_source", F.lit(f"{SILVER_DB}.hub_account")).withColumn("load_date", F.current_timestamp())
)

dlt.create_streaming_table(
 name="dim_account_scd2",
 comment="Gold SCD2 account dimension: version history as apply_changes writes it, before the surrogate key",
 table_properties={
 "delta.enableChangeDataFeed": "true",
 "scd_type": "2",
 "subject_area": "gold_dim",
 },
 partition_cols=["is_current"],
)

@dlt.expect_all_or_fail(
 {
 "account_id_bk_not_null": "account_id_bk IS NOT NULL",
 "row_hash_sha256_len": "length(row_hash) = 64",
 }
)
@dlt.view(name="v_account_cdc_validated")
def v_account_cdc_validated():
 return dlt.read_stream("v_account_cdc")

dlt.apply_changes(
 target="dim_account_scd2",
 source="v_account_cdc_validated",
 keys=["account_id_bk"],
 sequence_by=F.col("cdc_sequence"),
 stored_as_scd_type=2,
 track_history_column_list=[
 "account_type", "account_status", "custodian_id", "clearing_member_id",
 "cat_large_trader_flag", "row_hash", "dv2_source_hk",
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

@dlt.expect_all_or_fail({"dim_account_sk_not_null": "dim_account_sk IS NOT NULL"})
@dlt.table(
 name="dim_account",
 comment="Gold SCD2 account dimension, with its surrogate key",
 table_properties={"scd_type": "2", "subject_area": "gold_dim"},
)
def dim_account():
 return with_surrogate_key(dlt.read("dim_account_scd2"), "dim_account_sk", ["account_id_bk"])
