"""DLT pipeline that loads ref_cat_event_type from primary-sources/cat_im_event_types.csv.

The CSV is the verified extract of CAT Industry Member Tech Specs v4.1.0r15
Tables 15, 60, and 61. Loading via CSV (rather than an inline Python list)
prevents drift between the seed data and the spec.

The validate_event_taxonomy.py guardrail compares the CSV against the table
contents in the spec PDF before each release.

Output columns match the ref_cat_event_type DDL (ddl/expanded-model/
13_reference_tables_delta.sql and its dialect mirrors):

  cat_event_type_code, cat_event_type_name, cat_event_type_description,
  category, lifecycle_stage, phase, effective_start_date, effective_end_date,
  is_active, source_authority, source_version, last_updated_date,
  record_source, load_date

Notes on individual columns:

  - lifecycle_stage is always NULL. The primary-source CSV has no such
    attribute, and reference data is extracted, not authored
    (guardrails/VERIFICATION_PROTOCOL.md, Rule 2).
  - effective_start_date and last_updated_date are the spec's effective date,
    read from guardrails/spec_pins.json so it cannot drift from the pin.
  - The spec section number is not carried here because the DDL has no column
    for it. It is available as dim_event_type.section_number.
  - _created_at and _updated_at are generated columns in the DDL and are not
    produced by this pipeline.

The table holds the pinned spec version only: one current row per event code.
Quality gates are the hard_fail rules for ref_cat_event_type in
ref-data-pipelines/configs/validation_rules.json.
"""
import csv
import json
from datetime import date
from pathlib import Path

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, BooleanType, DateType,
)


CAT_SPEC_VERSION = "v4.1.0r15"
SOURCE_CSV = "primary-sources/cat_im_event_types.csv"
SPEC_PINS = "guardrails/spec_pins.json"
VALIDATION_RULES = "ref-data-pipelines/configs/validation_rules.json"
EXPECTED_ROW_COUNT = 99

TABLE_NAME = "ref_cat_event_type"
SOURCE_AUTHORITY = "FINRA_CAT"
OPEN_END_DATE = date(9999, 12, 31)

# parents[2] is the repo root: ingestion/ -> ref-data-pipelines/ -> root.
REPO_ROOT = Path(__file__).resolve().parents[2]

SCHEMA = StructType([
    StructField("cat_event_type_code",        StringType(),  False),
    StructField("cat_event_type_name",        StringType(),  False),
    StructField("cat_event_type_description", StringType(),  True),
    StructField("category",                   StringType(),  True),
    StructField("lifecycle_stage",            StringType(),  True),
    StructField("phase",                      StringType(),  True),
    StructField("effective_start_date",       DateType(),    False),
    StructField("effective_end_date",         DateType(),    False),
    StructField("is_active",                  BooleanType(), False),
    StructField("source_authority",           StringType(),  False),
    StructField("source_version",             StringType(),  True),
    StructField("last_updated_date",          DateType(),    True),
    StructField("record_source",              StringType(),  False),
])


def _require(path: Path) -> Path:
    if not path.exists():
        raise FileNotFoundError(
            f"Required source file not found: {path}. "
            f"Run guardrails/validate_event_taxonomy.py to verify primary sources are present."
        )
    return path


def _spec_effective_date() -> date:
    """Effective date of the pinned CAT IM spec, from guardrails/spec_pins.json."""
    with _require(REPO_ROOT / SPEC_PINS).open() as f:
        pin = json.load(f)["cat_im_spec"]
    pinned_version = "v" + pin["version"]
    if pinned_version != CAT_SPEC_VERSION:
        raise ValueError(
            f"CAT_SPEC_VERSION is {CAT_SPEC_VERSION} but {SPEC_PINS} pins {pinned_version}. "
            f"Follow ref-data-pipelines/manual-procedures/02_cat_taxonomy_version_upgrade.md."
        )
    return date.fromisoformat(pin["effective_date"])


def _hard_fail_rules() -> dict:
    """Hard-fail expectations for this table, from the shared rule catalog."""
    with _require(REPO_ROOT / VALIDATION_RULES).open() as f:
        return json.load(f)["tables"][TABLE_NAME]["hard_fail"]


def _load_rows():
    effective_date = _spec_effective_date()
    record_source = f"{SOURCE_CSV}@{CAT_SPEC_VERSION}"
    rows = []
    with _require(REPO_ROOT / SOURCE_CSV).open(newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rows.append((
                r["message_type"],          # cat_event_type_code
                r["event_name"],            # cat_event_type_name
                r["description"] or None,   # cat_event_type_description
                r["category"],
                None,                       # lifecycle_stage: not in the primary source
                r["phase"],
                effective_date,             # effective_start_date
                OPEN_END_DATE,              # effective_end_date
                True,                       # is_active
                SOURCE_AUTHORITY,
                CAT_SPEC_VERSION,           # source_version
                effective_date,             # last_updated_date
                record_source,
            ))
    if len(rows) != EXPECTED_ROW_COUNT:
        raise ValueError(
            f"Expected {EXPECTED_ROW_COUNT} CAT event types in {CAT_SPEC_VERSION} spec, got {len(rows)}. "
            f"Update the row count expectation here when a new spec version changes the count."
        )
    codes = [row[0] for row in rows]
    if len(set(codes)) != len(codes):
        raise ValueError(f"Duplicate event codes in {SOURCE_CSV}.")
    return rows


@dlt.expect_all_or_fail({
    "code_not_null": "cat_event_type_code IS NOT NULL",
    "name_not_null": "cat_event_type_name IS NOT NULL",
    "effective_start_not_null": "effective_start_date IS NOT NULL",
    "effective_window_ordered": "effective_end_date >= effective_start_date",
    "source_authority_not_null": "source_authority IS NOT NULL",
    "record_source_not_null": "record_source IS NOT NULL",
    "is_active_not_null": "is_active IS NOT NULL",
    **_hard_fail_rules(),
})
@dlt.table(
    name=TABLE_NAME,
    comment="Reference table of CAT reportable event types. Sourced from "
            "FINRA CAT IM Technical Specifications {} Tables 15, 60, 61.".format(
                CAT_SPEC_VERSION),
    table_properties={
        "quality": "gold",
        "delta.appendOnly": "false",
        "subject_area": "reference",
    },
)
def ref_cat_event_type():
    rows = _load_rows()
    return (
        spark.createDataFrame(rows, schema=SCHEMA)
             .withColumn("load_date", F.current_timestamp())
    )
