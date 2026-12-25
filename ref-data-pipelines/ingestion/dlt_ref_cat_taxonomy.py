"""DLT pipeline that loads ref_cat_event_type from primary-sources/cat_im_event_types.csv.

The CSV is the verified extract of CAT Industry Member Tech Specs v4.2.0r4
Tables 15, 60, and 61. Loading via CSV (rather than an inline Python list)
prevents drift between the seed data and the spec.

The validate_event_taxonomy.py guardrail compares the CSV against the table
contents in the spec PDF before each release.

Two datasets are defined:

  ref_cat_event_type_history
      SCD type 2 history, one row per event code per version of its
      attributes. Each pinned spec version is one snapshot, applied with
      dlt.apply_changes_from_snapshot. The snapshot version is the spec's
      effective date (ISO string), so DLT's __START_AT / __END_AT columns
      hold effective dates. A code dropped by a later spec is closed, not
      deleted.

  ref_cat_event_type
      The published table. Same rows, with the columns of the
      ref_cat_event_type DDL (ddl/expanded-model/13_reference_tables_delta.sql
      and its dialect mirrors):

        cat_event_type_code, cat_event_type_name, cat_event_type_description,
        category, lifecycle_stage, phase, effective_start_date,
        effective_end_date, is_active, source_authority, source_version,
        last_updated_date, record_source, load_date

Notes on individual columns:

  - effective_start_date is the effective date of the spec version that
    introduced the row. effective_end_date is the day before the effective
    date of the spec version that changed or dropped it, or 9999-12-31 for
    the current row, so `trade_date BETWEEN effective_start_date AND
    effective_end_date` selects exactly one row per code.
  - source_version, last_updated_date and record_source are not tracked for
    history. They keep the spec version that introduced the row, so a new
    spec that leaves an event unchanged does not open a new row for it.
  - lifecycle_stage is always NULL. The primary-source CSV has no such
    attribute, and reference data is extracted, not authored
    (guardrails/VERIFICATION_PROTOCOL.md, Rule 2).
  - The spec section number is not carried here because the DDL has no column
    for it. It is available as dim_event_type.section_number.
  - _created_at and _updated_at are generated columns in the DDL and are not
    produced by this pipeline.

Quality gates are the hard_fail rules for ref_cat_event_type in
ref-data-pipelines/configs/validation_rules.json plus the common not-null
rules. DLT does not support expectations on an apply-changes target, so each
snapshot is checked in Python before it is handed to DLT and a violation stops
the update before any history is written. The published table carries only the
not-null and date-window rules as expectations: the category and phase lists
describe the current spec, and closed rows from an earlier spec may
legitimately hold values that are no longer listed.

A full refresh of the pipeline rebuilds history from the pinned spec alone and
loses earlier versions, because the repository holds only the current spec's
CSV. Do not full-refresh ref_cat_event_type_history after a spec upgrade.
"""
import csv
import json
from datetime import date
from pathlib import Path

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DateType


CAT_SPEC_VERSION = "v4.2.0r4"
SOURCE_CSV = "primary-sources/cat_im_event_types.csv"
SPEC_PINS = "guardrails/spec_pins.json"
VALIDATION_RULES = "ref-data-pipelines/configs/validation_rules.json"
# The event list holds the 88 events the pinned version defines and the 11 it retired, which stay
# for the records reported before they were retired. This table has no column for the date an event
# is retired from; dim_event_type does (retired_from).
EXPECTED_ROW_COUNT = 99

TABLE_NAME = "ref_cat_event_type"
HISTORY_TABLE_NAME = "ref_cat_event_type_history"
KEY_COLUMN = "cat_event_type_code"
SOURCE_AUTHORITY = "FINRA_CAT"
OPEN_END_DATE = "9999-12-31"

# Columns that describe where a row came from. Excluded from history tracking
# so that an unchanged event keeps its original row across spec versions.
PROVENANCE_COLUMNS = ["source_version", "last_updated_date", "record_source"]

# parents[2] is the repo root: ingestion/ -> ref-data-pipelines/ -> root.
REPO_ROOT = Path(__file__).resolve().parents[2]

SNAPSHOT_SCHEMA = StructType([
    StructField("cat_event_type_code",        StringType(), False),
    StructField("cat_event_type_name",        StringType(), False),
    StructField("cat_event_type_description", StringType(), True),
    StructField("category",                   StringType(), True),
    StructField("lifecycle_stage",            StringType(), True),
    StructField("phase",                      StringType(), True),
    StructField("source_authority",           StringType(), False),
    StructField("source_version",             StringType(), True),
    StructField("last_updated_date",          DateType(),   True),
    StructField("record_source",              StringType(), False),
])

# Rules every ref table shares, written out for this table's columns.
COMMON_RULES = {
    "code_not_null": "cat_event_type_code IS NOT NULL",
    "name_not_null": "cat_event_type_name IS NOT NULL",
    "source_authority_not_null": "source_authority IS NOT NULL",
    "record_source_not_null": "record_source IS NOT NULL",
}

# Rules that only make sense once the effective-date columns exist.
PUBLISHED_RULES = {
    "effective_start_not_null": "effective_start_date IS NOT NULL",
    "effective_window_ordered": "effective_end_date >= effective_start_date",
    "is_active_not_null": "is_active IS NOT NULL",
}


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


SNAPSHOT_RULES = {**COMMON_RULES, **_hard_fail_rules()}


def _load_rows(effective_date: date):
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
                SOURCE_AUTHORITY,
                CAT_SPEC_VERSION,           # source_version
                effective_date,             # last_updated_date
                record_source,
            ))
    if len(rows) != EXPECTED_ROW_COUNT:
        raise ValueError(
            f"Expected {EXPECTED_ROW_COUNT} CAT event types in the event list for {CAT_SPEC_VERSION}, got {len(rows)}. "
            f"Update the row count expectation here when a new spec version changes the count."
        )
    codes = [row[0] for row in rows]
    if len(set(codes)) != len(codes):
        raise ValueError(f"Duplicate event codes in {SOURCE_CSV}.")
    return rows


def _check_snapshot(df, rules: dict) -> None:
    """Raise if any row breaks a rule. A rule that evaluates to NULL counts as broken."""
    broken = {}
    for name, rule in rules.items():
        count = df.filter(f"NOT coalesce(({rule}), false)").count()
        if count:
            broken[name] = count
    if broken:
        raise ValueError(
            f"{TABLE_NAME} snapshot for {CAT_SPEC_VERSION} breaks quality rules "
            f"(rule: rows): {broken}. No history was written."
        )


def next_snapshot_and_version(latest_snapshot_version):
    """Hand DLT the pinned spec as one snapshot, versioned by its effective date.

    DLT calls this repeatedly, passing the version it last processed (None on
    the first run), until it returns None. The pinned spec is offered once: it
    is returned only if its effective date is later than the last one
    processed. ISO date strings sort in date order.
    """
    effective_date = _spec_effective_date()
    version = effective_date.isoformat()
    if latest_snapshot_version is not None and str(latest_snapshot_version) >= version:
        return None
    snapshot = spark.createDataFrame(_load_rows(effective_date), schema=SNAPSHOT_SCHEMA)
    _check_snapshot(snapshot, SNAPSHOT_RULES)
    return snapshot, version


def to_published(history):
    """Map the SCD2 history table to the columns of the ref_cat_event_type DDL."""
    start = F.to_date(F.col("__START_AT"))
    end = F.to_date(F.col("__END_AT"))
    return history.select(
        "cat_event_type_code",
        "cat_event_type_name",
        "cat_event_type_description",
        "category",
        "lifecycle_stage",
        "phase",
        start.alias("effective_start_date"),
        F.coalesce(F.date_sub(end, 1), F.to_date(F.lit(OPEN_END_DATE))).alias("effective_end_date"),
        F.col("__END_AT").isNull().alias("is_active"),
        "source_authority",
        "source_version",
        "last_updated_date",
        "record_source",
        F.current_timestamp().alias("load_date"),
    )


dlt.create_streaming_table(
    name=HISTORY_TABLE_NAME,
    comment="SCD type 2 history of CAT reportable event types, one snapshot per "
            "pinned FINRA CAT IM Technical Specifications version.",
    table_properties={
        "quality": "gold",
        "subject_area": "reference",
        "scd_type": "2",
    },
)

dlt.apply_changes_from_snapshot(
    target=HISTORY_TABLE_NAME,
    source=next_snapshot_and_version,
    keys=[KEY_COLUMN],
    stored_as_scd_type=2,
    track_history_except_column_list=PROVENANCE_COLUMNS,
)


@dlt.expect_all_or_fail({**COMMON_RULES, **PUBLISHED_RULES})
@dlt.table(
    name=TABLE_NAME,
    comment="Reference table of CAT reportable event types, with history across "
            "spec versions. Current rows are sourced from FINRA CAT IM Technical "
            "Specifications {} Tables 15, 60, 61.".format(CAT_SPEC_VERSION),
    table_properties={
        "quality": "gold",
        "delta.appendOnly": "false",
        "subject_area": "reference",
        "scd_type": "2",
    },
)
def ref_cat_event_type():
    return to_published(dlt.read(HISTORY_TABLE_NAME))
