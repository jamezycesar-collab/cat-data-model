#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""FINRA CAT submission generator.

Reads from the Gold fact tables, maps to CAT JSON fields per the
ddl/gold/06_cat_field_mapping.csv mapping, BZip2-compresses, and
SFTPs to the CAT Plan Processor by 08:00 ET on the next Trading Day.

Source of truth: FINRA CAT IM Tech Specs v4.1.0r15 (Sections 6 and 7
cover submission format and feedback). The CSV mapping is the bridge
between our Gold columns and the spec field names; do not hand-edit
columns not present in the CSV.

Usage:
  python3 07_submission_generator.py \\
      --submitter-id <ID> \\
      --reporter-crd <IMID> \\
      --source <equity_order_events|equity_allocation_events|multileg_order_events|cais_submission> \\
      --event-date YYYY-MM-DD \\
      --output-dir /path/to/out

--source names the Gold table the records come from. It is not the File Kind:
every Industry Member file is of File Kind 'OrderEvents', whatever its events.

This module exposes top-level functions intended to run in a Databricks
Job context where `spark` is provided. For local CLI use, see the
`__main__` block.
"""
from __future__ import annotations

import argparse
import bz2
import csv
import hashlib
import json
import logging
import sys
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Iterator
from zoneinfo import ZoneInfo


# ---- Constants per CAT IM Tech Specs v4.1.0r15 -----------------------------

CAT_SPEC_VERSION = "4.1.0r15"

# File Kind. Section 6.1.1, Table 143 (PDF p.359): "File Kind Alphanumeric (20)
# Set to 'OrderEvents'. Case sensitive." Section 6.1 on the Schema Version (PDF
# p.364): "The events within this Technical Specifications are assigned to File
# Kind 'OrderEvents'." So every Industry Member file is an OrderEvents file:
# orders, quotes, trades, fulfillments and allocations, equity, option and
# multi-leg alike. There is no OptionEvents, QuoteEvents or Allocations kind.
# CAIS files are named by the CAIS specification, which this constant does not
# cover.
CAT_IM_FILE_KIND = "OrderEvents"
CAIS_FILE_KIND = "CAIS"

# Section 6.1.1 file naming format (Table 143):
#   <CAT Submitter ID>_<CAT Reporter IMID>_<File Generation Date>_[<Group>_]<File Kind>_<File Number>
#   .<Format Extension>.<Compression Extension>
# for example SUBID_MYID_20170101_FileGroup1_OrderEvents_000123.csv.bz2. The
# Group is optional, and the File Number is "6-digits long, left-padded with
# zeros".
FILE_NAME_TEMPLATE = "{submitter_id}_{reporter_crd}_{gen_date}_{group}{file_kind}_{file_no:06d}.json"
# A CAIS file keeps the name this module gave it before the File Kind was put
# in Industry Member names. It has not been checked against the CAIS
# specification.
CAIS_FILE_NAME_TEMPLATE = "{submitter_id}_{reporter_crd}_{gen_date}_{group}_{file_no:04d}.json"

# Section 6.4.1 (PDF pp.369-370): "All Reportable Events for a Trading Day are
# required to be reported to CAT by 8:00 AM ET on the next Trading Day." An
# earlier time at which the job starts is a schedule, not this deadline.
# Allocations fall under the same rule; the specification names no other time
# for them, and gives 8AM on the next CAT Trading Day for an Amended Allocation
# (PDF p.191).
# CAIS Tech Specs v2.2.0r4, Section 5.4.1 (PDF p.99): customer and account data
# is due "by 8:00 a.m. Eastern Time on the CAT Trading Day following the day
# such information was received by the Industry Member". That day is counted
# from receipt of the information, not from a trade date.
SUBMISSION_DEADLINES_BY_FILE_TYPE = {
    CAT_IM_FILE_KIND: "08:00",
    CAIS_FILE_KIND: "08:00",
}

VALID_FILE_TYPES = set(SUBMISSION_DEADLINES_BY_FILE_TYPE.keys())

# Where the records of a file come from: the Gold table, and the File Kind of
# the file they go in. Three Industry Member sources share one File Kind, so
# the source, not the File Kind, says which table is read and which rows of
# the field mapping apply.
# The equity quote, trade and fulfillment facts, the option facts and the
# multi-leg quote fact have no entry: this module has never read them.
SOURCES = {
    "equity_order_events":      ("fact_equity_order_events", CAT_IM_FILE_KIND),
    "equity_allocation_events": ("fact_equity_allocation_events", CAT_IM_FILE_KIND),
    "multileg_order_events":    ("fact_multileg_order_events", CAT_IM_FILE_KIND),
    "cais_submission":          ("fact_cais_submission", CAIS_FILE_KIND),
}
GOLD_SCHEMA = "gold"


def source_table(source: str) -> str:
    """Gold table of a source, without its schema, as the field mapping names it."""
    if source not in SOURCES:
        raise SubmissionError(f"Unknown source {source!r}; expected one of {sorted(SOURCES)}")
    return SOURCES[source][0]


def source_file_kind(source: str) -> str:
    """File Kind of the file a source's records go in."""
    source_table(source)
    return SOURCES[source][1]

# Timestamps. CAT IM Tech Specs v4.1.0r15, Section 2.5, data type Timestamp
# (PDF p.54): "Timestamps formatted as a STRING have a maximum length of 25 and
# are formatted as 'YYYYMMDD HHMMSS.CCCNNNNNN' with the Date and Time portions,
# separated by a space ... or the letter T ... All timestamps submitted in
# STRING format must be in Eastern Time (ET)." CAIS Tech Specs v2.2.0r4 has the
# same STRING form, also in Eastern Time (PDF p.36).
#
# This module writes the STRING form in full: the letter T, and all nine
# fractional digits, 25 characters. The specification's examples also show
# three digits and none; whether six would be accepted is not stated, so nine
# are always written.
#
# The last three digits are always 000. A Gold TIMESTAMP holds microseconds,
# so anything finer was lost before it reached this module.
#
# The CAT IM specification also allows an unsigned NUMBER of nanoseconds since
# 1970 in UTC. It is not used here.
CAT_TIME_ZONE = "America/New_York"
# Spark's date_format pattern for the first 22 characters; "000" is appended.
SPARK_TIMESTAMP_PATTERN = "yyyyMMdd'T'HHmmss.SSSSSS"
NANOSECOND_PADDING = "000"

logger = logging.getLogger(__name__)


# ---- Exceptions ------------------------------------------------------------


class SubmissionError(Exception):
    """Raised when a submission cannot be produced safely."""


class FieldMappingError(SubmissionError):
    """Raised when the field-mapping CSV is missing or malformed."""


# ---- Field mapping --------------------------------------------------------


@dataclass(frozen=True)
class FieldMapping:
    gold_table: str
    gold_column: str
    cat_json_field: str
    cat_submission_file_type: str
    cat_event_codes: tuple[str, ...]
    data_type: str
    required: bool
    max_length: int | None
    description: str


def load_field_mappings(csv_path: Path) -> list[FieldMapping]:
    """Read the Gold-to-CAT field mapping CSV."""
    if not csv_path.exists():
        raise FieldMappingError(f"Field mapping CSV not found: {csv_path}")
    out: list[FieldMapping] = []
    with csv_path.open() as f:
        reader = csv.DictReader(f)
        for r in reader:
            codes = r.get("cat_event_codes", "")
            event_codes = (
                tuple()
                if codes in ("ALL", "")
                else tuple(c.strip() for c in codes.split(","))
            )
            try:
                max_length = int(r["max_length"]) if r.get("max_length") else None
            except ValueError:
                max_length = None
            out.append(FieldMapping(
                gold_table=r["gold_table"],
                gold_column=r["gold_column"],
                cat_json_field=r["cat_json_field"],
                cat_submission_file_type=r["cat_submission_file_type"],
                cat_event_codes=event_codes,
                data_type=r["data_type"],
                required=(r.get("required", "").upper() == "Y"),
                max_length=max_length,
                description=r.get("description", ""),
            ))
    if not out:
        raise FieldMappingError(f"No mappings loaded from {csv_path}")
    return out


def mappings_for(gold_table: str, event_code: str,
                 mappings: list[FieldMapping]) -> list[FieldMapping]:
    """Filter the mappings to those of one Gold table that apply to a specific event.

    The table is what selects the rows. The File Kind cannot: every Industry
    Member table has the same one, and a row that applies to all events of its
    own table must not be applied to the events of another.
    """
    return [
        m for m in mappings
        if m.gold_table == gold_table
        and (not m.cat_event_codes or event_code in m.cat_event_codes)
    ]


# ---- JSON serialization ---------------------------------------------------


def cat_timestamp(value: datetime) -> str:
    """A moment as a CAT Timestamp STRING: Eastern Time, 'YYYYMMDDTHHMMSS.CCCNNNNNN'.

    The value must say which moment it is. A datetime with no time zone does
    not: it could be Eastern Time, UTC or the time zone of the machine that
    read it from Spark, and writing it as any of those would be a guess. It is
    refused. Rows read with collect_rows_from_gold never get here as datetimes,
    because Spark has already written their timestamps as strings.
    """
    if value.tzinfo is None or value.utcoffset() is None:
        raise SubmissionError(
            f"Timestamp {value!r} has no time zone, so it cannot be placed in Eastern Time. "
            f"Read the rows with collect_rows_from_gold, or give the datetime its time zone."
        )
    eastern = value.astimezone(ZoneInfo(CAT_TIME_ZONE))
    return f"{eastern:%Y%m%dT%H%M%S}.{eastern.microsecond:06d}{NANOSECOND_PADDING}"


def _json_default(obj: object) -> Any:
    """Render what JSON cannot: timestamps in the CAT form; dates and decimals as before."""
    if isinstance(obj, datetime):
        return cat_timestamp(obj)
    if isinstance(obj, date):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="replace")
    raise TypeError(f"Cannot serialize {type(obj).__name__}: {obj!r}")


def _drop_nulls(row_dict: dict) -> dict:
    """Remove keys whose value is None.

    Per CAT spec Section 6.1.4, non-required fields must be omitted (not
    rendered as null) when the firm has no value for them.
    """
    return {k: v for k, v in row_dict.items() if v is not None}


def shape_row(gold_row: dict, mappings: list[FieldMapping]) -> dict:
    """Project Gold-table columns into the CAT JSON field layout."""
    out: dict = {}
    for m in mappings:
        if m.gold_column not in gold_row:
            continue
        v = gold_row[m.gold_column]
        if v is None and not m.required:
            continue
        if m.required and v is None:
            raise SubmissionError(
                f"Required CAT field {m.cat_json_field} is null in Gold row"
            )
        out[m.cat_json_field] = v
    return _drop_nulls(out)


def rows_to_json_lines(rows: Iterable[dict],
                       gold_table: str,
                       mappings: list[FieldMapping]) -> Iterator[str]:
    """Yield one JSON object per line (newline-delimited JSON, NDJSON).

    The CAT submission format is NDJSON (one JSON object per line) inside
    a BZip2 wrapper. Section 6.1.2.2 of the spec.
    """
    for row in rows:
        event_code = row.get("cat_event_code") or row.get("event_code")
        if not event_code:
            raise SubmissionError("Row missing cat_event_code")
        ms = mappings_for(gold_table, event_code, mappings)
        shaped = shape_row(row, ms)
        yield json.dumps(shaped, default=_json_default, separators=(",", ":"))


# ---- Compression and checksum ---------------------------------------------


def write_compressed(lines: Iterable[str], output_path: Path) -> tuple[int, str]:
    """BZip2-compress the NDJSON stream to disk.

    Returns (uncompressed_byte_count, sha256_hex_of_uncompressed).
    """
    h = hashlib.sha256()
    uncompressed = 0
    with bz2.open(output_path, "wt", encoding="utf-8") as f:
        for line in lines:
            data = (line + "\n")
            h.update(data.encode("utf-8"))
            uncompressed += len(data.encode("utf-8"))
            f.write(data)
    return uncompressed, h.hexdigest()


# ---- File naming ----------------------------------------------------------


@dataclass
class SubmissionMetadata:
    submitter_id: str
    reporter_crd: str
    generation_date: date
    source: str
    group: str = ""
    file_number: int = 1
    spec_version: str = CAT_SPEC_VERSION
    record_count: int = 0
    uncompressed_size: int = 0
    sha256: str = ""
    file_type: str = field(init=False)      # the File Kind, from the source
    gold_table: str = field(init=False)
    deadline_et: str = field(init=False)

    def __post_init__(self):
        self.gold_table = source_table(self.source)
        self.file_type = source_file_kind(self.source)
        self.deadline_et = SUBMISSION_DEADLINES_BY_FILE_TYPE[self.file_type]

    def filename(self) -> str:
        if self.file_type == CAIS_FILE_KIND:
            return CAIS_FILE_NAME_TEMPLATE.format(
                submitter_id=self.submitter_id,
                reporter_crd=self.reporter_crd,
                gen_date=self.generation_date.strftime("%Y%m%d"),
                group=self.group or "0",
                file_no=self.file_number,
            ) + ".bz2"
        return FILE_NAME_TEMPLATE.format(
            submitter_id=self.submitter_id,
            reporter_crd=self.reporter_crd,
            gen_date=self.generation_date.strftime("%Y%m%d"),
            group=f"{self.group}_" if self.group else "",
            file_kind=self.file_type,
            file_no=self.file_number,
        ) + ".bz2"


# ---- Top-level entry point -------------------------------------------------


def generate_submission(rows: Iterable[dict],
                        meta: SubmissionMetadata,
                        mappings: list[FieldMapping],
                        output_dir: Path) -> SubmissionMetadata:
    """Produce a single CAT submission file from an iterable of Gold rows.

    The caller is responsible for partitioning rows into appropriate
    files (one file per submitter+reporter+date+group+file-number tuple
    per file-type). For multi-million-event production volumes, prefer
    splitting by venue or symbol prefix.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / meta.filename()

    counted_rows: list[dict] = list(rows)
    meta.record_count = len(counted_rows)

    if meta.record_count == 0:
        raise SubmissionError("Cannot produce empty submission")

    lines = rows_to_json_lines(counted_rows, meta.gold_table, mappings)
    uncompressed, sha = write_compressed(lines, out_path)
    meta.uncompressed_size = uncompressed
    meta.sha256 = sha

    logger.info(
        "Wrote %s (%d records, %d bytes uncompressed, sha256=%s)",
        out_path, meta.record_count, uncompressed, sha,
    )
    return meta


# ---- Spark integration -----------------------------------------------------


def with_cat_timestamps(df: Any) -> Any:
    """df with every TIMESTAMP column written as a CAT Timestamp STRING.

    A Gold TIMESTAMP is an instant. date_format writes it in the session's
    time zone, so this must be called, and its result collected, while the
    session's time zone is Eastern Time: collect_cat_rows does that. Doing the
    conversion in Spark matters. Collected to Python, a TIMESTAMP becomes a
    datetime with no time zone, in the time zone of the driver's operating
    system, and the moment can no longer be told.
    A TIMESTAMP_NTZ column is left alone: it is not an instant.
    """
    from pyspark.sql import functions as F  # type: ignore
    return df.select(*[
        F.concat(F.date_format(F.col(f.name), SPARK_TIMESTAMP_PATTERN), F.lit(NANOSECOND_PADDING)).alias(f.name)
        if f.dataType.typeName() == "timestamp" else F.col(f.name)
        for f in df.schema.fields
    ])


def collect_cat_rows(spark: Any, df: Any) -> list[dict]:
    """Rows of df as dicts, with their timestamps as CAT Timestamp STRINGs in Eastern Time."""
    setting = "spark.sql.session.timeZone"
    before = spark.conf.get(setting)
    spark.conf.set(setting, CAT_TIME_ZONE)
    try:
        return [r.asDict(recursive=True) for r in with_cat_timestamps(df).collect()]
    finally:
        spark.conf.set(setting, before)


def collect_rows_from_gold(spark: Any, source: str, event_date: date) -> list[dict]:
    """Pull rows from the Gold fact of a source for one event-date partition.

    This is a thin wrapper around spark.sql; in production you'd push
    the column projection and filter into the SQL rather than collecting
    everything client-side. The structure is included to make the unit
    of work visible.
    """
    table = f"{GOLD_SCHEMA}.{source_table(source)}"
    df = spark.table(table).filter(
        f"event_date = '{event_date.strftime('%Y-%m-%d')}'"
    )
    return collect_cat_rows(spark, df)


# ---- CLI -------------------------------------------------------------------


def _build_argparser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--submitter-id", required=True)
    p.add_argument("--reporter-crd", required=True)
    p.add_argument("--source", required=True, choices=sorted(SOURCES),
                   help="the Gold table the records come from; the File Kind follows from it")
    p.add_argument("--event-date", required=True,
                   help="YYYY-MM-DD; the Gold partition to submit")
    p.add_argument("--group", default="",
                   help="optional Group of the file name; left out of the name when empty")
    p.add_argument("--file-number", type=int, default=1)
    p.add_argument("--output-dir", required=True, type=Path)
    p.add_argument("--field-mapping",
                   default="ddl/gold/06_cat_field_mapping.csv",
                   type=Path)
    p.add_argument("--dry-run", action="store_true",
                   help="Validate inputs and exit without writing")
    return p


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    args = _build_argparser().parse_args(argv)

    try:
        evt_date = datetime.strptime(args.event_date, "%Y-%m-%d").date()
    except ValueError as e:
        logger.error("Invalid --event-date: %s", e)
        return 2

    mappings = load_field_mappings(args.field_mapping)
    logger.info("Loaded %d field mappings from %s", len(mappings), args.field_mapping)

    if args.dry_run:
        logger.info("Dry-run OK. source=%s file_kind=%s event_date=%s mappings=%d",
                    args.source, source_file_kind(args.source), evt_date, len(mappings))
        return 0

    # In production this would obtain a Spark session; for unit tests the
    # caller injects rows directly via the module API rather than the CLI.
    try:
        from pyspark.sql import SparkSession  # type: ignore
        spark = SparkSession.builder.appName(
            f"cat-submission-{args.source}-{evt_date}"
        ).getOrCreate()
    except ImportError:
        logger.error(
            "PySpark not available. Use this CLI inside a Databricks job, "
            "or call generate_submission() directly with pre-fetched rows."
        )
        return 3

    rows = collect_rows_from_gold(spark, args.source, evt_date)
    meta = SubmissionMetadata(
        submitter_id=args.submitter_id,
        reporter_crd=args.reporter_crd,
        generation_date=evt_date,
        source=args.source,
        group=args.group,
        file_number=args.file_number,
    )
    generate_submission(rows, meta, mappings, args.output_dir)

    print(json.dumps({
        "filename": meta.filename(),
        "file_kind": meta.file_type,
        "record_count": meta.record_count,
        "uncompressed_size": meta.uncompressed_size,
        "sha256": meta.sha256,
        "deadline_et": meta.deadline_et,
        "spec_version": meta.spec_version,
    }, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
