#!/usr/bin/env python3
"""Per-event field requirements of the multi-leg option events, read from the pinned CAT IM specification.

Section 5.2 of the specification has one field table per multi-leg event.
Each row gives a sequence number, a field name and, in the last column, the
Include Key (Table 4 of the specification): R required, C conditional,
O optional, A applicable to ATSs only. This script reads those tables from
the pinned PDF and compares them with
primary-sources/cat_im_multileg_field_requirements.csv, row for row. It then
checks the multi-leg rows of ddl/gold/06_cat_field_mapping.csv against them:
the events a row lists, and whether it calls the field required.

The CSV is extracted, never typed. To regenerate it after a specification
upgrade, run with --write and review the diff.

How a table is read. The text of the section is taken as a stream of
words, so the result does not depend on where the PDF library breaks lines.
Page footers and repeated table headings are removed first. A row starts
where the next expected sequence number is followed by a field name and
then by the first word of a data type; requiring all three keeps numbers
inside a description from being taken for a row. A row's Include Key is the
lone R, C, O or A that closes it: the last word of the row, or, where a page
break falls inside the row, the word just before the footer, because the last
column of a row sits at the foot of its first page. If two different keys
could close a row, the script stops: it does not guess.

Usage:
  python3 guardrails/validate_field_requirements.py
  python3 guardrails/validate_field_requirements.py --write
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PINS_FILE = Path(__file__).parent / "spec_pins.json"
CSV_PATH = REPO / "primary-sources" / "cat_im_multileg_field_requirements.csv"
EVENT_TYPES_CSV = REPO / "primary-sources" / "cat_im_event_types.csv"
FIELD_MAPPING_CSV = REPO / "ddl" / "gold" / "06_cat_field_mapping.csv"

COLUMNS = ["event_code", "section", "table", "seq", "field_name", "include_key", "pdf_page"]
INCLUDE_KEYS = {"R", "C", "O", "A"}
MIN_PYPDF = (5, 1)
# Rows the specification leaves without an Include Key.
KEYLESS_FIELDS = {"retiredFieldPosition", "reservedForFutureUse"}
# First word of each data type used in the Section 5.2 tables.
DATA_TYPE_STARTS = {
    "Aggregated", "Alphanumeric", "Array", "Boolean", "CAT", "Choice", "Date",
    "Exchange", "Industry", "Integer", "Leg", "Message", "Multi-Dimensional",
    "Name/Value", "Numeric", "Price", "Real", "Symbol", "Text", "Timestamp",
    "Unsigned", "Whole",
}
DASHES = {"\u2013", "\u2014", "-"}
SUBTABLE_NAME_WORDS = {"Aggregated", "Orders", "Leg", "Details"}
FOOTER = "\u0000FOOTER\u0000"
PAGE = "\u0000PAGE"
# Every event table opens with these four fields, in this order.
LEADING_FIELDS = ["actionType", "errorROEID", "firmROEID", "type"]

SECTION_RE = re.compile(r"^5\.2(?:\.\d+){1,2}\.?$")
TABLE_TITLE_RE = re.compile(r"Table (\d+): Multi-Leg [^\u0000]*?Specifications? ")
SEQ_RE = re.compile(r"^(\d+)(?:\.n\.(\d+))?$")
FIELD_RE = re.compile(r"^[A-Za-z][A-Za-z]*$")


class ExtractionError(Exception):
    """The tables could not be read without guessing."""


def normalise(pages: list[tuple[int, str]]) -> list[str]:
    """Words of the pages, with page markers, and footers and repeated headings taken out."""
    text = " ".join(f"{PAGE}{number}\u0000 {body}" for number, body in pages)
    text = " ".join(text.split())
    text = re.sub(r"Version \d+\.\d+\.\d+ r\d+ \d+", FOOTER, text)
    text = re.sub(r"Seq ?# Field Name Data Type Description Include Key", " ", text)
    return text.split()


def _key_of(block: list[str], field: str) -> str:
    """Include Key of one row, given the words between its field name and the next row.

    The key is a lone R, C, O or A that closes the row: nothing follows it, or
    what follows is a page footer, a table caption, the linkage keys, or the
    frame of a sub-table.
    """
    words = [w for w in block if not w.startswith(PAGE)]
    found: list[str] = []
    for i, word in enumerate(words):
        if word not in INCLUDE_KEYS:
            continue
        # "Appendix C", "Phase 2c" and the like end a sentence, not a row.
        if i > 0 and words[i - 1] in {"Appendix", "Table", "Section", "Phase"}:
            continue
        rest = words[i + 1:]
        while rest and rest[0] in SUBTABLE_NAME_WORDS:
            rest = rest[1:]
        framed = len(rest) >= 2 and rest[0] in DASHES and rest[1] in {"Start", "End"}
        closes = not words[i + 1:] or words[i + 1] in {FOOTER, "Table", "Linkage"} or framed
        if closes:
            found.append(word)
    if len(set(found)) > 1:
        raise ExtractionError(
            f"{field}: more than one Include Key closes the row ({found}); cannot tell which is the key"
        )
    if not found and field not in KEYLESS_FIELDS:
        raise ExtractionError(f"{field}: no Include Key found in: {' '.join(words)[-300:]}")
    return found[0] if found else ""


def extract(pages: list[tuple[int, str]]) -> list[dict[str, str]]:
    """Rows of every multi-leg event table in the given pages (the whole of Section 5.2)."""
    words = normalise(pages)
    text = " ".join(words)

    # Where each event table starts, and which event it is for.
    starts: list[tuple[int, str, str]] = []
    for match in TABLE_TITLE_RE.finditer(text):
        code = re.match(r"[^\u0000]{0,120}?\((ML[A-Z]+)\)", text[match.end():])
        if not code:
            raise ExtractionError(f"Table {match.group(1)}: no event code after the title")
        word_index = len(text[: match.start()].split())
        starts.append((word_index, match.group(1), code.group(1)))
    if not starts:
        raise ExtractionError("no multi-leg event table found")

    rows: list[dict[str, str]] = []
    section = ""
    page = ""
    table_at = {index: (table, code) for index, table, code in starts}
    table = code = None
    expected_top = 0
    expected_sub: dict[int, int] = {}
    open_row: dict[str, str] | None = None
    open_start = 0

    def close(end: int) -> None:
        nonlocal open_row
        if open_row is not None:
            open_row["include_key"] = _key_of(words[open_start:end], open_row["field_name"])
            rows.append(open_row)
            open_row = None

    for i, word in enumerate(words):
        if word.startswith(PAGE):
            page = word[len(PAGE):].strip("\u0000")
            continue
        if i in table_at:
            close(i)
            table, code = table_at[i]
            expected_top, expected_sub = 1, {}
            continue
        if SECTION_RE.match(word) and i + 1 < len(words) and words[i + 1] in {"Multi-Leg"}:
            # A heading in the body. It ends the table before it.
            close(i)
            section = word.rstrip(".")
            table = code = None
            continue
        if table is None or i + 2 >= len(words):
            continue
        seq = SEQ_RE.match(word)
        field = words[i + 1]
        if not seq or not FIELD_RE.match(field):
            continue
        if words[i + 2] not in DATA_TYPE_STARTS and field not in KEYLESS_FIELDS:
            continue
        top, sub = int(seq.group(1)), seq.group(2)
        if sub is None:
            if top != expected_top:
                continue
            expected_top += 1
            expected_sub[top] = 1
        else:
            if expected_sub.get(top) != int(sub):
                continue
            expected_sub[top] += 1
        close(i)
        open_row = {
            "event_code": code, "section": section, "table": table,
            "seq": word, "field_name": field, "include_key": "", "pdf_page": page,
        }
        open_start = i + 2
    close(len(words))
    return rows


def check_shape(rows: list[dict[str, str]], multileg_codes: set[str]) -> list[str]:
    """Things that must be true of a complete extraction."""
    problems: list[str] = []
    by_event: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        by_event.setdefault(row["event_code"], []).append(row)
    if set(by_event) != multileg_codes:
        missing = sorted(multileg_codes - set(by_event))
        extra = sorted(set(by_event) - multileg_codes)
        problems.append(
            "events differ from the ML codes of cat_im_event_types.csv: "
            f"missing {missing}, unexpected {extra}"
        )
    for code, event_rows in sorted(by_event.items()):
        top = [r for r in event_rows if ".n." not in r["seq"]]
        if [r["field_name"] for r in top[:4]] != LEADING_FIELDS:
            problems.append(f"{code}: table does not open with {LEADING_FIELDS}")
        if [int(r["seq"]) for r in top] != list(range(1, len(top) + 1)):
            problems.append(f"{code}: sequence numbers are not 1 to {len(top)}")
        if len({r["table"] for r in event_rows}) != 1:
            problems.append(f"{code}: rows come from more than one table")
        for row in event_rows:
            keyless = row["field_name"] in KEYLESS_FIELDS
            if not keyless and row["include_key"] not in INCLUDE_KEYS:
                problems.append(f"{code} {row['seq']} {row['field_name']}: no Include Key")
            if not row["section"]:
                problems.append(f"{code} {row['seq']} {row['field_name']}: no section")
    return problems


def section_pages(pdf_path: Path) -> list[tuple[int, str]]:
    """Text of the pages that hold Section 5.2: from its first event heading to Section 5.3 or 6."""
    try:
        import pypdf
        from pypdf import PdfReader
    except ImportError:
        print("ERROR: pypdf is required. Install with: pip install -r requirements.txt", file=sys.stderr)
        sys.exit(2)
    version = tuple(int(part) for part in re.findall(r"\d+", pypdf.__version__)[:2])
    if version < MIN_PYPDF:
        # Earlier releases split words in this PDF ("Multi -Leg", "event s"), so the tables cannot be read.
        raise ExtractionError(
            f"pypdf {pypdf.__version__} is too old to read the specification's tables; "
            f"{MIN_PYPDF[0]}.{MIN_PYPDF[1]} or later is needed (pip install -r requirements.txt)"
        )
    reader = PdfReader(str(pdf_path))
    texts = [page.extract_text() or "" for page in reader.pages]
    first = last = None
    for index, text in enumerate(texts):
        flat = " ".join(text.split())
        # The table of contents has the same headings followed by dot leaders.
        if first is None and re.search(r"5\.2\.1\. Multi-Leg New Order Event (?!\.)", flat) and "....." not in flat:
            first = index
        if first is not None and "Table" in flat and re.search(r"\(ML[A-Z]+\)", flat):
            last = index
    if first is None or last is None:
        raise ExtractionError("Section 5.2 not found in the PDF")
    # One page more: a table can end on the page after its last heading.
    return [(index + 1, texts[index]) for index in range(first, min(last + 2, len(texts)))]


def load_multileg_codes() -> set[str]:
    with EVENT_TYPES_CSV.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    return {row["message_type"] for row in rows if row["message_type"].startswith("ML")}


def check_field_mapping(rows: list[dict[str, str]]) -> list[str]:
    """The multi-leg rows of the Gold field mapping must agree with the specification.

    A mapping row names a field, the events that carry it and whether it is
    required. The events must be exactly those whose table has the field, and
    required is Y only when the Include Key is R on every one of them. Orders
    and quotes have separate facts, so "the events" are the order events for a
    row that lists order events and the quote events for one that lists quote
    events. A field
    that is in no event table itself is looked up in the Leg Details sub-tables.
    """
    carried: dict[str, dict[str, str]] = {}
    parent: dict[tuple[str, str], str] = {}
    order: list[str] = []
    for row in rows:
        if row["event_code"] not in order:
            order.append(row["event_code"])
        if ".n." not in row["seq"]:
            carried.setdefault(row["field_name"], {})[row["event_code"]] = row["include_key"]
            parent[(row["event_code"], row["seq"])] = row["field_name"]
    # Fields of the Leg Details sub-table, for mapping rows that name a leg field.
    in_legs: dict[str, dict[str, str]] = {}
    for row in rows:
        if ".n." in row["seq"] and parent.get((row["event_code"], row["seq"].split(".")[0])) == "legDetails":
            in_legs.setdefault(row["field_name"], {})[row["event_code"]] = row["include_key"]
    for field, events in in_legs.items():
        carried.setdefault(field, events)
    # The quote events are the ones keyed by a quote: their tables carry quoteID.
    quote_events = [c for c in order if c in carried.get("quoteID", {})]
    order_events = [c for c in order if c not in quote_events]
    problems: list[str] = []
    with FIELD_MAPPING_CSV.open(newline="", encoding="utf-8") as handle:
        for line, row in enumerate(csv.DictReader(handle), start=2):
            listed = [c for c in (row.get("cat_event_codes") or "").split(",") if c]
            if not listed or not all(c in order for c in listed):
                continue  # not a multi-leg row
            where = f"{FIELD_MAPPING_CSV.name} line {line} ({row['gold_table']}.{row['gold_column']})"
            field = row["cat_json_field"]
            if field not in carried:
                problems.append(f"{where}: {field} is in no multi-leg event table")
                continue
            # A row for the order fact lists order events only, and one for the
            # quote fact quote events only; a row that mixes them is held to all.
            family = next((f for f in (quote_events, order_events) if set(listed) <= set(f)), order)
            actual = [c for c in family if c in carried[field]]
            if set(listed) != set(actual):
                problems.append(f"{where}: {field} is carried by {','.join(actual)}, the row lists {','.join(listed)}")
            required = "Y" if all(carried[field][c] == "R" for c in actual) else "N"
            if row.get("required") != required:
                problems.append(f"{where}: required should be {required}; Include Keys are {carried[field]}")
    return problems


def read_csv() -> list[dict[str, str]]:
    with CSV_PATH.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_csv(rows: list[dict[str, str]]) -> None:
    with CSV_PATH.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--write", action="store_true", help="regenerate the CSV from the pinned PDF")
    args = parser.parse_args()

    pins = json.loads(PINS_FILE.read_text(encoding="utf-8"))["cat_im_spec"]
    pdf_path = REPO / "primary-sources" / pins["filename"]
    if not pdf_path.exists():
        print(f"[field-requirements][FAIL] pinned specification missing: {pdf_path.name}")
        return 1
    try:
        rows = extract(section_pages(pdf_path))
    except ExtractionError as error:
        print(f"[field-requirements][FAIL] {error}")
        return 1
    problems = check_shape(rows, load_multileg_codes())
    if problems:
        for problem in problems:
            print(f"[field-requirements][FAIL] {problem}")
        return 1
    events = len({row["event_code"] for row in rows})

    if args.write:
        write_csv(rows)
        print(f"[field-requirements] wrote {len(rows)} rows for {events} events to {CSV_PATH.relative_to(REPO)}")
        return 0

    if not CSV_PATH.exists():
        print(f"[field-requirements][FAIL] {CSV_PATH.relative_to(REPO)} is missing; run with --write")
        return 1
    recorded = read_csv()
    mapping_problems = check_field_mapping(rows) if recorded == rows else []
    for problem in mapping_problems:
        print(f"[field-requirements][FAIL] {problem}")
    if mapping_problems:
        return 1
    if recorded == rows:
        print(
            f"[field-requirements] PASS: {len(rows)} rows for {events} multi-leg events match "
            f"CAT IM {pins['version']}, Section 5.2"
        )
        return 0
    key = lambda r: (r["event_code"], r["seq"])  # noqa: E731
    from_pdf = {key(r): r for r in rows}
    from_csv = {key(r): r for r in recorded}
    for k in sorted(set(from_pdf) | set(from_csv)):
        if from_pdf.get(k) != from_csv.get(k):
            print(f"[field-requirements][FAIL] {k[0]} {k[1]}: PDF {from_pdf.get(k)} / CSV {from_csv.get(k)}")
    print(f"[field-requirements][FAIL] {CSV_PATH.relative_to(REPO)} does not match the pinned specification")
    return 1


if __name__ == "__main__":
    sys.exit(main())
