#!/usr/bin/env python3
"""Per-event field requirements of the equity and multi-leg option events, read from the pinned CAT IM specification.

Section 4 of the specification has one field table per equity event, and
Section 5.2 one per multi-leg event. Each row gives a sequence number, a
field name and, in the last column, the Include Key (Table 4 of the
specification): R required, C conditional, O optional, A applicable to ATSs
only. This script reads those tables from the pinned PDF and compares them,
row for row, with primary-sources/cat_im_equity_field_requirements.csv and
primary-sources/cat_im_multileg_field_requirements.csv. It then checks the
equity and multi-leg rows of ddl/gold/06_cat_field_mapping.csv against them:
the events a row lists, and whether it calls the field required. For equity
it also requires every field of every event table to have a row.

The CSVs are extracted, never typed. To regenerate them after a
specification upgrade, run with --write and review the diff.

How a table is read. The text of the section is taken as a stream of
words, so the result does not depend on where the PDF library breaks lines.
Page footers and repeated table headings are removed first. A row starts
where the next expected sequence number is followed by a field name and
then by the first word of a data type; requiring all three keeps numbers
inside a description from being taken for a row. A row's Include Key is the
lone R, C, O or A that closes it: the last word of the row, or, where a page
break falls inside the row, the word just before the footer, because the last
column of a row sits at the foot of its first page. A page footnote may
stand between that word and the footer. Some equity sub-tables follow their
event table and number their rows "<seq>.1.1", "<seq>.1.2": those rows are
kept under that number, with the event they sit under. If two different keys
could close a row, the script stops: it does not guess.

Usage:
  python3 guardrails/validate_field_requirements.py
  python3 guardrails/validate_field_requirements.py --write
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import functools
import json
import re
import sys
from pathlib import Path
from typing import Iterable

REPO = Path(__file__).resolve().parents[1]
PINS_FILE = Path(__file__).parent / "spec_pins.json"
CSV_PATH = REPO / "primary-sources" / "cat_im_multileg_field_requirements.csv"  # the multi-leg extract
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
# Where the column headings of a table stood: at its start, and again at the top of each page it runs on to.
HEADINGS = "\u0000HEADINGS\u0000"
COLUMN_HEADINGS_RE = r"Seq ?# Field Name Data Type Description Include Key"
# A page footnote is short. Longer than this and the words after a key are not one.
FOOTNOTE_MAX_WORDS = 60
# Every event table opens with these four fields, in this order.
LEADING_FIELDS = ["actionType", "errorROEID", "firmROEID", "type"]

SECTION_RE = re.compile(r"^5\.2(?:\.\d+){1,2}\.?$")
TABLE_TITLE_RE = re.compile(r"Table (\d+): Multi-Leg [^\u0000]*?Specifications? ")


@dataclasses.dataclass(frozen=True)
class Scope:
    """One family of events whose tables are read: where they are and how they are recognised."""

    name: str            # used in messages
    prefix: str          # first two letters of the family's message types
    csv_path: Path       # the extract
    where: str           # the part of the specification, for messages
    section_re: re.Pattern    # a heading number in the body
    title_re: re.Pattern      # the caption of an event table, up to where the event code is looked for
    heading_follows: frozenset[str] | None  # a heading number is followed by one of these words; None: by any capitalised word
    data_type_starts: frozenset[str] = frozenset(DATA_TYPE_STARTS)  # first word of each data type in the family's tables


MULTILEG = Scope(
    name="multi-leg", prefix="ML", where="Section 5.2",
    csv_path=REPO / "primary-sources" / "cat_im_multileg_field_requirements.csv",
    section_re=SECTION_RE, title_re=TABLE_TITLE_RE, heading_follows=frozenset({"Multi-Leg"}),
)
# Equity events: Section 4. A caption is "Table N: <event name> ... (<code>)". The
# sub-tables (Aggregated Orders, Trade Side Details) have no event code and are not
# event tables. Their fields are numbered inside the event table that uses them.
EQUITY = Scope(
    name="equity", prefix="ME", where="Section 4",
    csv_path=REPO / "primary-sources" / "cat_im_equity_field_requirements.csv",
    section_re=re.compile(r"^4(?:\.\d+){1,3}\.?$"),
    title_re=re.compile(r"Table (\d+): (?=[^\u0000]{0,150}?\(ME[A-Z]+\) 1 actionType )"),
    heading_follows=None,
    # Section 4 adds two sub-table types: "Trade Side Details" and "Fulfillment Side Details".
    data_type_starts=frozenset(DATA_TYPE_STARTS | {"Trade", "Fulfillment"}),
)
# Simple option events: Section 5.1. A caption is "Table N: <event name> ... (<code>)", as in
# Section 4, and the sub-tables (Aggregated Orders, Trade Side Details, Options Fulfillment Side
# Details) are numbered inside the event table that uses them.
# The field mapping of the option facts is not held to this extract yet: the option Gold tables
# are older than it. check_scope says so.
OPTION = Scope(
    name="option", prefix="MO", where="Section 5.1",
    csv_path=REPO / "primary-sources" / "cat_im_option_field_requirements.csv",
    section_re=re.compile(r"^5\.1(?:\.\d+){1,3}\.?$"),
    title_re=re.compile(r"Table (\d+): (?=[^\u0000]{0,150}?\(MO[A-Z]+\) 1 actionType )"),
    heading_follows=None,
    data_type_starts=frozenset(DATA_TYPE_STARTS | {"Trade", "Fulfillment"}),
)
SCOPES = [MULTILEG, EQUITY, OPTION]
# Families whose field mapping is checked against their extract.
MAPPING_CHECKED = [MULTILEG, EQUITY, OPTION]

# ---------------------------------------------------------------------------
# What a new version of the specification takes away
#
# The extracts hold the pinned version, row for row. A version can retire an
# event, retire a field (its row stays, as "retiredFieldPosition", and "must
# remain blank"), or change a field's Include Key. Records reported before the
# change still follow the earlier definition, so the model keeps it: the rows
# the pinned version superseded are read from the version before it, which
# spec_pins.json pins as cat_im_spec_previous, and are kept beside the extracts
# with the date they were superseded from.
#
#   event_retired       the event has no table in the pinned version
#   field_retired       the row is a retired position in the pinned version
#   include_key_changed the field is still there, with another Include Key
# ---------------------------------------------------------------------------
SUPERSEDED_CSV = REPO / "primary-sources" / "cat_im_field_requirements_superseded.csv"
SUPERSEDED_COLUMNS = COLUMNS + ["spec_version", "superseded_from", "change"]
RETIRED_POSITION = "retiredFieldPosition"

# A field whose name one table of the pinned version spells differently from every other table and from
# the Data Dictionary. The extract keeps the PDF's spelling; the model uses the field's name.
# [INFERRED] That these are slips of the pen, not new fields, is not stated by the specification: the
# Route Modified table (MEMR) of v4.2.0 r4 capitalises three names (PDF p.100) that v4.1.0 r15 and every
# other table of v4.2.0 r4 write in lower camel case, with the same descriptions and Include Keys.
FIELD_NAME_ALIASES = {
    ("MEMR", "AffiliateFlag"): "affiliateFlag",
    ("MEMR", "IsoInd"): "isoInd",
    ("MEMR", "DupROIDCond"): "dupROIDCond",
}


def superseded_rows(previous: list[dict[str, str]], current: list[dict[str, str]],
                    version: str, superseded_from: str) -> list[dict[str, str]]:
    """Rows of the previous version that the current one retired or changed, as the previous version had them."""
    events = {row["event_code"] for row in current}
    now = {(row["event_code"], row["seq"]): row for row in current}
    found = []
    for row in previous:
        change = None
        if row["event_code"] not in events:
            change = "event_retired"
        else:
            after = now.get((row["event_code"], row["seq"]))
            name = FIELD_NAME_ALIASES.get((row["event_code"], after["field_name"]), after["field_name"]) if after else None
            if after is None:
                raise ExtractionError(f"{row['event_code']} {row['seq']}: the row is gone from the pinned version, not retired")
            if row["field_name"] not in KEYLESS_FIELDS and after["field_name"] == RETIRED_POSITION:
                change = "field_retired"
            elif name != row["field_name"]:
                raise ExtractionError(
                    f"{row['event_code']} {row['seq']}: {row['field_name']} in {version} is {after['field_name']} in the pinned "
                    f"version; a renamed or moved field needs a decision, not a guess")
            elif after["include_key"] != row["include_key"]:
                change = "include_key_changed"
        if change:
            found.append({**{c: row[c] for c in COLUMNS}, "spec_version": version, "superseded_from": superseded_from, "change": change})
    extra = sorted((r["event_code"], r["seq"]) for r in current if (r["event_code"], r["seq"]) not in {(q["event_code"], q["seq"]) for q in previous})
    if extra:
        raise ExtractionError(f"rows the pinned version adds, which nothing here carries through yet: {extra[:5]}")
    return found


def read_superseded(path: Path = SUPERSEDED_CSV) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_superseded(rows: list[dict[str, str]], path: Path = SUPERSEDED_CSV) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=SUPERSEDED_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def model_rows(current: list[dict[str, str]], superseded: list[dict[str, str]]) -> list[dict[str, str]]:
    """The fields the model carries: the pinned version's, and what it superseded, for history.

    Each row has the columns of the extract. A row the pinned version retired
    has retired_from, the date from which it must be blank (a field) or is no
    longer reported (an event). A row whose Include Key changed has the
    pinned version's key, with previous_include_key and changed_from. Names
    are the field's own, not a table's misspelling of it.
    """
    prefixes = {row["event_code"][:2] for row in current}
    mine = [row for row in superseded if row["event_code"][:2] in prefixes]
    at = {(row["event_code"], row["seq"]): row for row in mine if row["change"] != "event_retired"}
    rows = []
    for row in current:
        key = (row["event_code"], row["seq"])
        before = at.get(key)
        out = dict(row, field_name=FIELD_NAME_ALIASES.get((row["event_code"], row["field_name"]), row["field_name"]))
        if before and before["change"] == "field_retired":
            out.update(field_name=before["field_name"], include_key=before["include_key"], retired_from=before["superseded_from"])
        elif before and before["change"] == "include_key_changed":
            out.update(previous_include_key=before["include_key"], changed_from=before["superseded_from"])
        rows.append(out)
    for row in mine:
        if row["change"] == "event_retired":
            rows.append({**{c: row[c] for c in COLUMNS}, "retired_from": row["superseded_from"], "event_retired": "yes"})
    return rows
SEQ_RE = re.compile(r"^(\d+)(?:\.n\.(\d+))?$")
# A row of a sub-table that stands after its event table (Aggregated Orders, Trade Side
# Details, Fulfillment Side Details in Section 4). The specification numbers these
# "<seq>.1.1", "<seq>.1.2", ...: <seq> stands for the row of the event table that uses them.
PLACEHOLDER_SEQ_RE = re.compile(r"^<seq>\.1\.(\d+)$")
FIELD_RE = re.compile(r"^[A-Za-z][A-Za-z]*$")


class ExtractionError(Exception):
    """The tables could not be read without guessing."""


def normalise(pages: list[tuple[int, str]]) -> list[str]:
    """Words of the pages, with page markers, and footers and repeated headings taken out."""
    text = " ".join(f"{PAGE}{number}\u0000 {body}" for number, body in pages)
    text = " ".join(text.split())
    text = re.sub(r"Version \d+\.\d+\.\d+ r\d+ \d+", FOOTER, text)
    text = re.sub(COLUMN_HEADINGS_RE, f" {HEADINGS} ", text)
    return text.split()


def _key_of(block: list[str], field: str) -> str:
    """Include Key of one row, given the words between its field name and the next row.

    The key is a lone R, C, O or A that closes the row: nothing follows it, or
    what follows is a page footer, a table caption, the linkage keys, or the
    frame of a sub-table.
    """
    words = [w for w in block if not w.startswith(PAGE) and w != HEADINGS]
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
        # A footnote can stand between the last column and the page footer: "R 13 Refer to ... <footer>".
        footnote = (
            len(rest) >= 2 and rest[0].isdigit() and rest[1][:1].isupper()
            and FOOTER in rest[2:FOOTNOTE_MAX_WORDS] and not any(w in INCLUDE_KEYS for w in rest[1:rest.index(FOOTER)])
        )
        closes = not words[i + 1:] or words[i + 1] in {FOOTER, "Table", "Linkage"} or framed or footnote
        if closes:
            found.append(word)
    if len(set(found)) > 1:
        raise ExtractionError(
            f"{field}: more than one Include Key closes the row ({found}); cannot tell which is the key"
        )
    if not found and field not in KEYLESS_FIELDS:
        raise ExtractionError(f"{field}: no Include Key found in: {' '.join(words)[-300:]}")
    return found[0] if found else ""


def _is_heading(words: list[str], i: int, scope: Scope) -> bool:
    """Whether the section number at words[i] is a heading in the body and not a reference in a sentence."""
    if scope.heading_follows is not None:
        return words[i + 1] in scope.heading_follows
    # A reference reads "Section 4.1" or "Sections 4.1 and 4.2"; a heading is followed by its title.
    before = words[i - 1] if i else ""
    return before not in {"Section", "Sections", "and", "or", "to", "in", "see", "See"} and words[i + 1][:1].isupper()


def extract(pages: list[tuple[int, str]], scope: Scope = MULTILEG) -> list[dict[str, str]]:
    """Rows of every event table of one family in the given pages (the whole of its part of the specification).

    A table that runs on to another page repeats its name and its column
    headings there: "Order Effective (MEOE) Seq # Field Name ...". The text of
    a page does not always come in reading order. Where a table ends on a page
    and the next begins on it, the end of the first can come after the start of
    the second. So the repeated headings say which table the rows after them
    belong to, whatever table was being read, and each table keeps its own
    place in its numbering.
    """
    words = normalise(pages)
    # The captions are found in the text without the column-heading markers, as they always were.
    position = [i for i, word in enumerate(words) if word != HEADINGS]
    text = " ".join(words[i] for i in position)

    # Where each event table starts, and which event it is for.
    starts: list[tuple[int, str, str]] = []
    for match in scope.title_re.finditer(text):
        code = re.match(r"[^\u0000]{0,150}?\((" + scope.prefix + r"[A-Z]+)\)", text[match.end():])
        if not code:
            raise ExtractionError(f"Table {match.group(1)}: no event code after the title")
        word_index = position[len(text[: match.start()].split())]
        starts.append((word_index, match.group(1), code.group(1)))
    if not starts:
        raise ExtractionError(f"no {scope.name} event table found")

    rows: list[dict[str, str]] = []
    section = ""
    page = ""
    table_at = {index: (table, code) for index, table, code in starts}
    table = code = None
    expected_top = 0
    expected_sub: dict[int, int] = {}
    expected_placeholder = 1
    open_row: dict[str, str] | None = None
    open_start = 0
    # For each table already begun: where it is in its numbering, the heading it stands under, and its
    # caption, which ends with the name it repeats above its column headings on a later page.
    place: dict[str, dict] = {}
    table_section = ""
    caption_at = 0
    code_word = re.compile(r"^\((" + scope.prefix + r"[A-Z]+)\)$")

    def close(end: int) -> None:
        nonlocal open_row
        if open_row is not None:
            open_row["include_key"] = _key_of(words[open_start:end], open_row["field_name"])
            rows.append(open_row)
            open_row = None

    def leave() -> None:
        """Remember where the table being read has got to."""
        if code is not None:
            place[code].update(top=expected_top, sub=expected_sub, placeholder=expected_placeholder)

    for i, word in enumerate(words):
        if word.startswith(PAGE):
            page = word[len(PAGE):].strip("\u0000")
            continue
        if i in table_at:
            close(i)
            leave()
            table, code = table_at[i]
            expected_top, expected_sub, expected_placeholder = 1, {}, 1
            table_section = section
            caption_at = i
            if code in place:
                raise ExtractionError(f"{code}: a second table for the event starts on page {page}")
            place[code] = {"table": table, "section": section, "name": None, "top": 1, "sub": {}, "placeholder": 1}
            continue
        if word == HEADINGS:
            named = code_word.match(words[i - 1]) if i else None
            if not named or named.group(1) not in place:
                continue                      # the headings of a sub-table, which names no event
            other = named.group(1)
            if place[other]["name"] is None:
                # The table's own start: "Table N: <title> <name> (<code>) <headings>". The caption ends
                # with the name the table repeats on later pages.
                if other != code:
                    raise ExtractionError(f"{other}: column headings on page {page} stand outside the table's caption")
                place[other]["name"] = [w for w in words[caption_at:i] if not w.startswith(PAGE)]
                continue
            if other == code:
                continue                      # the same table, on its next page
            # Another table continues here. Its name stands before the headings, and is not part of the
            # row that was being read.
            caption = place[other]["name"]
            length = 0
            while length < len(caption) and length < i and words[i - 1 - length] == caption[-1 - length]:
                length += 1
            # At least "<a word of the name> (<code>)".
            if length < 2:
                raise ExtractionError(f"{other}: column headings on page {page} are not under the table's name")
            close(i - length)
            leave()
            code, table, table_section = other, place[other]["table"], place[other]["section"]
            expected_top, expected_sub, expected_placeholder = place[other]["top"], place[other]["sub"], place[other]["placeholder"]
            continue
        if scope.section_re.match(word) and i + 1 < len(words) and _is_heading(words, i, scope):
            # A heading in the body. It ends the table before it.
            close(i)
            leave()
            section = word.rstrip(".")
            table = code = None
            continue
        if table is None or i + 2 >= len(words):
            continue
        seq = SEQ_RE.match(word)
        placeholder = PLACEHOLDER_SEQ_RE.match(word)
        field = words[i + 1]
        if not (seq or placeholder) or not FIELD_RE.match(field):
            continue
        if words[i + 2] not in scope.data_type_starts and field not in KEYLESS_FIELDS:
            continue
        if placeholder:
            if int(placeholder.group(1)) != expected_placeholder:
                continue
            expected_placeholder += 1
            close(i)
            open_row = {
                "event_code": code, "section": table_section, "table": table,
                "seq": word, "field_name": field, "include_key": "", "pdf_page": page,
            }
            open_start = i + 2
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
            "event_code": code, "section": table_section, "table": table,
            "seq": word, "field_name": field, "include_key": "", "pdf_page": page,
        }
        open_start = i + 2
    close(len(words))
    return rows


def check_shape(rows: list[dict[str, str]], multileg_codes: set[str], scope: Scope = MULTILEG,
                sections: dict[str, str] | None = None) -> list[str]:
    """Things that must be true of a complete extraction.

    sections, when given, is {event code: section} from the event taxonomy: the
    heading each table was read under must be the section the taxonomy records.
    """
    problems: list[str] = []
    for code, section in sorted({(r["event_code"], r["section"]) for r in rows}):
        if sections is not None and code in sections and sections[code] != section:
            problems.append(f"{code}: read under heading {section}, the event taxonomy has section {sections[code]}")
    by_event: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        by_event.setdefault(row["event_code"], []).append(row)
    if set(by_event) != multileg_codes:
        missing = sorted(multileg_codes - set(by_event))
        extra = sorted(set(by_event) - multileg_codes)
        problems.append(
            f"events differ from the {scope.prefix} codes of cat_im_event_types.csv: "
            f"missing {missing}, unexpected {extra}"
        )
    for code, event_rows in sorted(by_event.items()):
        top = [r for r in event_rows if r["seq"].isdigit()]
        if len({r["seq"] for r in event_rows}) != len(event_rows):
            problems.append(f"{code}: a sequence number occurs twice")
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


@functools.lru_cache(maxsize=2)
def pdf_texts(pdf_path: Path) -> tuple[str, ...]:
    """Text of every page of the PDF, in page order."""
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
    return tuple(page.extract_text() or "" for page in PdfReader(str(pdf_path)).pages)


# ---------------------------------------------------------------------------
# Where each table ends, read a second way
#
# extract() follows the tables from start to end: it finds a caption, counts
# the rows up from 1, and stops at the next heading or caption. If it stops
# early, the rows it missed are simply absent, and comparing the CSV with what
# extract() reads cannot show it, because both are short by the same rows.
# That happened: until 2026-12-25 the Order Modified table (MEOM) ended four
# rows early and the Order Effective table (MEOE) sixteen.
#
# This read shares nothing with extract() but the list of data types. It takes
# every page of the PDF, one at a time, with no memory of the page before. On
# each page it looks for an event's name over the column headings, "(MEOE) Seq
# # Field Name ...", which the specification prints at the start of a table and
# again on every page the table runs on to. The rows that follow, up to the
# next such heading or the end of the page, are that event's. The highest row
# number seen for an event, on any page, is where its table ends.
# ---------------------------------------------------------------------------
_EVENT_HEADINGS_RE = re.compile(r"\((M[A-Z]{3,5})\) " + COLUMN_HEADINGS_RE)


def last_rows_by_headings(texts: Iterable[str]) -> dict[str, tuple[int, int]]:
    """{event code: (number of the last row of its table, PDF page of that row)}, for every event table in the PDF."""
    types = "|".join(sorted(re.escape(t) for t in DATA_TYPE_STARTS | {"Trade", "Fulfillment"}))
    keyless = "|".join(sorted(KEYLESS_FIELDS))
    # A whole number that starts a row: not part of "12.n.3", "<seq>.1.2" or a word.
    row = re.compile(rf"(?<![\w.<>])(\d+) (?:(?:{keyless})\b|[A-Za-z]+ (?:{types})\b)")
    last: dict[str, tuple[int, int]] = {}
    for number, text in enumerate(texts, start=1):
        flat = " ".join(text.split())
        if "....." in flat:
            continue                                  # the table of contents
        headings = list(_EVENT_HEADINGS_RE.finditer(flat))
        for index, heading in enumerate(headings):
            end = headings[index + 1].start() if index + 1 < len(headings) else len(flat)
            code = heading.group(1)
            for found in row.finditer(flat[heading.end():end]):
                if int(found.group(1)) > last.get(code, (0, 0))[0]:
                    last[code] = (int(found.group(1)), number)
    return last


def check_last_rows(rows: list[dict[str, str]], by_headings: dict[str, tuple[int, int]]) -> list[str]:
    """Each event's last row as read by extract() against the last row read from the page headings."""
    read: dict[str, int] = {}
    for row in rows:
        if row["seq"].isdigit():
            read[row["event_code"]] = max(read.get(row["event_code"], 0), int(row["seq"]))
    problems = []
    for code in sorted(read):
        if code not in by_headings:
            problems.append(f"{code}: no page of the PDF has the event's name over the column headings")
        elif by_headings[code][0] != read[code]:
            last, page = by_headings[code]
            problems.append(
                f"{code}: the table was read to row {read[code]}, and the PDF has row {last} for it on page {page}; "
                f"the table was not read to its end")
    return problems


def _last_table_page(texts: list[str], scope: Scope) -> int:
    """Index of the last page on which an event table of the family stands under its column headings."""
    heading = re.compile(r"\(" + scope.prefix + r"[A-Z]+\) " + COLUMN_HEADINGS_RE)
    pages = [i for i, text in enumerate(texts) if "....." not in text and heading.search(" ".join(text.split()))]
    if not pages:
        raise ExtractionError(f"{scope.where}: no {scope.name} event table found in the PDF")
    return pages[-1]


def section_pages(pdf_path: Path, scope: Scope = MULTILEG) -> list[tuple[int, str]]:
    """Text of the pages that hold one family's event tables, from the first to the page after the last."""
    texts = list(pdf_texts(pdf_path))
    first = last = None
    if scope is not MULTILEG:
        # From the page before the first event table, for its heading, to the page after the last.
        caption = re.compile(r"Table \d+: [^.]{0,150}?\(" + scope.prefix + r"[A-Z]+\) Seq")
        hits = [i for i, text in enumerate(texts) if "....." not in text and caption.search(" ".join(text.split()))]
        if not hits:
            raise ExtractionError(f"{scope.where}: no {scope.name} event table found in the PDF")
        # A table runs on past the page of its caption. It repeats its name and column headings on each
        # page it reaches, so the last such page is where the family's tables end.
        return [(index + 1, texts[index]) for index in range(max(hits[0] - 1, 0), min(_last_table_page(texts, scope) + 2, len(texts)))]
    for index, text in enumerate(texts):
        flat = " ".join(text.split())
        # The table of contents has the same headings followed by dot leaders.
        if first is None and re.search(r"5\.2\.1\. Multi-Leg New Order Event (?!\.)", flat) and "....." not in flat:
            first = index
        if first is not None and "Table" in flat and re.search(r"\(ML[A-Z]+\)", flat):
            last = index
    if first is None or last is None:
        raise ExtractionError("Section 5.2 not found in the PDF")
    last = max(last, _last_table_page(texts, scope))
    # One page more: a table can end on the page after its last heading.
    return [(index + 1, texts[index]) for index in range(first, min(last + 2, len(texts)))]


def load_retired_events() -> dict[str, str]:
    """{event code: the date it is retired from} of the event list."""
    with EVENT_TYPES_CSV.open(newline="", encoding="utf-8") as handle:
        return {r["message_type"]: r["retired_from"] for r in csv.DictReader(handle) if (r.get("retired_from") or "").strip()}


def load_event_sections(prefix: str = "ML") -> dict[str, str]:
    """{message type: section} for the events of one family that the pinned version defines, from the event taxonomy.

    A retired event is not among them: it has no table in the pinned version,
    and the section the taxonomy keeps for it is that of the version it was last in.
    """
    with EVENT_TYPES_CSV.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    return {row["message_type"]: row["section"] for row in rows
            if row["message_type"].startswith(prefix) and not (row.get("retired_from") or "").strip()}


def load_multileg_codes() -> set[str]:
    return set(load_event_sections("ML"))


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


def read_csv(path: Path = CSV_PATH) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_csv(rows: list[dict[str, str]], path: Path = CSV_PATH) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


EQUITY_FAMILIES = {
    # family: the identifier and the key date its events' tables require
    "order": ("orderID", "orderKeyDate"),
    "quote": ("quoteID", "quoteKeyDate"),
    "trade": ("tradeID", "tradeKeyDate"),
    "fulfillment": ("fulfillmentID", "fillKeyDate"),
    "allocation": ("allocationID", "allocationKeyDate"),
}
# Fields of an event table that are a sub-table. Their own fields are mapped, on the side-detail tables.
EQUITY_SIDE_PARENTS = {"buyDetails", "sellDetails", "clientDetails", "firmDetails"}
# An event that carries side details without a sub-table of its own, and the event whose
# sub-table its field rows refer to. The Order Fulfillment Amendment table (Section 4.12.3)
# says of clientDetails and firmDetails: "Refer to Fulfillment Side Details in Table 53",
# the sub-table that follows the Order Fulfillment event. A test reads this from the PDF.
EQUITY_SIDE_DETAILS_BY_REFERENCE = {"MEFA": "MEOF"}
EQUITY_TABLE_RE = re.compile(r"^fact_equity_(order|quote|trade|fulfillment|allocation)_(events|sides)$")
# The simple option events (Section 5.1) have the same families but the quote one: v4.2.0 retired the
# option quote events. Their keys have optionID where the equity keys have symbol.
OPTION_FAMILIES = {family: key for family, key in EQUITY_FAMILIES.items() if family != "quote"}
# The Option Order Fulfillment Amendment table (Section 5.1.11.3, PDF p.257) says of clientDetails
# and firmDetails: "Refer to Table 87: Options Fulfillment Side Details", the sub-table that follows
# the Option Order Fulfillment event. A test reads this from the PDF.
OPTION_SIDE_DETAILS_BY_REFERENCE = {"MOFA": "MOOF"}
OPTION_TABLE_RE = re.compile(r"^fact_option_(order|trade|fulfillment|allocation)_(events|sides)$")


def check_equity_field_mapping(rows: list[dict[str, str]]) -> list[str]:
    """The equity rows of the Gold field mapping must agree with the specification, and be complete."""
    return check_family_field_mapping(rows, "equity", EQUITY_FAMILIES, EQUITY_TABLE_RE, EQUITY_SIDE_DETAILS_BY_REFERENCE)


def check_option_field_mapping(rows: list[dict[str, str]]) -> list[str]:
    """The option rows of the Gold field mapping must agree with the specification, and be complete.

    The rows are those of the pinned version: an event it retired has no table,
    no fact admits it, and a mapping row that lists one is reported.
    """
    current = [row for row in rows if not row.get("event_retired")]
    return check_family_field_mapping(current, "option", OPTION_FAMILIES, OPTION_TABLE_RE, OPTION_SIDE_DETAILS_BY_REFERENCE)


def check_family_field_mapping(rows: list[dict[str, str]], product: str, families: dict[str, tuple[str, str]],
                               table_re: re.Pattern, by_reference: dict[str, str]) -> list[str]:
    """The rows of the Gold field mapping for one product (equity or option) must agree with the specification, and be complete.

    Written for the equity events, and the same for the simple option events:

    The equity events fall into five families, by the key their table
    requires, and each family has its own fact (fact_equity_<family>_events).
    A row of a fact names a field of the family's event tables; a row of a
    side-detail table (fact_equity_<family>_sides) names a field of the
    family's side-detail sub-table. Either way the events the row lists must
    be exactly the family's events that carry the field, and required is Y
    only when the Include Key is R on all of them. Every field of every equity
    event table must have a row, except retired and reserved positions and
    the four fields that are themselves a sub-table.
    """
    order: list[str] = []
    top: dict[str, dict[str, str]] = {}
    for row in rows:
        if row["event_code"] not in order:
            order.append(row["event_code"])
        if row["seq"].isdigit():
            top.setdefault(row["event_code"], {})[row["field_name"]] = row["include_key"]
    family_of: dict[str, str] = {}
    problems: list[str] = []
    for code in order:
        found = [f for f, (identifier, key_date) in families.items()
                 if top[code].get(identifier) == "R" and top[code].get(key_date) == "R"]
        if len(found) != 1:
            problems.append(f"{code}: its table carries the key of {found or 'no family'}; expected exactly one")
            continue
        family_of[code] = found[0]
    if problems:
        return problems
    # {(family, "events" or "sides"): {field: {event: include key}}}
    carried: dict[tuple[str, str], dict[str, dict[str, str]]] = {}
    for row in rows:
        if row["field_name"] in KEYLESS_FIELDS:
            continue
        kind = "events" if row["seq"].isdigit() else "sides" if PLACEHOLDER_SEQ_RE.match(row["seq"]) else None
        if kind is None:
            continue  # a row of an aggregated-orders sub-table: kept as reported, under its parent field
        family = family_of[row["event_code"]]
        if kind == "sides" and family not in ("trade", "fulfillment"):
            continue  # the aggregated orders of a quote: kept as reported, under their parent fields
        carried.setdefault((family, kind), {}).setdefault(row["field_name"], {})[row["event_code"]] = row["include_key"]
    for event, source in by_reference.items():
        for fields in carried.get((family_of[event], "sides"), {}).values():
            if source in fields:
                fields[event] = fields[source]
    # An event that has a side-detail field must have side details: its own sub-table, or one it refers to.
    with_sides = {c for fields in list(carried.get(("trade", "sides"), {}).values()) + list(carried.get(("fulfillment", "sides"), {}).values()) for c in fields}
    for code in order:
        if family_of[code] in ("trade", "fulfillment") and EQUITY_SIDE_PARENTS & set(top[code]) and code not in with_sides:
            problems.append(f"{code}: its table has a side-detail field but no side-detail sub-table is known for it")
    mapped: dict[tuple[str, str], set[str]] = {}
    with FIELD_MAPPING_CSV.open(newline="", encoding="utf-8") as handle:
        for line, row in enumerate(csv.DictReader(handle), start=2):
            table = table_re.match(row["gold_table"])
            listed = [c for c in (row.get("cat_event_codes") or "").split(",") if c]
            where = f"{FIELD_MAPPING_CSV.name} line {line} ({row['gold_table']}.{row['gold_column']})"
            if not table:
                if any(c in order for c in listed):
                    problems.append(f"{where}: lists {product} events, but {row['gold_table']} is not {'an' if product[0] in 'aeiou' else 'a'} {product} event fact")
                continue
            key = (table.group(1), table.group(2))
            field = row["cat_json_field"]
            if field not in carried.get(key, {}):
                problems.append(f"{where}: {field} is in no {key[0]} event table" + (" side details" if key[1] == "sides" else ""))
                continue
            mapped.setdefault(key, set()).add(field)
            actual = [c for c in order if c in carried[key][field]]
            if listed != actual:
                problems.append(f"{where}: {field} is carried by {','.join(actual)}, the row lists {','.join(listed)}")
            required = "Y" if all(carried[key][field][c] == "R" for c in actual) else "N"
            if row.get("required") != required:
                problems.append(f"{where}: required should be {required}; Include Keys are {carried[key][field]}")
    for key, fields in sorted(carried.items()):
        for field in fields:
            if field not in mapped.get(key, set()) and not (key[1] == "events" and field in EQUITY_SIDE_PARENTS):
                problems.append(f"{FIELD_MAPPING_CSV.name}: no row maps {field} for fact_{product}_{key[0]}_{key[1]}; "
                                f"it is carried by {','.join(c for c in order if c in fields[field])}")
    return problems


def check_scope(scope: Scope, pdf_path: Path, version: str, write: bool, superseded: list[dict[str, str]] | None = None) -> int:
    """Read one family's tables from the PDF and compare with its extract. Returns 0 or 1.

    superseded is what the pinned version retired or changed, for every
    family: the field mapping is checked against the pinned rows and these.
    """
    tag = "[field-requirements]"
    try:
        rows = extract(section_pages(pdf_path, scope), scope)
    except ExtractionError as error:
        print(f"{tag}[FAIL] {scope.name}: {error}")
        return 1
    sections = load_event_sections(scope.prefix)
    problems = check_shape(rows, set(sections), scope, sections)
    # Before anything is written or compared: was every table read to its end?
    problems += check_last_rows(rows, last_rows_by_headings(pdf_texts(pdf_path)))
    if problems:
        for problem in problems:
            print(f"{tag}[FAIL] {problem}")
        return 1
    events = len({row["event_code"] for row in rows})
    relative = scope.csv_path.relative_to(REPO)

    if write:
        write_csv(rows, scope.csv_path)
        print(f"{tag} wrote {len(rows)} rows for {events} {scope.name} events to {relative}")
        return 0

    if not scope.csv_path.exists():
        print(f"{tag}[FAIL] {relative} is missing; run with --write")
        return 1
    recorded = read_csv(scope.csv_path)
    if recorded != rows:
        key = lambda r: (r["event_code"], r["seq"])  # noqa: E731
        from_pdf = {key(r): r for r in rows}
        from_csv = {key(r): r for r in recorded}
        for k in sorted(set(from_pdf) | set(from_csv)):
            if from_pdf.get(k) != from_csv.get(k):
                print(f"{tag}[FAIL] {k[0]} {k[1]}: PDF {from_pdf.get(k)} / CSV {from_csv.get(k)}")
        print(f"{tag}[FAIL] {relative} does not match the pinned specification")
        return 1
    if scope not in MAPPING_CHECKED:
        print(f"{tag} PASS: {len(rows)} rows for {events} {scope.name} events match CAT IM {version}, {scope.where} "
              f"(the {scope.name} field mapping is not checked against them yet)")
        return 0
    carried = model_rows(rows, superseded or [])
    mapping_problems = {MULTILEG.name: check_field_mapping, EQUITY.name: check_equity_field_mapping, OPTION.name: check_option_field_mapping}[scope.name](carried)
    for problem in mapping_problems:
        print(f"{tag}[FAIL] {problem}")
    if mapping_problems:
        return 1
    print(f"{tag} PASS: {len(rows)} rows for {events} {scope.name} events match CAT IM {version}, {scope.where}")
    return 0


def check_superseded(pdf_path: Path, pins: dict, write: bool) -> list[dict[str, str]] | None:
    """What the pinned version superseded, read from the version before it. None when the record of it is wrong."""
    tag = "[field-requirements]"
    all_pins = json.loads(PINS_FILE.read_text(encoding="utf-8"))
    previous_pin = all_pins.get("cat_im_spec_previous")
    relative = SUPERSEDED_CSV.relative_to(REPO)
    if not previous_pin:
        if SUPERSEDED_CSV.exists():
            print(f"{tag}[FAIL] {relative} exists, and spec_pins.json pins no previous version to read it from")
            return None
        return []
    previous_pdf = REPO / "primary-sources" / previous_pin["filename"]
    if not previous_pdf.exists():
        print(f"{tag}[FAIL] previous specification missing: {previous_pdf.name}")
        return None
    date = pins.get("superseded_from")
    if not date:
        print(f"{tag}[FAIL] spec_pins.json pins a previous version and gives no superseded_from date")
        return None
    found: list[dict[str, str]] = []
    for scope in SCOPES:
        current = extract(section_pages(pdf_path, scope), scope)
        previous = extract(section_pages(previous_pdf, scope), scope)
        problems = check_last_rows(previous, last_rows_by_headings(pdf_texts(previous_pdf)))
        if problems:
            for problem in problems:
                print(f"{tag}[FAIL] {previous_pin['version']}: {problem}")
            return None
        found += superseded_rows(previous, current, previous_pin["version"], date)
    # Every event the pinned version has no table for is one the event list marks retired, from that date.
    retired = load_retired_events()
    gone = {row["event_code"] for row in found if row["change"] == "event_retired"}
    own = {code for code in retired if code[:2] in {scope.prefix for scope in SCOPES}}
    if gone != own or any(retired[code] != date for code in gone):
        print(f"{tag}[FAIL] events without a table in the pinned version are {sorted(gone)}; "
              f"cat_im_event_types.csv marks {sorted(own)} retired from {sorted(set(retired.values()))}")
        return None
    if write:
        write_superseded(found)
        print(f"{tag} wrote {len(found)} superseded rows from {previous_pin['version']} to {relative}")
        return found
    if read_superseded() != found:
        print(f"{tag}[FAIL] {relative} does not match what {pins['version']} supersedes of {previous_pin['version']}; run with --write")
        return None
    counts = {change: sum(1 for row in found if row["change"] == change) for change in ("event_retired", "field_retired", "include_key_changed")}
    print(f"{tag} PASS: {len(found)} rows of {previous_pin['version']} are superseded from {date}: "
          f"{counts['event_retired']} of retired events, {counts['field_retired']} retired fields, "
          f"{counts['include_key_changed']} changed Include Keys")
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--write", action="store_true", help="regenerate the CSVs from the pinned PDF")
    args = parser.parse_args()

    pins = json.loads(PINS_FILE.read_text(encoding="utf-8"))["cat_im_spec"]
    pdf_path = REPO / "primary-sources" / pins["filename"]
    if not pdf_path.exists():
        print(f"[field-requirements][FAIL] pinned specification missing: {pdf_path.name}")
        return 1
    try:
        superseded = check_superseded(pdf_path, pins, args.write)
        if superseded is None:
            return 1
        results = [check_scope(scope, pdf_path, pins["version"], args.write, superseded) for scope in SCOPES]
    except ExtractionError as error:  # a pypdf that is too old, or a change that needs a decision
        print(f"[field-requirements][FAIL] {error}")
        return 1
    return 1 if any(results) else 0


if __name__ == "__main__":
    sys.exit(main())
