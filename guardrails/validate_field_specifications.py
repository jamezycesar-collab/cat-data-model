#!/usr/bin/env python3
"""Field-level guardrail.

The event-code validator (validate_event_taxonomy.py) catches drift in
the LIST of CAT event codes. This validator catches drift one layer
deeper: in the FIELDS of each event.

It checks ddl/gold/06_cat_field_mapping.csv against:

  1. The verified set of CAT event codes in primary-sources/cat_im_event_types.csv.
     Any code referenced in the cat_event_codes column that isn't in the
     verified set = fabrication or typo.

  2. A heuristic check that each cat_json_field name appears somewhere in
     the spec PDF text. The spec uses camelCase field names like
     'firmDesignatedID' or 'eventTimestamp'. Fields not found in the PDF
     are flagged as warnings (could be a misspelling or invented name).

  3. DDL existence: every gold_table in the field mapping must have a
     CREATE TABLE somewhere under ddl/, and every gold_column must exist
     on its table in at least one dialect. This catches the F3.1 (phantom
     table) and F3.2 (missing column) classes that the previous hardcoded
     known_gold_tables list silently allowed. Existing backlog from
     AUDIT_2026_05_04.md is allowlisted in
     guardrails/known_field_mapping_gaps.csv; new violations fail.

This is a heuristic for check #2, not a complete spec-cross-reference.
A future version could parse the per-event Field Specification tables
in the spec PDF (Tables 64+) and compare the precise required-vs-
conditional column. Checks #1 and #3 are exact.

Usage:
  python3 guardrails/validate_field_specifications.py
  python3 guardrails/validate_field_specifications.py --strict
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path

try:
    from pypdf import PdfReader
except ImportError:
    print("ERROR: pypdf is required. Install with: pip install pypdf", file=sys.stderr)
    sys.exit(2)


REPO = Path(__file__).resolve().parents[1]
PINS_FILE = Path(__file__).parent / "spec_pins.json"


def load_verified_event_codes() -> set[str]:
    csv_path = REPO / "primary-sources" / "cat_im_event_types.csv"
    if not csv_path.exists():
        raise FileNotFoundError(f"Verified event types CSV missing: {csv_path}")
    with csv_path.open() as f:
        return {r["message_type"] for r in csv.DictReader(f)}


VERIFIED_CSV = REPO / "ddl" / "gold" / "06_cat_field_mapping.csv"
UNVERIFIED_CSV = REPO / "ddl" / "gold" / "06b_cat_field_mapping_unverified_candidates.csv"
KNOWN_GAPS_CSV = Path(__file__).parent / "known_field_mapping_gaps.csv"

# CREATE TABLE parsing is delegated to guardrails/_ddl_parser.py which uses
# a balanced-paren walker rather than a regex. This is robust to nested
# parens (DECIMAL(38,18), CHECK(...)), per-column COMMENT 'string' clauses,
# parens inside line comments, and SQL escaped quotes.
from _ddl_parser import find_create_tables  # noqa: E402

_COL_NAME_RE = re.compile(r"(\w+)\s+\w")


def load_field_mapping() -> list[dict[str, str]]:
    if not VERIFIED_CSV.exists():
        raise FileNotFoundError(f"Field mapping CSV missing: {VERIFIED_CSV}")
    with VERIFIED_CSV.open() as f:
        return list(csv.DictReader(f))


def load_unverified_candidates() -> list[dict[str, str]]:
    if not UNVERIFIED_CSV.exists():
        return []
    with UNVERIFIED_CSV.open() as f:
        return list(csv.DictReader(f))


def discover_ddl_tables() -> dict[str, set[str]]:
    """Scan ddl/**/*.sql for CREATE TABLE statements across all dialects.

    Returns a dict mapping table_name (lowercased, schema-stripped) to the
    set of column names defined on it (also lowercased). Columns from any
    dialect (Delta, Hive, Fabric Warehouse, Fabric Lakehouse) are merged,
    so a column present in any dialect satisfies the check.
    """
    tables: dict[str, set[str]] = {}
    ddl_root = REPO / "ddl"
    if not ddl_root.exists():
        return tables
    for f in ddl_root.rglob("*.sql"):
        text = f.read_text()
        for tbl_name, body, _body_start, _body_end, _kw in find_create_tables(text):
            tbl = tbl_name.lower()
            cols = tables.setdefault(tbl, set())
            for line in body.splitlines():
                line = line.strip().rstrip(",")
                if not line:
                    continue
                if line.startswith("--"):
                    continue
                if line.upper().startswith(("CONSTRAINT", "PRIMARY", "FOREIGN")):
                    continue
                cm = _COL_NAME_RE.match(line)
                if cm:
                    cols.add(cm.group(1).lower())
    return tables


def load_known_gaps() -> set[tuple[str, str]]:
    """Load (gold_table, gold_column) tuples that are documented backlog.

    These are the 212 violations identified by AUDIT_2026_05_04.md (F3.1
    and F3.2). Allowlisted entries become warnings; everything else is
    an error.
    """
    if not KNOWN_GAPS_CSV.exists():
        return set()
    out: set[tuple[str, str]] = set()
    with KNOWN_GAPS_CSV.open() as f:
        for row in csv.DictReader(f):
            t = (row.get("gold_table") or "").strip().lower()
            c = (row.get("gold_column") or "").strip().lower()
            if t and c:
                out.add((t, c))
    return out


def extract_pdf_text(spec_filename: str) -> str:
    pdf_path = REPO / "primary-sources" / spec_filename
    if not pdf_path.exists():
        raise FileNotFoundError(f"Spec PDF missing: {pdf_path}")
    reader = PdfReader(str(pdf_path))
    return "".join((p.extract_text() or "") for p in reader.pages)


# ---------------------------------------------------------------------------
# File Kind (check 4)
#
# CAT IM Tech Specs v4.1.0r15, Section 6.1.1, Table 143: "File Kind
# Alphanumeric (20) Set to 'OrderEvents'. Case sensitive." And Section 6.1 on
# the Schema Version: "The events within this Technical Specifications are
# assigned to File Kind 'OrderEvents'." Every Industry Member file and event
# has that one kind. Until 2026-12-24 the repository also used OptionEvents,
# Allocations and QuoteEvents, which the specification does not have.
#
# The kind is read from the pinned PDF, not written here, so the check follows
# the specification if a later version names another. CAIS files are named by
# the CAIS specification; 'CAIS' is this repository's own label for them and is
# allowed only on the CAIS tables.
# ---------------------------------------------------------------------------
CAIS_FILE_KIND = "CAIS"
FIELD_MAPPING = REPO / "ddl" / "gold" / "06_cat_field_mapping.csv"
EVENT_TYPE_SEED = REPO / "dlt-pipelines" / "dim_pipelines" / "dlt_dim_event_type.py"
SUBMISSION_GENERATOR = REPO / "ddl" / "gold" / "07_submission_generator.py"
GOLD_DDL_DIR = REPO / "ddl" / "gold"
_FILE_KIND_IN_SPEC = re.compile(r"File Kind\s+Alphanumeric\s*\(20\)\s+Set to\s+[\u2018\u2019'\"](\w+)[\u2018\u2019'\"]")
_QUOTED_NAME = re.compile(r"""['"]([A-Za-z]\w*)['"]""")


def im_file_kinds_in_spec(cat_pdf_text: str) -> set[str]:
    """Every value the CAT IM specification sets the File Kind of a file name to."""
    return set(_FILE_KIND_IN_SPEC.findall(" ".join(cat_pdf_text.split())))


def check_mapping_file_kinds(mappings: list[dict[str, str]], im_kind: str) -> list[str]:
    """Rows of the field mapping whose file kind is not the one their table's files have."""
    errors = []
    for line, row in enumerate(mappings, start=2):
        table, kind = (row.get("gold_table") or "").strip(), (row.get("cat_submission_file_type") or "").strip()
        expected = CAIS_FILE_KIND if table.startswith("fact_cais_") else im_kind
        if kind != expected:
            errors.append(
                f"06_cat_field_mapping.csv:{line} ({table}.{row.get('gold_column', '')}) has "
                f"cat_submission_file_type {kind!r}; the File Kind of its file is {expected!r}")
    return errors


def _assigned_literals(source: str, name: str) -> set[str]:
    """Quoted names in the statement that assigns `name`, or uses it as its target, at any depth."""
    import ast
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        targets = getattr(node, "targets", None) or ([node.target] if isinstance(node, ast.AnnAssign) else [])
        if any(getattr(t, "id", None) == name for t in targets) and getattr(node, "value", None) is not None:
            found |= {n.value for n in ast.walk(node.value) if isinstance(n, ast.Constant) and isinstance(n.value, str)}
    return found


def check_seed_file_kinds(source: str, im_kind: str) -> list[str]:
    """The event-type seed gives every event the Industry Member file kind, and its rule allows no other."""
    errors = []
    assigned = _assigned_literals(source, "file_type") | _assigned_literals(source, "CAT_IM_FILE_KIND")
    if assigned != {im_kind}:
        errors.append(
            f"dlt_dim_event_type.py seeds submission_file_type with {sorted(assigned)}; every Industry Member "
            f"event is of File Kind {im_kind!r}")
    for rule in re.findall(r"submission_file_type IN \(([^)]*)\)", source):
        allowed = set(_QUOTED_NAME.findall(rule))
        if not allowed <= {im_kind, CAIS_FILE_KIND}:
            errors.append(
                f"dlt_dim_event_type.py allows submission_file_type {sorted(allowed - {im_kind, CAIS_FILE_KIND})}, "
                f"which the specification does not have")
    return errors


def check_generator_file_kinds(source: str, im_kind: str) -> list[str]:
    """The submission generator names Industry Member files with the one File Kind and knows no other."""
    errors = []
    constant = _assigned_literals(source, "CAT_IM_FILE_KIND")
    if constant != {im_kind}:
        errors.append(f"07_submission_generator.py sets CAT_IM_FILE_KIND to {sorted(constant)}; the File Kind is {im_kind!r}")
    stray = {name for name in _QUOTED_NAME.findall(source) if re.fullmatch(r"[A-Z][A-Za-z]*Events|Allocations", name)} - {im_kind}
    if stray:
        errors.append(
            f"07_submission_generator.py names the file kinds {sorted(stray)}, which the specification does not have")
    if "{file_kind}" not in "".join(_assigned_literals(source, "FILE_NAME_TEMPLATE")):
        errors.append("07_submission_generator.py: FILE_NAME_TEMPLATE has no File Kind, which Table 143 requires in a file name")
    return errors


def check_comment_file_kinds(ddl_texts: dict[str, str], im_kind: str) -> list[str]:
    """Column comments on submission_file_type list only file kinds that exist."""
    errors = []
    for name, text in sorted(ddl_texts.items()):
        for number, line in enumerate(text.splitlines(), start=1):
            found = re.search(r"\bsubmission_file_type\b.*COMMENT\s+'([^']*)'", line)
            if not found or "|" not in found.group(1):
                continue
            listed = {part.strip() for part in found.group(1).split("|")}
            if not listed <= {im_kind, CAIS_FILE_KIND}:
                errors.append(
                    f"{name}:{number} lists the file kinds {sorted(listed - {im_kind, CAIS_FILE_KIND})} for "
                    f"submission_file_type, which the specification does not have")
    return errors


def check_file_kinds(cat_pdf_text: str, mappings: list[dict[str, str]]) -> list[str]:
    """Every use of a file kind in the repository against the one the pinned specification gives."""
    kinds = im_file_kinds_in_spec(cat_pdf_text)
    if len(kinds) != 1:
        return [f"the pinned CAT IM specification sets the File Kind of a file name to {sorted(kinds)}; "
                f"expected exactly one value (Section 6.1.1, Table 143)"]
    im_kind = next(iter(kinds))
    ddl = {path.name: path.read_text(encoding="utf-8") for path in sorted(GOLD_DDL_DIR.glob("*.sql"))}
    return (
        check_mapping_file_kinds(mappings, im_kind)
        + check_seed_file_kinds(EVENT_TYPE_SEED.read_text(encoding="utf-8"), im_kind)
        + check_generator_file_kinds(SUBMISSION_GENERATOR.read_text(encoding="utf-8"), im_kind)
        + check_comment_file_kinds(ddl, im_kind)
    )


# ---------------------------------------------------------------------------
# Number and Date fields (check 5)
#
# CAT IM Tech Specs v4.1.0r15, Table 3: Price, Real Quantity, Whole Quantity,
# Unsigned and Date are JSON NUMBERs, each with its own limits, and "values
# that fail validation will be rejected". The submission generator writes a
# field as a NUMBER only if it knows the field's CAT data type, from its
# CAT_NUMBER_FIELDS and CAT_DATE_FIELDS. This check keeps those two tables
# true: every field the mapping gives a numeric or date Gold type must be in
# one of them, and the type given there must be the one the pinned PDF gives
# the field, in every table that carries it.
# ---------------------------------------------------------------------------
NUMERIC_GOLD_TYPES = {"DECIMAL", "BIGINT", "INT", "DOUBLE", "FLOAT"}
DATE_GOLD_TYPES = {"DATE"}
_NUMBER_TYPE_IN_SPEC = r"(Price|Real Quantity|Whole Quantity|Unsigned|Integer|Date|Numeric ?\(\d+, ?\d+\))"


def number_types_in_spec(cat_pdf_text: str, field: str) -> set[str]:
    """Every number or date data type the specification's field tables give a field."""
    flat = " ".join(cat_pdf_text.split())
    return set(re.findall(rf"(?<![A-Za-z]){re.escape(field)} {_NUMBER_TYPE_IN_SPEC}(?![A-Za-z])", flat))


def _literal(source: str, name: str):
    """The value of a module-level literal of a Python source, or of frozenset({...})."""
    import ast
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == name:
            value = node.value
            if isinstance(value, ast.Call) and getattr(value.func, "id", None) == "frozenset":
                if not value.args:
                    return set()
                value = value.args[0]
            return ast.literal_eval(value)
    return None


def check_number_fields(cat_pdf_text: str, mappings: list[dict[str, str]], generator_source: str,
                        previous_pdf_text: str = "") -> list[str]:
    """The generator's tables of number and date fields against the mapping and the pinned specification.

    A field the pinned version has retired from every table that carried it
    has no data type there any more. The model keeps it for the records
    reported before, so its type is read from the version before, where
    spec_pins.json pins one (previous_pdf_text).
    """
    def source_of(field: str) -> str:
        return cat_pdf_text if number_types_in_spec(cat_pdf_text, field) or not previous_pdf_text else previous_pdf_text
    numbers = _literal(generator_source, "CAT_NUMBER_FIELDS")
    dates = _literal(generator_source, "CAT_DATE_FIELDS")
    unsettled = _literal(generator_source, "CAT_UNSETTLED_NUMBER_FIELDS")
    superseded = _literal(generator_source, "CAT_SUPERSEDED_NUMBER_TYPES") or {}
    if not isinstance(numbers, dict) or dates is None or not isinstance(unsettled, dict):
        return ["07_submission_generator.py does not define CAT_NUMBER_FIELDS, CAT_DATE_FIELDS and "
                "CAT_UNSETTLED_NUMBER_FIELDS as literals"]
    declared = {**numbers, **{field: "Date" for field in dates}}
    errors = []
    flat_spec = " ".join((cat_pdf_text + " " + previous_pdf_text).split())
    # A superseded type is allowed beside a field's own only while the specification both still shows it
    # somewhere and says, in the words quoted, that the field was changed away from it.
    for field, (old_type, change) in sorted(superseded.items()):
        if field not in declared:
            errors.append(f"07_submission_generator.py names a superseded type for {field}, which it does not type")
        if " ".join(change.split()) not in flat_spec:
            errors.append(
                f"07_submission_generator.py says the specification changed {field} with the words {change!r}; "
                f"the pinned specification does not contain them")
        if old_type not in number_types_in_spec(source_of(field), field):
            errors.append(
                f"07_submission_generator.py names {old_type!r} as a superseded type of {field}; no table of the "
                f"specification its type is read from shows it any more, so the entry should be removed")
    # A field may be held back as unsettled only while the specification really gives it more than one
    # type, and exactly the types listed. Once the specification agrees with itself, it must be typed.
    for field, types in sorted(unsettled.items()):
        in_spec = number_types_in_spec(source_of(field), field)
        if field in declared:
            errors.append(f"07_submission_generator.py lists {field} both as typed and as unsettled")
        if in_spec != set(types) or len(in_spec) < 2:
            errors.append(
                f"07_submission_generator.py holds {field} back as having the data types {sorted(types)}; the pinned "
                f"specification gives it {sorted(in_spec) or 'no number or date type'}")
    mapped: dict[str, str] = {}
    for row in mappings:
        if (row.get("gold_table") or "").startswith("fact_cais_"):
            continue
        gold_type = (row.get("data_type") or "").strip().upper()
        if gold_type in NUMERIC_GOLD_TYPES | DATE_GOLD_TYPES:
            mapped[(row.get("cat_json_field") or "").strip()] = gold_type
    for field, gold_type in sorted(mapped.items()):
        if field in unsettled:
            continue
        if field not in declared:
            errors.append(
                f"{field} is a {gold_type} in 06_cat_field_mapping.csv, and 07_submission_generator.py does not give its "
                f"CAT data type, so it cannot be written as a JSON NUMBER")
        elif (gold_type in DATE_GOLD_TYPES) != (declared[field] == "Date"):
            errors.append(
                f"{field} is a {gold_type} in 06_cat_field_mapping.csv and a {declared[field]} in 07_submission_generator.py")
    for field, cat_type in sorted(declared.items()):
        in_spec = number_types_in_spec(source_of(field), field)
        if field in superseded:
            in_spec = in_spec - {superseded[field][0]}
        if in_spec != {cat_type}:
            errors.append(
                f"07_submission_generator.py gives {field} the CAT data type {cat_type!r}; the pinned specification "
                f"gives it {sorted(in_spec) or 'no number or date type'}")
    return errors


# ----- Check 6: Name/Value Pairs attributes and order types -----
#
# The submission generator writes timeInForce and handlingInstructions as JSON
# objects, and gives the Value of each Non-Boolean attribute the JSON form of
# its data type. Those types are in Appendix G: Data Dictionary of the pinned
# CAT IM specification, under "Allowed Values (Non-Boolean)", each entry ending
# "Data Type: <type>". The generator also refuses every order type but the
# ones the Data Dictionary allows for orderType. Both tables are read here
# from the PDF and compared with the generator's.
ATTRIBUTE_TYPE = (r"Price|Real Quantity|Whole Quantity|Unsigned|Date|Timestamp|Array|"
                  r"Alphanumeric \(\d+\)|Text \(?\d+\)?")


def name_value_types_in_spec(cat_pdf_text: str, field: str) -> dict[str, str]:
    """{Non-Boolean attribute: data type} of a Name/Value Pairs field, from its Data Dictionary entry."""
    import re
    flat = " ".join(cat_pdf_text.split())
    entry = flat.rfind(f"{field} Name/Value Pairs ")        # the Data Dictionary follows the event tables
    if entry < 0:
        return {}
    heading = re.compile(r"Allowed Values \(Non- ?Boolean\) ").search(flat, entry)
    if not heading:
        return {}
    found: dict[str, str] = {}
    position = heading.end()
    # Each entry is a Name, its description, and "Data Type: <type>". A page break puts the page's
    # heading inside a description; that heading says "Data Type Description", without the colon.
    one = re.compile(r"(\w+) (?:(?!Data Type:).){0,900}?Data Type: (" + ATTRIBUTE_TYPE + r")(?= |$)")
    while True:
        match = one.match(flat, position)
        if not match:
            return found
        found[match.group(1)] = match.group(2)
        position = match.end() + 1


def order_types_in_spec(cat_pdf_text: str) -> list[str]:
    """The Allowed Values of orderType, from its Data Dictionary entry."""
    flat = " ".join(cat_pdf_text.split())
    marker = "orderType Choice The type of order being submitted. Allowed Values "
    entry = flat.rfind(marker)
    if entry < 0:
        return []
    codes = []
    for token in flat[entry + len(marker):].split(" "):
        if token[:1].islower():                 # the next field of the Data Dictionary
            break
        if token.isupper() and token.isalnum():
            codes.append(token)
    return codes


def check_structured_fields(cat_pdf_text: str, generator_source: str) -> list[str]:
    """The generator's Name/Value attribute types and order types against the pinned specification."""
    errors: list[str] = []
    declared = _literal(generator_source, "CAT_NAME_VALUE_FIELDS")
    if not isinstance(declared, dict) or not declared:
        return ["07_submission_generator.py no longer defines CAT_NAME_VALUE_FIELDS as a literal"]
    for field, attributes in sorted(declared.items()):
        in_spec = name_value_types_in_spec(cat_pdf_text, field)
        if not in_spec:
            errors.append(f"{field}: the pinned specification's Data Dictionary has no Non-Boolean attributes for it")
            continue
        # "Text 16" in the Data Dictionary is Text (16).
        def same(a: str, b: str) -> bool:
            return a.replace("(", "").replace(")", "") == b.replace("(", "").replace(")", "")
        for name in sorted(set(attributes) | set(in_spec)):
            if name not in attributes:
                errors.append(
                    f"{field}: the specification gives the attribute {name} a value of type {in_spec[name]}; "
                    f"07_submission_generator.py would write it as a Boolean attribute")
            elif name not in in_spec:
                errors.append(f"{field}: 07_submission_generator.py gives {name} a value; the specification does not")
            elif not same(attributes[name], in_spec[name]):
                errors.append(
                    f"{field}: 07_submission_generator.py gives {name} the type {attributes[name]!r}; "
                    f"the specification gives it {in_spec[name]!r}")
    single = _literal(generator_source, "CAT_SINGLE_ATTRIBUTE_FIELDS") or set()
    for field in sorted(single - set(declared)):
        errors.append(f"07_submission_generator.py limits {field} to one attribute, and does not write it as Name/Value Pairs")
    types = _literal(generator_source, "CAT_ORDER_TYPES")
    in_spec = order_types_in_spec(cat_pdf_text)
    if not in_spec:
        errors.append("The pinned specification's Data Dictionary entry for orderType was not found")
    elif list(types or ()) != in_spec:
        errors.append(
            f"07_submission_generator.py allows the order types {list(types or ())}; "
            f"the specification's Allowed Values for orderType are {in_spec}")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--strict", action="store_true",
                        help="Fail on warnings as well as errors.")
    args = parser.parse_args()

    if not PINS_FILE.exists():
        print(f"ERROR: pin file missing: {PINS_FILE}", file=sys.stderr)
        return 2
    pins = json.loads(PINS_FILE.read_text())

    errors: list[str] = []
    warnings: list[str] = []

    # ----- Load inputs -----
    try:
        verified_codes = load_verified_event_codes()
    except FileNotFoundError as e:
        errors.append(str(e))
        verified_codes = set()
    try:
        mappings = load_field_mapping()
    except FileNotFoundError as e:
        errors.append(str(e))
        mappings = []

    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
        return 1

    # Build PDF text once - both CAT IM and CAIS specs, since field mappings
    # may reference fields from either.
    cat_pin = pins["cat_im_spec"]
    cais_pin = pins["cais_spec"]
    try:
        cat_pdf_text = extract_pdf_text(cat_pin["filename"])
    except FileNotFoundError as e:
        errors.append(str(e))
        cat_pdf_text = ""
    try:
        cais_pdf_text = extract_pdf_text(cais_pin["filename"])
    except FileNotFoundError as e:
        errors.append(str(e))
        cais_pdf_text = ""
    combined_text = cat_pdf_text + "\n" + cais_pdf_text

    # ----- Check 1: cat_event_codes references real codes -----
    rows_with_bad_codes: list[tuple[int, str, list[str]]] = []
    for i, row in enumerate(mappings, start=2):  # +2 for 1-indexed + header
        codes_field = (row.get("cat_event_codes") or "").strip()
        if codes_field in ("", "ALL"):
            continue
        codes = [c.strip() for c in codes_field.split(",") if c.strip()]
        bad = [c for c in codes if c not in verified_codes]
        if bad:
            rows_with_bad_codes.append((i, row.get("gold_column", ""), bad))

    if rows_with_bad_codes:
        for line, col, bad in rows_with_bad_codes:
            errors.append(
                f"06_cat_field_mapping.csv:{line} (gold_column={col!r}) "
                f"references non-existent event codes: {bad}"
            )

    # ----- Check 2: each cat_json_field appears in the spec text -----
    # Common field-name pattern in CAT spec is camelCase, sometimes with digits.
    # Generic ASCII names like "OrderEvents", "Allocations" are file types,
    # not field names.
    skip_fields = {
        "ALL", "OrderEvents", "CAIS", "recordType",  # recordType is per-CAIS-row, not per-event
    }
    missing_fields: list[tuple[int, str, str]] = []
    for i, row in enumerate(mappings, start=2):
        field = (row.get("cat_json_field") or "").strip()
        if not field or field in skip_fields:
            continue
        if not re.match(r"^[a-zA-Z][a-zA-Z0-9]*$", field):
            # Compound field names with delimiters - skip; not directly grep-able
            continue
        # Look for the field name as a standalone token in either spec PDF
        if not re.search(rf"\b{re.escape(field)}\b", combined_text):
            missing_fields.append((i, row.get("gold_column", ""), field))

    if missing_fields:
        for line, col, field in missing_fields:
            warnings.append(
                f"06_cat_field_mapping.csv:{line} (gold_column={col!r}) "
                f"references CAT JSON field {field!r} not found in spec text. "
                f"Could be a fabrication or a CAIS-only field. Verify manually."
            )

    # ----- Check 3: gold_table and gold_column values resolve in DDL -----
    #
    # Replaces the previous hardcoded known_gold_tables set with DDL
    # introspection. Closes audit findings F3.1 (phantom tables) and F3.2
    # (missing columns) by making them detectable.
    #
    # The 212 existing violations from AUDIT_2026_05_04.md are listed in
    # guardrails/known_field_mapping_gaps.csv as documented backlog. New
    # violations (table/column not in DDL AND not in allowlist) become
    # errors and fail the validator.
    ddl_tables = discover_ddl_tables()
    allowlist = load_known_gaps()

    phantom_table_violations: list[tuple[int, str, str]] = []
    missing_column_violations: list[tuple[int, str, str]] = []
    backlog_table: list[tuple[int, str, str]] = []
    backlog_column: list[tuple[int, str, str]] = []

    for i, row in enumerate(mappings, start=2):
        t = (row.get("gold_table") or "").strip().lower()
        c = (row.get("gold_column") or "").strip().lower()
        if not t or not c:
            continue
        if t not in ddl_tables:
            if (t, c) in allowlist:
                backlog_table.append((i, t, c))
            else:
                phantom_table_violations.append((i, t, c))
        elif c not in ddl_tables[t]:
            if (t, c) in allowlist:
                backlog_column.append((i, t, c))
            else:
                missing_column_violations.append((i, t, c))

    for line, t, c in phantom_table_violations:
        errors.append(
            f"06_cat_field_mapping.csv:{line} references gold_table {t!r} "
            f"(column {c!r}) that has no CREATE TABLE in any DDL file. "
            f"Either add the DDL or add this row to "
            f"guardrails/known_field_mapping_gaps.csv as documented backlog."
        )
    for line, t, c in missing_column_violations:
        errors.append(
            f"06_cat_field_mapping.csv:{line} references column {t}.{c!r} "
            f"not found on the table in any dialect. Either add the column "
            f"to the DDL or add this row to "
            f"guardrails/known_field_mapping_gaps.csv as documented backlog."
        )
    if backlog_table:
        warnings.append(
            f"{len(backlog_table)} field-mapping rows reference phantom "
            f"gold_tables (allowlisted as backlog per F3.1)."
        )
    if backlog_column:
        warnings.append(
            f"{len(backlog_column)} field-mapping rows reference missing "
            f"gold_columns (allowlisted as backlog per F3.2)."
        )

    # ----- Check 4: every file kind is the one the specification gives -----
    if cat_pdf_text:
        errors.extend(check_file_kinds(cat_pdf_text, mappings))

    # ----- Check 5: the generator knows the CAT data type of every number and date field -----
    if cat_pdf_text:
        previous_pin = pins.get("cat_im_spec_previous")
        try:
            previous_text = extract_pdf_text(previous_pin["filename"]) if previous_pin else ""
        except FileNotFoundError as e:
            errors.append(str(e))
            previous_text = ""
        errors.extend(check_number_fields(cat_pdf_text, mappings, SUBMISSION_GENERATOR.read_text(encoding="utf-8"), previous_text))

    # ----- Check 6: Name/Value Pairs attributes and order types match the pinned specification -----
    if cat_pdf_text:
        errors.extend(check_structured_fields(cat_pdf_text, SUBMISSION_GENERATOR.read_text(encoding="utf-8")))

    # ----- Also count unverified candidates (informational only) -----
    candidates = load_unverified_candidates()

    # ----- Report -----
    print(f"Verified field mapping rows:   {len(mappings)}")
    print(f"Unverified candidate rows:     {len(candidates)}")
    print(f"Verified CAT event codes:      {len(verified_codes)}")
    print(f"Errors:   {len(errors)}")
    print(f"Warnings: {len(warnings)}")
    print()
    for e in errors:
        print(f"ERROR: {e}\n")
    for w in warnings:
        print(f"WARN:  {w}\n")

    if errors:
        return 1
    if warnings and args.strict:
        return 1
    print("PASS - field mappings reference verified codes.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
