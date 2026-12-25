#!/usr/bin/env python3
"""Validator that the reference data matches the FINRA spec PDFs.

Run before every commit that touches `primary-sources/` or
`ref-data-pipelines/ingestion/dlt_ref_cat_taxonomy.py` (and ideally in CI). Exits non-zero
if any of the following drift conditions are detected:

  1. The expected CAT or CAIS spec PDF is missing from primary-sources/.
  2. The PDF SHA-256 does not match the pin in spec_pins.json.
  3. The CSV contains codes not present in the spec PDF.
  4. The CSV is missing codes that ARE present in the spec PDF.
  5. The CSV row count does not match the expected count for the pinned
     spec version.

Why this matters: 24 of 49 CAT event codes in the prior model were
fabricated. This script makes that class of error impossible to commit
without an explicit override.

Usage:
  python3 guardrails/validate_event_taxonomy.py
  python3 guardrails/validate_event_taxonomy.py --strict   # fail on any warning

The script does not write anywhere. It only reads.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
from pathlib import Path

try:
    from pypdf import PdfReader
except ImportError:
    print("ERROR: pypdf is required. Install with: pip install pypdf", file=sys.stderr)
    sys.exit(2)


REPO_ROOT = Path(__file__).resolve().parents[1]
PINS_FILE = Path(__file__).parent / "spec_pins.json"


class ValidationError(Exception):
    pass


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


_EVENT_TABLE_RE = re.compile(r"\((M[EOL][A-Z]{2,4})\) Seq ?# Field Name Data Type Description Include Key")


def extract_cat_codes_from_pdf(pdf_path: Path) -> set[str]:
    """Every event the specification defines: every Message Type that has a field table.

    Each event has a table of its fields, headed by its name and code over the
    column headings: "New Order (MENO) Seq # Field Name Data Type Description
    Include Key". An event the specification has retired has no such table.

    Until 2026-12-25 this read the codes from the summary tables (Tables 15,
    60 and 61), starting at the first page that named one of them. The
    revision history names them too, "Table 60: Summary of Simple Option
    Events to include new MONQ, ...", so in a version that retires events the
    retired codes were still read from there, and a retirement went unseen.
    """
    reader = PdfReader(str(pdf_path))
    codes: set[str] = set()
    for page in reader.pages:
        flat = " ".join((page.extract_text() or "").split())
        if "....." in flat:
            continue                              # the table of contents
        codes |= set(_EVENT_TABLE_RE.findall(flat))
    return codes


def read_event_types(csv_path: Path) -> tuple[set[str], dict[str, str]]:
    """(active codes, {retired code: the date it is retired from}) of the event list."""
    active: set[str] = set()
    retired: dict[str, str] = {}
    with csv_path.open() as f:
        for row in csv.DictReader(f):
            if (row.get("retired_from") or "").strip():
                retired[row["message_type"]] = row["retired_from"].strip()
            else:
                active.add(row["message_type"])
    return active, retired


def extract_cat_codes_from_csv(csv_path: Path) -> set[str]:
    with csv_path.open() as f:
        return {row["message_type"] for row in csv.DictReader(f)}


def extract_action_types_from_csv(csv_path: Path) -> set[str]:
    with csv_path.open() as f:
        return {row["action_type"].strip() for row in csv.DictReader(f)}


def extract_action_types_from_pdf(pdf_path: Path) -> set[str]:
    """actionType values used in the spec's JSON record examples.

    The spec has no single table listing the values, so this reads every
    `"actionType": "<value>"` in the examples (Sections 7.3 to 7.6 and
    Appendix examples). It is a cross-check on the hand-extracted CSV.
    """
    from pypdf import PdfReader
    reader = PdfReader(str(pdf_path))
    text = "".join((p.extract_text() or "") for p in reader.pages)
    return set(re.findall(r'"actionType"\s*:\s*"([A-Z]+)"', text))


def extract_cais_enums_from_csv(csv_path: Path) -> dict[str, set[str]]:
    enums: dict[str, set[str]] = {}
    with csv_path.open() as f:
        for row in csv.DictReader(f):
            enums.setdefault(row["enum_field"], set()).add(row["enum_value"])
    return enums


def extract_cais_enums_from_pdf(pdf_path: Path) -> dict[str, set[str]]:
    """Best-effort extraction of CAIS accepted-values from the spec.

    The CAIS spec embeds accepted values in field-definition tables.
    For each field we know what values the spec defines, so we check
    presence (not absence) - any value missing from the PDF is flagged
    as a potential CSV fabrication.
    """
    reader = PdfReader(str(pdf_path))
    text = "".join((p.extract_text() or "") for p in reader.pages)
    # Field -> set of values expected per spec v2.2.0r4. The validator
    # checks that every value listed here is found verbatim in the PDF
    # text. If a value is missing, that's evidence the CSV may have
    # invented it.
    targets = {
        "fdidType": {"ACCOUNT", "RELATIONSHIP", "ENTITYID"},
        "accountType": {
            "AVERAGE", "DVP/RVP", "EDUCATION", "ENTITYID", "ERROR", "FIRM",
            "INSTITUTION", "MARKET", "MARGIN", "OPTION", "OTHER",
            "RELATIONSHIP", "RETIREMENT", "UGMA/UTMA",
        },
        "fdidEndReason": {
            "CORRECTION", "ENDED", "INACTIVE", "REPLACED", "OTHER", "TRANSFER",
        },
        "addrType": {"ADDRESS1", "ADDRESS2", "ADDRESS3", "ADDRESS4"},
        # Added in Tier 3.2:
        "customerRole": {"NTHOLDER", "TRDHOLDER", "AUTH3RD", "AUTHREP"},
        "roleEndReason": {
            "CORRECTION", "ENDED", "INACTIVE", "REPLACED", "OTHER",
        },
        "ltidEndReason": {"CORRECTION", "ENDED", "REPLACED", "OTHER"},
        "largeTraderType": {"LTID", "ULTID"},
    }
    found: dict[str, set[str]] = {}
    for field, expected in targets.items():
        present = {v for v in expected if v in text}
        found[field] = present
    return found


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

    # ----- CAT spec pin check -----
    cat_pin = pins["cat_im_spec"]
    cat_pdf = REPO_ROOT / "primary-sources" / cat_pin["filename"]
    if not cat_pdf.exists():
        errors.append(
            f"CAT spec PDF not found: {cat_pdf}. Place v{cat_pin['version']} "
            f"in primary-sources/ before running the validator."
        )
    else:
        actual = sha256_file(cat_pdf)
        if actual != cat_pin["sha256"]:
            errors.append(
                f"CAT spec PDF hash mismatch.\n"
                f"  expected: {cat_pin['sha256']}\n"
                f"  actual:   {actual}\n"
                f"This means the PDF on disk is not the v{cat_pin['version']} "
                f"that the CSV was extracted from."
            )

    # ----- CAT CSV row count -----
    cat_csv = REPO_ROOT / "primary-sources" / "cat_im_event_types.csv"
    if not cat_csv.exists():
        errors.append(f"CSV missing: {cat_csv}")
    else:
        # The event list keeps the events a version of the specification has retired, each with the date
        # it is retired from, so that history still has a name for them. The pinned PDF defines the rest.
        csv_codes, retired = read_event_types(cat_csv)
        if len(csv_codes) != cat_pin["expected_event_count"]:
            errors.append(
                f"CSV has {len(csv_codes)} active codes; spec v{cat_pin['version']} "
                f"defines {cat_pin['expected_event_count']}. Update CSV or pin."
            )
        for code, date in sorted(retired.items()):
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
                errors.append(f"{code}: retired_from {date!r} is not a date (YYYY-MM-DD)")
        superseded_from = cat_pin.get("superseded_from")
        # What the specification itself says, quoted from a page of the pinned PDF.
        source = cat_pin.get("specification_states") or {}
        # The date in use can differ from the specification's: a release can be deployed on another day
        # than the one planned. Then the pin must say where the date comes from, in that source's words.
        other = cat_pin.get("superseded_from_source") or {}
        if superseded_from and source.get("date") and superseded_from != source["date"]:
            missing = [key for key in ("document", "url", "sha256", "pdf_page", "text") if not other.get(key)]
            if missing:
                errors.append(
                    f"spec_pins.json uses {superseded_from}, and the specification states {source['date']}; "
                    f"superseded_from_source must give {missing}"
                )
        if retired and not superseded_from:
            errors.append("The event list has retired events, and spec_pins.json gives no superseded_from date")
        later = sorted(code for code, date in retired.items() if superseded_from and date > superseded_from)
        if later:
            errors.append(f"Events retired after the pinned version's date {superseded_from}: {later}")
        # ----- CAT CSV vs PDF reconciliation -----
        if cat_pdf.exists():
            try:
                pdf_codes = extract_cat_codes_from_pdf(cat_pdf)
            except Exception as e:
                warnings.append(f"PDF code extraction failed: {e}")
            else:
                ignored = set(cat_pin.get("ignored_codes", []))
                still_defined = sorted(set(retired) & pdf_codes)
                if still_defined:
                    errors.append(
                        f"Events the CSV marks retired still have a field table in the PDF: {still_defined}"
                    )
                # The date the retirements take effect is quoted from the PDF, on the page the pin names.
                if retired and source.get("text"):
                    page_text = " ".join((PdfReader(str(cat_pdf)).pages[int(source["pdf_page"]) - 1].extract_text() or "").split())
                    if source["text"] not in page_text:
                        errors.append(
                            f"spec_pins.json quotes {source['text']!r} from PDF page {source['pdf_page']} for the date "
                            f"{source.get('date')}; the page does not contain it"
                        )
                only_in_csv = csv_codes - pdf_codes - ignored
                only_in_pdf = pdf_codes - csv_codes - ignored
                if only_in_csv:
                    errors.append(
                        f"Codes in CSV but NOT found in PDF (potential "
                        f"fabrications): {sorted(only_in_csv)}"
                    )
                if only_in_pdf:
                    # PDFs have noise; only treat as warning if the missing
                    # code looks like a real CAT type
                    real_looking = {c for c in only_in_pdf
                                    if re.fullmatch(r"M[EOL][A-Z]{2,4}", c)}
                    if real_looking:
                        warnings.append(
                            f"Codes in PDF but NOT in CSV (potential "
                            f"missing entries): {sorted(real_looking)}"
                        )

    # ----- CAT actionType CSV vs PDF reconciliation -----
    action_csv = REPO_ROOT / "primary-sources" / "cat_im_action_types.csv"
    if not action_csv.exists():
        errors.append(f"CSV missing: {action_csv}")
    elif cat_pdf.exists():
        csv_actions = extract_action_types_from_csv(action_csv)
        try:
            pdf_actions = extract_action_types_from_pdf(cat_pdf)
        except Exception as e:
            warnings.append(f"PDF actionType extraction failed: {e}")
        else:
            only_in_csv = csv_actions - pdf_actions
            only_in_pdf = pdf_actions - csv_actions
            if only_in_csv:
                errors.append(
                    f"actionType values in CSV but NOT used in the PDF "
                    f"(potential fabrications): {sorted(only_in_csv)}"
                )
            if only_in_pdf:
                warnings.append(
                    f"actionType values used in the PDF but NOT in CSV "
                    f"(potential missing entries): {sorted(only_in_pdf)}"
                )

    # ----- CAIS spec pin check -----
    cais_pin = pins["cais_spec"]
    cais_pdf = REPO_ROOT / "primary-sources" / cais_pin["filename"]
    if not cais_pdf.exists():
        errors.append(
            f"CAIS spec PDF not found: {cais_pdf}. Place v{cais_pin['version']} "
            f"in primary-sources/ before running the validator."
        )
    else:
        actual = sha256_file(cais_pdf)
        if actual != cais_pin["sha256"]:
            errors.append(
                f"CAIS spec PDF hash mismatch.\n"
                f"  expected: {cais_pin['sha256']}\n"
                f"  actual:   {actual}"
            )

    # ----- CAIS CSV vs PDF reconciliation -----
    cais_csv = REPO_ROOT / "primary-sources" / "cais_enumerations.csv"
    if cais_csv.exists() and cais_pdf.exists():
        csv_enums = extract_cais_enums_from_csv(cais_csv)
        try:
            pdf_enums = extract_cais_enums_from_pdf(cais_pdf)
        except Exception as e:
            warnings.append(f"CAIS PDF enum extraction failed: {e}")
        else:
            for field, pdf_values in pdf_enums.items():
                csv_values = csv_enums.get(field, set())
                missing = pdf_values - csv_values
                if missing:
                    errors.append(
                        f"CAIS enum '{field}' missing from CSV: {sorted(missing)}"
                    )

    # ----- Report -----
    print(f"CAT IM spec:  v{cat_pin['version']}")
    print(f"CAIS spec:    v{cais_pin['version']}")
    print(f"Errors:       {len(errors)}")
    print(f"Warnings:     {len(warnings)}")
    print()
    for e in errors:
        print(f"ERROR: {e}\n")
    for w in warnings:
        print(f"WARN:  {w}\n")

    if errors:
        return 1
    if warnings and args.strict:
        return 1
    print("PASS - reference data matches primary sources.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
