#!/usr/bin/env python3
"""Extract the pinned published code lists into CSVs under primary-sources/.

primary-sources/code_list_pins.json names each published file by URL and
SHA-256. The published files are not kept in the repository. This script reads
them from a folder you give it, refuses any file whose checksum differs from
its pin, and writes the extracted CSVs. Reference data is extracted, not
authored: nothing in the CSVs comes from anywhere but those files.

  iso20275_elf_codes.csv        one row per ISO 20275 entity legal form code
  fpml_day_count_fraction.csv   one row per FpML day-count-fraction code
  fix44_code_sets.csv           one row per FIX 4.4 code of tags 21, 40 and 59
  fix42_code_sets.csv           the same for FIX 4.2, with the version each code was added in
  fixlatest_code_sets.csv       the same for FIX Latest, with the versions each code was added
                                and deprecated in
  fix_field_names.csv           tag number and name of every FIX Latest field
  fix42_field_names.csv         the same for FIX 4.2, for names that later versions changed

Usage:
  python3 scripts/extract_code_lists.py --sources DIR   extract from the pinned files in DIR
  python3 scripts/extract_code_lists.py --check         verify the committed CSVs against the
                                                        checksums recorded at extraction (no
                                                        source files needed; this is what CI runs)
"""
import argparse
import csv
import hashlib
import io
import json
import os
import sys
import xml.etree.ElementTree as ET

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PINS = os.path.join("primary-sources", "code_list_pins.json")
FIX_TAGS = ("21", "40", "59")


def log(msg):
    print(msg, file=sys.stderr)


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def load_pins():
    with open(os.path.join(REPO, PINS), encoding="utf-8") as fh:
        return json.load(fh)


def to_csv(header, rows):
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return out.getvalue()


def extract_elf(data):
    """One row per ELF code. The published file repeats a code once per language of its name."""
    rows = {}
    for r in csv.DictReader(io.StringIO(data.decode("utf-8-sig"))):
        row = (r["ELF Code"], r["Country Code (ISO 3166-1)"], r["Country sub-division code (ISO 3166-2)"],
               r["ELF Status ACTV/INAC"])
        if rows.setdefault(row[0], row) != row:
            raise ValueError(f"ELF code {row[0]} has rows that disagree on country, subdivision or status")
    return to_csv(["elf_code", "country_code", "subdivision_code", "status"], [rows[k] for k in sorted(rows)])


def extract_fpml(data):
    root = ET.fromstring(data)
    codes = [row.find("Value").findtext("SimpleValue") for row in root.iter("Row")]
    return to_csv(["code"], [[c] for c in codes])


def extract_fix(data):
    root = ET.fromstring(data)
    ns = root.tag.split("}")[0] + "}"
    fields = {f.attrib["id"]: f.attrib for f in root.iter(ns + "field")}
    code_sets = {c.attrib["name"]: c for c in root.iter(ns + "codeSet")}
    rows = []
    for tag in FIX_TAGS:
        field = fields[tag]
        for code in code_sets[field["type"]].iter(ns + "code"):
            rows.append([tag, field["name"], code.attrib["value"], code.attrib["name"]])
    return to_csv(["tag", "field", "value", "name"], rows)


def extract_fix_history(data):
    """As extract_fix, with what the file says about when each code was added and deprecated."""
    root = ET.fromstring(data)
    ns = root.tag.split("}")[0] + "}"
    fields = {f.attrib["id"]: f.attrib for f in root.iter(ns + "field")}
    code_sets = {c.attrib["name"]: c for c in root.iter(ns + "codeSet")}
    rows = []
    for tag in FIX_TAGS:
        field = fields[tag]
        for code in code_sets[field["type"]].iter(ns + "code"):
            a = code.attrib
            rows.append([tag, field["name"], a["value"], a["name"], a.get("added", ""), a.get("addedEP", ""),
                         a.get("deprecated", "")])
    return to_csv(["tag", "field", "value", "name", "added", "added_ep", "deprecated"], rows)


def extract_fix_fields(data):
    """Tag number and name of every field, in tag order."""
    root = ET.fromstring(data)
    ns = root.tag.split("}")[0] + "}"
    rows = sorted(([f.attrib["id"], f.attrib["name"], f.attrib.get("added", "")] for f in root.iter(ns + "field")),
                  key=lambda r: int(r[0]))
    if len({r[0] for r in rows}) != len(rows):
        raise ValueError("a FIX tag number is declared twice")
    return to_csv(["tag", "name", "added"], rows)


EXTRACTORS = {"iso20275_elf": extract_elf, "fpml_day_count_fraction": extract_fpml, "fix44_code_sets": extract_fix,
              "fix42_code_sets": extract_fix_history, "fixlatest_code_sets": extract_fix_history,
              "fix_field_names": extract_fix_fields, "fix42_field_names": extract_fix_fields}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--sources", metavar="DIR", help="Folder holding the published files named in the pins.")
    ap.add_argument("--check", action="store_true", help="Verify the committed CSVs against their recorded checksums.")
    args = ap.parse_args(argv)
    pins = load_pins()
    entries = {k: v for k, v in pins.items() if isinstance(v, dict)}
    if set(entries) != set(EXTRACTORS):
        log(f"[code-lists][FAIL] {PINS} and the extractors disagree on which lists exist.")
        return 1

    if args.check or not args.sources:
        if not args.check:
            ap.error("give --sources DIR to extract, or --check to verify")
        failed = False
        for key, pin in sorted(entries.items()):
            path, extract = os.path.join(REPO, pin["csv"]), pin.get("extract") or {}
            if not os.path.exists(path) or not extract:
                log(f"[code-lists][FAIL] {pin['csv']}: missing, or never extracted.")
                failed = True
                continue
            data = open(path, "rb").read()
            rows = len(data.decode("utf-8").splitlines()) - 1
            if sha256_bytes(data) != extract["sha256"] or rows != extract["rows"]:
                log(f"[code-lists][FAIL] {pin['csv']}: differs from the extraction recorded in {PINS}. "
                    "Extracted reference data must not be edited by hand.")
                failed = True
            else:
                log(f"[code-lists] {pin['csv']}: {rows} rows, matches the recorded extraction of {pin['title']} {pin['version']}.")
        return 1 if failed else 0

    failed, texts = False, {}
    for key, pin in sorted(entries.items()):
        source = os.path.join(args.sources, pin["source_filename"])
        if not os.path.exists(source):
            log(f"[code-lists][FAIL] {pin['source_filename']} is not in {args.sources}. Download it from {pin['source_url']}")
            failed = True
            continue
        data = open(source, "rb").read()
        if sha256_bytes(data) != pin["source_sha256"]:
            log(f"[code-lists][FAIL] {pin['source_filename']}: checksum differs from the pin. "
                "If the publisher has issued a new version, update the pin deliberately.")
            failed = True
            continue
        texts[key] = EXTRACTORS[key](data)
    if failed:
        return 1
    # Nothing is written unless every source passed, and the checksums are recorded before reporting,
    # so that a CSV and its recorded checksum cannot part company.
    for key, text in texts.items():
        pin = entries[key]
        with open(os.path.join(REPO, pin["csv"]), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
        pin["extract"] = {"rows": len(text.splitlines()) - 1, "sha256": sha256_bytes(text.encode("utf-8"))}
    with open(os.path.join(REPO, PINS), "w", encoding="utf-8") as fh:
        json.dump(pins, fh, indent=2)
        fh.write("\n")
    for key, pin in sorted(entries.items()):
        log(f"[code-lists] {pin['csv']}: {pin['extract']['rows']} rows extracted from {pin['source_filename']}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
