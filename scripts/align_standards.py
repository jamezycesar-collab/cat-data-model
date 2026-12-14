#!/usr/bin/env python3
"""Second alignment pass: FINOS CDM and ISO 20022.

P1 aligned the concepts to FIBO and OMG Commons, which are ontologies and are
vendored. CDM and ISO 20022 are not ontologies and have no IRIs to import, so
this pass is a crosswalk, kept beside the first.

ontology/alignment/second_pass/standards_alignment.csv is written by hand. For
each concept in ontology/extract/scope.csv it has one row per standard:

  close     the target means nearly the same thing as the concept
  broader   the target is more general: the concept is a kind of it
  related   the target is about the same subject but is a different kind of
            thing, or covers only part of the concept. A pointer, not a match.
  none      the standard has nothing for this concept

The choice of target and of match kind is a judgement and is labelled
[INFERRED]. What this script establishes is labelled [VERIFIED]: that each
target is declared in the pinned release of the standard.

The standards themselves are not kept in the repository. sources.json pins the
CDM release by tag, commit and a SHA-256 per file, and the ISO 20022
e-Repository by URL and SHA-256. Two indexes are extracted from them and
committed; they hold names and structure only, no definitions:

  cdm_types.csv              every type, choice and enumeration CDM declares
  iso20022_components.csv    every business component, and every code set and
                             identifier set of the data dictionary that is not
                             a derived version of another

It writes:

  standards_alignment_resolved.csv   the table with each target's kind,
                                     qualified name and status from the index,
                                     beside the P1 match
  STANDARDS_ALIGNMENT_REPORT.md      counts, the table by subject area, what
                                     neither standard covers, and whether the
                                     ISO 20022 components the DDL names exist

Usage:
  python3 scripts/align_standards.py            check the table and write the files
  python3 scripts/align_standards.py --check    fail if the committed files are stale
  python3 scripts/align_standards.py --index --cdm DIR --iso ZIP
        rebuild the two indexes from downloaded copies of the pinned sources.
        A file whose checksum differs from its pin is refused.
"""
import argparse
import collections
import csv
import hashlib
import io
import json
import os
import re
import sys
import xml.etree.ElementTree as ET
import zipfile

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIR = os.path.join("ontology", "alignment", "second_pass")
TABLE = os.path.join(DIR, "standards_alignment.csv")
SOURCES = os.path.join(DIR, "sources.json")
CDM_INDEX = os.path.join(DIR, "cdm_types.csv")
ISO_INDEX = os.path.join(DIR, "iso20022_components.csv")
RESOLVED = os.path.join(DIR, "standards_alignment_resolved.csv")
REPORT = os.path.join(DIR, "STANDARDS_ALIGNMENT_REPORT.md")
SCOPE = os.path.join("ontology", "extract", "scope.csv")
P1 = os.path.join("ontology", "alignment", "alignment_resolved.csv")
STANDARDS = {"cdm": "FINOS CDM", "iso20022": "ISO 20022"}
MATCHES = ("close", "broader", "related", "none")
ALIGNED = ("close", "broader")
ISO_KINDS = ("BusinessComponent", "CodeSet", "IdentifierSet")
# A declaration line: "type Name extends Parent:". One file has a comment between the name and the colon.
CDM_DECLARATION = re.compile(r"^(type|choice|enum)\s+(\w+)(?:\s+extends\s+([\w.]+))?\s*(?:/\*.*?\*/\s*)?:", re.M)
CDM_NAMESPACE = re.compile(r"^namespace\s+([\w.]+)", re.M)
DDL_NAMES_ISO = re.compile(r"ISO 20022 ([A-Z]\w+)")
XSI_TYPE = "{http://www.w3.org/2001/XMLSchema-instance}type"
XMI_ID = "{http://www.omg.org/XMI}id"


def log(msg):
    print(msg, file=sys.stderr)


def read_csv(rel):
    with open(os.path.join(REPO, rel), encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def to_csv(header, rows):
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return out.getvalue()


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def load_sources():
    with open(os.path.join(REPO, SOURCES), encoding="utf-8") as fh:
        return json.load(fh)


# ---------------------------------------------------------------- indexes

def index_cdm_text(text, filename):
    """The declarations of one Rosetta file: (namespace, name, kind, extends, file, line)."""
    namespace = CDM_NAMESPACE.search(text)
    if namespace is None:
        raise ValueError(f"{filename}: no namespace")
    return [[namespace.group(1), m.group(2), m.group(1), m.group(3) or "", filename, text.count("\n", 0, m.start()) + 1]
            for m in CDM_DECLARATION.finditer(text)]


def index_cdm(folder, pin):
    rows = []
    for name, expected in sorted(pin["files"].items()):
        path = os.path.join(folder, name)
        if not os.path.exists(path):
            raise ValueError(f"{name} is not in {folder}. Download it from {pin['base_url']}{name}")
        data = open(path, "rb").read()
        if sha256_bytes(data) != expected:
            raise ValueError(f"{name}: checksum differs from the pin for CDM {pin['version']}")
        rows += index_cdm_text(data.decode("utf-8"), name)
    return to_csv(["namespace", "name", "kind", "extends", "file", "line"], sorted(rows, key=lambda r: (r[0], r[1], r[4])))


def index_iso_stream(stream):
    """Business components, and the code sets and identifier sets that are not derived from another."""
    rows, depth = [], 0
    for event, element in ET.iterparse(stream, events=("start", "end")):
        if event == "start":
            depth += 1
            kind = element.attrib.get(XSI_TYPE, "").split(":")[-1]
            if depth == 3 and kind in ISO_KINDS and not (kind != "BusinessComponent" and "trace" in element.attrib):
                a = element.attrib
                rows.append({"id": a.get(XMI_ID, ""), "kind": kind, "name": a["name"], "super": a.get("superType", ""),
                             "status": a.get("registrationStatus", "")})
        else:
            depth -= 1
            if depth >= 2:
                element.clear()
    names = {r["id"]: r["name"] for r in rows}
    return [[r["kind"], r["name"], names.get(r["super"], ""), r["status"]] for r in rows]


def index_iso(archive, pin):
    data = open(archive, "rb").read()
    if sha256_bytes(data) != pin["source_sha256"]:
        raise ValueError(f"{os.path.basename(archive)}: checksum differs from the pin for the {pin['version']} e-Repository")
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        members = z.namelist()
        if len(members) != 1:
            raise ValueError(f"expected one file in the archive, found {len(members)}")
        with z.open(members[0]) as stream:
            rows = index_iso_stream(stream)
    return to_csv(["kind", "name", "supertype", "registration_status"], sorted(rows))


def rebuild_indexes(cdm_folder, iso_archive):
    sources = load_sources()
    try:
        built = {"cdm": index_cdm(cdm_folder, sources["cdm"]), "iso20022": index_iso(iso_archive, sources["iso20022"])}
    except (ValueError, OSError, zipfile.BadZipFile, ET.ParseError) as e:
        log(f"[standards][FAIL] {e}")
        return 1
    # Write every file before reporting, so that an index and its recorded checksum cannot part company.
    for key, text in built.items():
        pin = sources[key]
        with open(os.path.join(REPO, pin["index"]), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
        pin["extract"] = {"rows": len(text.splitlines()) - 1, "sha256": sha256_bytes(text.encode("utf-8"))}
    with open(os.path.join(REPO, SOURCES), "w", encoding="utf-8") as fh:
        json.dump(sources, fh, indent=2)
        fh.write("\n")
    for key in built:
        pin = sources[key]
        log(f"[standards] {pin['index']}: {pin['extract']['rows']} rows extracted from {STANDARDS[key]} {pin['version']}.")
    return 0


def check_indexes(sources):
    problems = []
    for key in STANDARDS:
        pin = sources[key]
        path, extract = os.path.join(REPO, pin["index"]), pin.get("extract") or {}
        if not os.path.exists(path) or not extract:
            problems.append(f"{pin['index']}: missing, or never extracted")
        elif sha256_bytes(open(path, "rb").read()) != extract["sha256"]:
            problems.append(f"{pin['index']}: differs from the extraction recorded in {SOURCES}; an index must not be edited by hand")
    return problems


# ---------------------------------------------------------------- the table

def load_indexes():
    cdm = collections.defaultdict(list)
    for r in read_csv(CDM_INDEX):
        cdm[r["name"]].append(r)
    iso = collections.defaultdict(list)
    for r in read_csv(ISO_INDEX):
        iso[r["name"]].append(r)
    return {"cdm": cdm, "iso20022": iso}


def check_table(rows, scope, indexes, sources):
    """(resolved rows, problems). A resolved row adds what the index says about the target."""
    problems, resolved = [], []
    concepts = {r["concept"]: r for r in scope}
    p1 = {r["concept"]: r for r in read_csv(P1)}
    seen = collections.Counter((r["concept"], r["standard"]) for r in rows)
    for (concept, standard), n in sorted(seen.items()):
        if n > 1:
            problems.append(f"{concept}: {n} rows for {standard}")
    for concept in concepts:
        for standard in STANDARDS:
            if (concept, standard) not in seen:
                problems.append(f"{concept}: no row for {standard}")
    for r in rows:
        who = f"{r['concept']} / {r['standard']}"
        if r["concept"] not in concepts:
            problems.append(f"{who}: not a concept in {SCOPE}")
            continue
        if r["standard"] not in STANDARDS:
            problems.append(f"{who}: unknown standard")
            continue
        if r["match"] not in MATCHES:
            problems.append(f"{who}: match must be one of {', '.join(MATCHES)}")
            continue
        if not r["rationale"].strip():
            problems.append(f"{who}: no rationale")
        if (r["match"] == "none") != (not r["target"]):
            problems.append(f"{who}: a target is given if and only if the match is not none")
            continue
        entry = {"kind": "", "qualified": "", "supertype": "", "status": "", "check": ""}
        if r["target"]:
            found = indexes[r["standard"]].get(r["target"], [])
            if len(found) != 1:
                problems.append(f"{who}: {r['target']} is declared {len(found)} times in {sources[r['standard']]['index']}")
                continue
            t = found[0]
            if r["standard"] == "cdm":
                entry = {"kind": t["kind"], "qualified": f"{t['namespace']}.{t['name']}", "supertype": t["extends"],
                         "status": "", "check": "[VERIFIED]"}
            else:
                entry = {"kind": t["kind"], "qualified": t["name"], "supertype": t["supertype"],
                         "status": t["registration_status"], "check": "[VERIFIED]"}
                if t["registration_status"] == "Obsolete":
                    problems.append(f"{who}: {r['target']} is obsolete in the e-Repository")
        c, first = concepts[r["concept"]], p1.get(r["concept"], {})
        resolved.append({
            "concept": r["concept"], "kind": c["kind"], "area": c["area"], "standard": r["standard"],
            "standard_version": sources[r["standard"]]["version"], "match": r["match"], "target": r["target"],
            "target_kind": entry["kind"], "target_qualified_name": entry["qualified"], "target_supertype": entry["supertype"],
            "target_status": entry["status"], "target_check": entry["check"],
            "match_basis": "[INFERRED]" if r["match"] != "none" else "",
            "p1_match": first.get("match", ""), "p1_target": first.get("target_iri", ""), "rationale": r["rationale"]})
    order = {c: i for i, c in enumerate(concepts)}
    resolved.sort(key=lambda r: (order[r["concept"]], r["standard"]))
    return resolved, problems


def ddl_claims(scope, indexes):
    """Each place a DDL description names an ISO 20022 component, and whether the dictionary has it."""
    claims = []
    for r in scope:
        for name in DDL_NAMES_ISO.findall(r.get("description", "")):
            kinds = sorted(t["kind"] for t in indexes["iso20022"].get(name, []))
            claims.append({"concept": r["concept"], "named": name, "found_as": ", ".join(kinds)})
    return claims


def summarise(resolved, scope, indexes):
    counts = {s: collections.Counter(r["match"] for r in resolved if r["standard"] == s) for s in STANDARDS}
    by_concept = collections.defaultdict(dict)
    for r in resolved:
        by_concept[r["concept"]][r["standard"]] = r
    aligned = {c: [s for s in STANDARDS if rows[s]["match"] in ALIGNED] for c, rows in by_concept.items()}
    p1_none = {r["concept"] for r in resolved if r["p1_match"] == "none"}
    return {
        "counts": counts, "by_concept": by_concept,
        "aligned_in_both": sorted(c for c, s in aligned.items() if len(s) == 2),
        "aligned_in_neither": sorted(c for c, s in aligned.items() if not s),
        "nowhere": sorted(c for c, s in aligned.items() if not s and c in p1_none),
        "gained": sorted(c for c, s in aligned.items() if s and c in p1_none),
        "claims": ddl_claims(scope, indexes),
    }


def cell(row):
    if row["match"] == "none":
        return "none"
    return f"{row['match']}: `{row['target']}`"


def p1_cell(row):
    if row["p1_match"] in ("", "none"):
        return "none"
    return f"{row['p1_match']}: `{row['p1_target'].rstrip('/').rsplit('/', 1)[-1]}`"


def report(resolved, s, sources):
    cdm, iso = sources["cdm"], sources["iso20022"]
    n = len(s["by_concept"])
    lines = [
        "# Second alignment pass: FINOS CDM and ISO 20022", "",
        "Generated by `scripts/align_standards.py`. Do not edit by hand.", "",
        f"The {n} concepts are compared with **{cdm['title']} {cdm['version']}** and with the "
        f"**{iso['title']}** published {iso['version']}. Each target is checked against an index extracted from the "
        "pinned release, so that it exists is `[VERIFIED]`. The choice of target and of match kind is a judgement, "
        "`[INFERRED]`; the reason for each is in `standards_alignment.csv`.", "",
        "| Match | Meaning | CDM | ISO 20022 |", "|---|---|---:|---:|",
        f"| close | the target means nearly the same thing | {s['counts']['cdm']['close']} | {s['counts']['iso20022']['close']} |",
        f"| broader | the concept is a kind of the target | {s['counts']['cdm']['broader']} | {s['counts']['iso20022']['broader']} |",
        f"| related | same subject, different kind of thing; a pointer, not a match | {s['counts']['cdm']['related']} | {s['counts']['iso20022']['related']} |",
        f"| none | the standard has nothing for the concept | {s['counts']['cdm']['none']} | {s['counts']['iso20022']['none']} |", "",
        f"- **{len(s['aligned_in_both'])}** concepts have a close or broader match in both standards.",
        f"- **{len(s['aligned_in_neither'])}** have one in neither.",
        f"- **{len(s['gained'])}** concepts that P1 could not place in FIBO or OMG Commons have a close or broader match here: "
        + ", ".join(f"`{c}`" for c in s["gained"]) + ".",
        f"- **{len(s['nowhere'])}** concepts have no match in FIBO, OMG Commons, CDM or ISO 20022: "
        + ", ".join(f"`{c}`" for c in s["nowhere"]) + ".", "",
        "## What the DDL says about ISO 20022", "",
        "Some entity descriptions in the DDL name an ISO 20022 component. Each name is looked up in the data dictionary.", "",
        "| Concept | The DDL names | In the dictionary |", "|---|---|---|",
    ]
    for c in s["claims"]:
        found = f"yes, as a {c['found_as']}" if c["found_as"] else "**no business component, code set or identifier set of that name**"
        lines.append(f"| `{c['concept']}` | `{c['named']}` | {found} |")
    lines += ["", "## The table, by subject area", ""]
    areas = collections.defaultdict(list)
    for concept, rows in s["by_concept"].items():
        areas[rows["cdm"]["area"]].append(concept)
    for area in sorted(areas):
        lines += [f"### {area}", "", "| Concept | FIBO / Commons (P1) | CDM | ISO 20022 |", "|---|---|---|---|"]
        for concept in areas[area]:
            rows = s["by_concept"][concept]
            lines.append(f"| `{concept}` | {p1_cell(rows['cdm'])} | {cell(rows['cdm'])} | {cell(rows['iso20022'])} |")
        lines.append("")
    lines += ["## Sources", "",
              f"- {cdm['title']} {cdm['version']}, {cdm['publisher']}: {len(cdm['files'])} Rosetta files at commit "
              f"`{cdm['commit'][:12]}` of {cdm['source_page']}, each pinned by SHA-256. Licence: {cdm['licence']}.",
              f"- {iso['title']}, {iso['publisher']}: `{iso['source_filename']}` from {iso['source_page']}, "
              f"SHA-256 `{iso['source_sha256']}`.",
              "", "Neither is kept in the repository. The indexes hold names and structure only."]
    return "\n".join(lines) + "\n"


RESOLVED_COLUMNS = ["concept", "kind", "area", "standard", "standard_version", "match", "target", "target_kind",
                    "target_qualified_name", "target_supertype", "target_status", "target_check", "match_basis",
                    "p1_match", "p1_target", "rationale"]


def render():
    sources = load_sources()
    problems = check_indexes(sources)
    if problems:
        return None, problems, None
    scope, indexes = read_csv(SCOPE), load_indexes()
    resolved, problems = check_table(read_csv(TABLE), scope, indexes, sources)
    if problems:
        return None, problems, None
    summary = summarise(resolved, scope, indexes)
    files = {RESOLVED: to_csv(RESOLVED_COLUMNS, [[r[c] for c in RESOLVED_COLUMNS] for r in resolved]),
             REPORT: report(resolved, summary, sources)}
    return files, [], summary


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="Fail if the committed files are stale.")
    ap.add_argument("--index", action="store_true", help="Rebuild the indexes from downloaded sources.")
    ap.add_argument("--cdm", metavar="DIR", help="Folder holding the pinned CDM Rosetta files.")
    ap.add_argument("--iso", metavar="ZIP", help="The pinned ISO 20022 e-Repository archive.")
    args = ap.parse_args(argv)
    if args.index:
        if not (args.cdm and args.iso):
            ap.error("--index needs --cdm DIR and --iso ZIP")
        return rebuild_indexes(args.cdm, args.iso)
    files, problems, summary = render()
    if problems:
        for p in problems:
            log(f"[standards][FAIL] {p}")
        return 1
    if args.check:
        stale = [rel for rel, text in files.items()
                 if not os.path.exists(os.path.join(REPO, rel))
                 or open(os.path.join(REPO, rel), encoding="utf-8").read() != text]
        if stale:
            log(f"[standards][FAIL] stale: {', '.join(stale)}. Run python3 scripts/align_standards.py and commit.")
            return 1
        log(f"[standards] {DIR}/ is up to date.")
        return 0
    for rel, text in files.items():
        with open(os.path.join(REPO, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    c = summary["counts"]
    log(f"[standards] {len(summary['by_concept'])} concepts. "
        + "; ".join(f"{STANDARDS[k]}: " + ", ".join(f"{c[k][m]} {m}" for m in MATCHES) for k in STANDARDS)
        + f" -> {DIR}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
