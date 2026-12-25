#!/usr/bin/env python3
"""P2 Taxonomy: build the code lists of the CAT ontology as SKOS concept schemes.

Generated, never edited by hand:

  ontology/ontology/cat-taxonomy.ttl      the SKOS module (schemes, concepts, collections)
  ontology/taxonomy/schemes.csv           one row per scheme: where its values come from
  ontology/taxonomy/check_columns.csv     one row per CHECK-constrained column: its scheme and collection
  ontology/taxonomy/P2_TAXONOMY_REPORT.md the same, for reading

Where the values come from decides what is modelled:

  primary source     CAT event types, CAIS enumerations and ISO 20275 entity
                     legal forms. Each value is a concept, read from the pinned
                     CSVs under primary-sources/.
  pipeline seed      Lists whose rows are written in the reference pipeline's
                     code: the firm's own taxonomies (instrument type, party
                     role), and its codes for FIX order type, time in force and
                     handling instruction and for day-count conventions. Each
                     row is a concept. Where a row carries a value of an
                     outside standard, that value is checked against the pinned
                     standard and the result is written on the concept.
  CHECK constraint   A column whose values are enforced by CHECK (col IN (...))
                     and are not from a primary source gets a scheme of its own,
                     read from the DDL.
  vendored ontology  Country, currency and MIC. FIBO and LCC already hold these
                     as individuals, so the scheme points at the vendored
                     ontology and no concept is written here.
  not pinned         The other reference entities. Their values are loaded
                     from files that are not in the repository, so the scheme is
                     declared and left empty.

Every enforced CHECK list also becomes a collection naming the concepts that
one column allows. CAT event types are grouped into collections by the
category and phase columns of the CSV.

ontology/taxonomy/reference_schemes.csv is written by hand: it says, for each
reference entity, which of the cases above applies. This script checks it.

Usage:
  python3 scripts/build_taxonomy.py            write the files
  python3 scripts/build_taxonomy.py --check    fail if the committed files are stale
"""
import argparse
import ast
import collections
import csv
import hashlib
import io
import json
import os
import re
import sys
from urllib.parse import quote

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "guardrails"))
import vendor_imports  # noqa: E402
from validate_check_constraints import COLUMN_TO_PRIMARY_SOURCE  # noqa: E402

BASE = "https://w3id.org/cat-tlc/"
MODULE = BASE + "taxonomy/"
VERSION = BASE + "0.1.0/taxonomy/"
CODE = BASE + "code/"
COLLECTION = BASE + "collection/"
SKOS_IRI = "http://www.w3.org/2004/02/skos/core"

TTL = os.path.join("ontology", "ontology", "cat-taxonomy.ttl")
OUT_DIR = os.path.join("ontology", "taxonomy")
CONFIG = os.path.join(OUT_DIR, "reference_schemes.csv")
EVENTS = "primary-sources/cat_im_event_types.csv"
CAIS = "primary-sources/cais_enumerations.csv"
ACTIONS = "primary-sources/cat_im_action_types.csv"
SPEC_PINS = "guardrails/spec_pins.json"
ENUMERATIONS = os.path.join("ontology", "extract", "enumerations.csv")
ENTITIES = os.path.join("ontology", "extract", "entities.csv")
IMPORTS = os.path.join("ontology", "imports")
STATUSES = ("primary_source", "pipeline_seed", "check_constraint", "vendored_ontology", "ddl_comment", "not_pinned")
CONFIG_VALUES = ("primary_source", "pipeline_seed", "vendored_ontology", "ddl_comment", "not_pinned")
# Hand-written: the DDL comments that name the codes of a list whose own file is not in the repository.
COMMENT_VALUES = os.path.join(OUT_DIR, "comment_values.csv")
ATTRIBUTES = os.path.join("ontology", "extract", "attributes.csv")
CODE_LIST_PINS = "primary-sources/code_list_pins.json"
FIX_CODES = "primary-sources/fix44_code_sets.csv"
# Other pinned FIX versions, looked at when a value is not in FIX 4.4. The label is what a pipeline
# row carries as the version of its value.
FIX_OTHER = (("FIX 4.2", "primary-sources/fix42_code_sets.csv"), ("FIX Latest", "primary-sources/fixlatest_code_sets.csv"))
FPML_DAY_COUNT = "primary-sources/fpml_day_count_fraction.csv"


def log(msg):
    print(msg, file=sys.stderr)


def read_csv(rel):
    with open(os.path.join(REPO, rel), encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def sha256(rel):
    with open(os.path.join(REPO, rel), "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def local(value):
    """A code as the last segment of an IRI. Case is kept; anything outside the unreserved set is escaped."""
    return quote(value, safe="")


def lit(text, lang=None):
    """A Turtle string literal."""
    escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "")
    return f'"{escaped}"' + (f"@{lang}" if lang else "")


def seed_rows(rel, variable):
    """The rows of a module-level list of tuples in a pipeline file, read without running the file."""
    tree = ast.parse(open(os.path.join(REPO, rel), encoding="utf-8").read())
    for node in tree.body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == variable:
            return [ast.literal_eval(element) for element in node.value.elts], node.lineno
    raise ValueError(f"{rel}: no list named {variable}")


def fix_elsewhere(tag, value):
    """Where a FIX value that FIX 4.4 lacks is found: (version label or None, name, what the files say of it)."""
    found, said = None, []
    for label, rel in FIX_OTHER:
        row = next((r for r in read_csv(rel) if r["tag"] == tag and r["value"] == value), None)
        if row is None:
            continue
        found = found or (label, row["name"])
        if label == "FIX Latest" and row["deprecated"]:
            said.append(f"FIX Latest marks it deprecated since {row['deprecated']}")
        if label == "FIX Latest" and row["added_ep"]:
            said.append(f"FIX Latest gives it as added in {row['added']} by extension pack {row['added_ep']}")
    return (found[0], found[1], said) if found else (None, "", said)


def standard_values(list_id):
    """({value: name}, description) of a pinned outside standard, by the id used in reference_schemes.csv."""
    if list_id.startswith("fix44:"):
        tag = list_id.split(":")[1]
        values = {r["value"]: r["name"] for r in read_csv(FIX_CODES) if r["tag"] == tag}
        return values, f"the pinned FIX 4.4 code set for tag {tag}"
    if list_id == "fpml_day_count_fraction":
        return {r["code"]: "" for r in read_csv(FPML_DAY_COUNT)}, "the pinned FpML day-count-fraction scheme"
    raise ValueError(f"unknown standard list {list_id}")


def count_individuals(ontology_iri, class_iris, problems, who):
    """Individuals of the given classes in one vendored ontology, read from the vendored file."""
    import rdflib
    from rdflib import RDF, URIRef
    table = vendor_imports.lookup_table(vendor_imports.load_manifest(os.path.join(REPO, IMPORTS)) or [])
    entry = table.get(vendor_imports.norm(ontology_iri))
    if entry is None:
        problems.append(f"{who}: {ontology_iri} is not a vendored ontology")
        return 0, ""
    path = os.path.join(REPO, IMPORTS, entry["path"])
    g = rdflib.Graph()
    g.parse(path, format=vendor_imports.FORMATS[os.path.splitext(path)[1]])
    total = 0
    for class_iri in class_iris:
        found = len(set(g.subjects(RDF.type, URIRef(class_iri))))
        if not found:
            problems.append(f"{who}: no individual of {class_iri} in {entry['path']}")
        total += found
    return total, os.path.join(IMPORTS, entry["path"]).replace(os.sep, "/")


def build():
    """(problems, schemes, collections). Schemes and collections are plain dicts, in output order."""
    problems, schemes, collections_ = [], {}, []
    pins = json.loads(open(os.path.join(REPO, SPEC_PINS), encoding="utf-8").read())
    cat_spec = f"CAT Reporting Technical Specifications for Industry Members v{pins['cat_im_spec']['version']}"
    cais_spec = f"Full CAIS Technical Specifications v{pins['cais_spec']['version']}"

    # --- CAT event types: one scheme, one concept per message type ---
    events = read_csv(EVENTS)
    codes = [e["message_type"] for e in events]
    if len(set(codes)) != len(codes):
        problems.append(f"{EVENTS}: duplicate message types")
    # The event list keeps the events a version of the specification retired, with the date they are
    # retired from. The pinned version defines the others.
    retired = [e["message_type"] for e in events if (e.get("retired_from") or "").strip()]
    active = len(codes) - len(retired)
    if active != pins["cat_im_spec"]["expected_event_count"]:
        problems.append(f"{EVENTS}: {active} active rows, but {SPEC_PINS} expects "
                        f"{pins['cat_im_spec']['expected_event_count']}")
    schemes["cat_event_type"] = {
        "id": "cat_event_type", "label": "CAT reportable event types", "status": "primary_source",
        "entity": "ref_cat_event_type",
        "source": f"{EVENTS} (SHA-256 {sha256(EVENTS)}), extracted from {cat_spec}",
        "note": f"[VERIFIED] {len(codes)} event types read from {EVENTS}: {active} that {cat_spec} defines"
                + (f", and {len(retired)} that it retired, kept for the records reported before "
                   f"{min(e['retired_from'] for e in events if (e.get('retired_from') or '').strip())}. " if retired else ". ")
                + "The notation is the message type code, in the case the specification uses.",
        "concepts": [{"notation": e["message_type"], "label": e["event_name"], "label_lang": "en",
                      "definition": e["description"], "section": e["section"]} for e in events],
    }
    for column, noun in (("category", "category"), ("phase", "phase")):
        groups = collections.defaultdict(list)
        for e in events:
            groups[e[column]].append(e["message_type"])
        for name in sorted(groups):
            collections_.append({
                "iri": f"{COLLECTION}cat_event_{noun}/{local(name)}", "scheme": "cat_event_type",
                "label": f"CAT event types in {noun} {name}", "kind": f"cat_event_{noun}", "members": sorted(groups[name]),
                "note": f"[INFERRED] Grouping taken from the {column} column of {EVENTS}. The label is this "
                        "repository's; it is not a classification named in the specification.",
            })

    # --- CAIS enumerations: one scheme per enumerated field ---
    cais = read_csv(CAIS)
    by_field = collections.defaultdict(list)
    for row in cais:
        by_field[row["enum_field"]].append(row)
    for field in sorted(by_field):
        values = [r["enum_value"] for r in by_field[field]]
        if len(set(values)) != len(values):
            problems.append(f"{CAIS}: duplicate values for {field}")
        schemes[f"cais_{field}"] = {
            "id": f"cais_{field}", "label": f"CAIS {field} values", "status": "primary_source", "entity": "",
            "source": f"{CAIS} (SHA-256 {sha256(CAIS)}), extracted from {cais_spec}",
            "note": f"[VERIFIED] {len(values)} values of the CAIS field {field}, read from {CAIS}, "
                    f"which is extracted from {cais_spec}.",
            "concepts": [{"notation": r["enum_value"], "label": r["enum_value"], "label_lang": None,
                          "definition": r["description"], "section": ""} for r in by_field[field]],
        }

    # --- CAT action types: one scheme, one concept per actionType value ---
    actions = read_csv(ACTIONS)
    action_codes = [a["action_type"] for a in actions]
    if len(set(action_codes)) != len(action_codes):
        problems.append(f"{ACTIONS}: duplicate action types")
    schemes["cat_action_type"] = {
        "id": "cat_action_type", "label": "CAT actionType values", "status": "primary_source", "entity": "",
        "source": f"{ACTIONS} (SHA-256 {sha256(ACTIONS)}), extracted from {cat_spec}",
        "note": f"[VERIFIED] {len(action_codes)} values of the CAT field actionType, read from {ACTIONS}, "
                f"which is extracted from {cat_spec}. guardrails/validate_event_taxonomy.py checks them "
                "against the values the specification's record examples use.",
        "concepts": [{"notation": a["action_type"], "label": a["action_type"], "label_lang": None,
                      "definition": a["description"], "section": a["section"]} for a in actions],
    }

    # --- enforced CHECK lists ---
    allowed = collections.defaultdict(lambda: {"values": set(), "files": set()})
    for row in read_csv(ENUMERATIONS):
        key = (row["table"], row["column"])
        allowed[key]["values"].add(row["value"])
        allowed[key]["files"].update(row["source_files"].split())

    def scheme_for(column):
        """The scheme a CHECK-constrained column draws from, by the guardrail validator's own mapping."""
        mapped = COLUMN_TO_PRIMARY_SOURCE.get(column)
        if mapped is None:
            return column
        path, _, field, _ = mapped
        if path.name == os.path.basename(EVENTS):
            return "cat_event_type"
        if path.name == os.path.basename(ACTIONS):
            return "cat_action_type"
        return f"cais_{field}"

    own = collections.defaultdict(lambda: {"values": set(), "files": set(), "tables": set()})
    for (table, column), info in allowed.items():
        if column not in COLUMN_TO_PRIMARY_SOURCE:
            own[column]["values"] |= info["values"]
            own[column]["files"] |= info["files"]
            own[column]["tables"].add(table)
    for column in sorted(own):
        info = own[column]
        if column in schemes:
            problems.append(f"CHECK column {column} collides with another scheme id")
        schemes[column] = {
            "id": column, "label": f"Values allowed in {column} columns", "status": "check_constraint", "entity": "",
            "source": "CHECK constraints on " + ", ".join(f"{t}.{column}" for t in sorted(info["tables"]))
                      + " in " + ", ".join(sorted(info["files"])),
            "note": f"[VERIFIED] {len(info['values'])} values read from the CHECK constraints the DDL declares. "
                    "No primary-source list is pinned for them.",
            "concepts": [{"notation": v, "label": v, "label_lang": None, "definition": "", "section": ""}
                         for v in sorted(info["values"])],
        }
    for (table, column), info in sorted(allowed.items()):
        scheme = scheme_for(column)
        known = {c["notation"] for c in schemes.get(scheme, {}).get("concepts", [])}
        missing = sorted(info["values"] - known)
        if missing:
            problems.append(f"CHECK on {table}.{column} allows {', '.join(missing)}, not in scheme {scheme}")
        collections_.append({
            "iri": f"{COLLECTION}allowed_values/{local(table + '.' + column)}", "scheme": scheme,
            "table": table, "column": column,
            "label": f"Values allowed in {table}.{column}", "kind": "allowed_values",
            "members": sorted(info["values"] & known),
            "note": f"[VERIFIED] The values the CHECK constraint on {table}.{column} allows, read from "
                    + ", ".join(sorted(info["files"])) + ".",
        })

    # --- reference entities ---
    reference = sorted(e["entity"] for e in read_csv(ENTITIES) if e["entity"].startswith("ref_"))
    config = read_csv(CONFIG)
    table_comment = {e["entity"]: e["description"] for e in read_csv(ENTITIES)}
    column_comment = {(a["entity"], a["attribute"]): a["comment"] for a in read_csv(ATTRIBUTES)}
    quoted = collections.defaultdict(list)
    for q in read_csv(COMMENT_VALUES):
        quoted[q["entity"]].append(q)
    for name in sorted(set(quoted) - {c["entity"] for c in config if c["values"] == "ddl_comment"}):
        problems.append(f"{COMMENT_VALUES}: {name} is not a list with values 'ddl_comment' in {CONFIG}")
    listed = [c["entity"] for c in config]
    for name in sorted(set(reference) - set(listed)):
        problems.append(f"{CONFIG}: reference entity {name} is not listed")
    for name in sorted(set(listed) - set(reference)):
        problems.append(f"{CONFIG}: {name} is not a reference entity in the DDL")
    for name, n in collections.Counter(listed).items():
        if n > 1:
            problems.append(f"{CONFIG}: {name} is listed {n} times")
    for row in config:
        name, values = row["entity"], row["values"]
        if values not in CONFIG_VALUES:
            problems.append(f"{CONFIG}: {name}: values '{values}' is not one of {', '.join(CONFIG_VALUES)}")
            continue
        scheme_id = name[len("ref_"):]
        if values == "primary_source" and scheme_id in schemes:
            continue        # CAT event types, built above from the same file
        if values == "primary_source":
            rel, column = row["source"], row["code_column"]
            if not rel or not os.path.exists(os.path.join(REPO, rel)):
                problems.append(f"{CONFIG}: {name}: source {rel or '(none)'} is not in the repository")
                continue
            codes = [r[column] for r in read_csv(rel)]
            if len(set(codes)) != len(codes):
                problems.append(f"{rel}: duplicate values in {column}")
            pin = next((p for p in json.loads(open(os.path.join(REPO, CODE_LIST_PINS), encoding="utf-8").read()).values()
                        if isinstance(p, dict) and p.get("csv") == rel), None)
            if pin is None:
                problems.append(f"{CONFIG}: {name}: {rel} has no entry in {CODE_LIST_PINS}")
                continue
            origin = f"{pin['title']} version {pin['version']} ({pin['publisher']})"
            schemes[scheme_id] = {
                "id": scheme_id, "label": f"Values of {name}", "status": "primary_source", "entity": name,
                "source": f"{rel} (SHA-256 {sha256(rel)}), extracted from {origin}",
                "note": f"[VERIFIED] {len(codes)} codes read from {rel}, which is extracted from {origin}. "
                        f"The published file is pinned by checksum in {CODE_LIST_PINS}. {row['note']}",
                "concepts": [{"notation": c, "label": c, "label_lang": None, "definition": "", "section": ""} for c in codes],
            }
            continue
        if values == "pipeline_seed":
            try:
                rel, variable = row["source"].split(":")
                rows, line = seed_rows(rel, variable)
            except (ValueError, OSError, SyntaxError) as e:
                problems.append(f"{CONFIG}: {name}: cannot read the pipeline rows: {e}")
                continue
            codes = [r[0] for r in rows]
            if len(set(codes)) != len(codes):
                problems.append(f"{rel}: duplicate codes in {variable}")
            concepts, missing, blank, elsewhere = [], [], [], []
            fix_tag = row["standard_list"].split(":")[1] if row["standard_list"].startswith("fix44:") else None
            version_at = int(row["standard_version_position"]) if row["standard_version_position"] else None
            standard, described = (standard_values(row["standard_list"]) if row["standard_list"] else ({}, ""))
            position = int(row["standard_position"]) if row["standard_position"] else None
            for r in rows:
                concept = {"notation": r[0], "label": r[1], "label_lang": "en", "definition": r[2] or "", "section": ""}
                if position is not None:
                    value = r[position] or ""
                    concept["standard_value"] = value
                    if not value:
                        # The pipeline says the standard has no value for this code.
                        concept["note"] = f"The pipeline gives this code no value of {described}."
                        blank.append(r[0])
                    elif value in standard:
                        named = f" ({standard[value]})" if standard[value] else ""
                        concept["note"] = f"[VERIFIED] The standard value '{value}'{named} is in {described}."
                    else:
                        version, named, said = fix_elsewhere(fix_tag, value) if fix_tag else (None, "", [])
                        if version:
                            concept["note"] = (f"[VERIFIED] The standard value '{value}' ({named}) is in the pinned "
                                               f"{version} code set for tag {fix_tag}. It is not in {described}."
                                               + "".join(f" {s}." for s in said))
                            elsewhere.append(f"{r[0]} = '{value}' ({version})")
                        else:
                            concept["note"] = (f"The pipeline gives this code the standard value '{value}', "
                                               f"which is not in {described}"
                                               + (", nor in the pinned FIX 4.2 or FIX Latest code set." if fix_tag else "."))
                            missing.append(f"{r[0]} = '{value}'")
                    if version_at is not None:
                        # The row says which FIX version has its value; the pinned files must agree.
                        expected = ("FIX 4.4" if value in standard else fix_elsewhere(fix_tag, value)[0]) if value else None
                        if r[version_at] != expected:
                            problems.append(f"{rel}: {r[0]}: the row gives the version of '{value}' as {r[version_at]}, "
                                            f"but the pinned code sets say {expected}")
                concepts.append(concept)
            note = (f"[VERIFIED] {len(rows)} rows read from the list {variable} in {rel} (line {line}), which is what "
                    f"the reference pipeline loads into {name}. ")
            if position is None:
                note += row["note"]
            else:
                given = len(rows) - len(blank)
                note += (f"{given - len(missing) - len(elsewhere)} of the {given} standard values the rows carry are in "
                         f"{described}"
                         + (f"; {len(elsewhere)} are in another pinned FIX version: {', '.join(elsewhere)}" if elsewhere else "")
                         + (f"; these are in none: {', '.join(missing)}." if missing else ".")
                         + (f" {len(blank)} rows carry none, because the standard has no equivalent: {', '.join(blank)}."
                            if blank else ""))
            schemes[scheme_id] = {
                "id": scheme_id, "label": f"Values of {name}", "status": "pipeline_seed", "entity": name,
                "source": f"{rel}: {variable} (line {line}; file SHA-256 {sha256(rel)})", "note": note,
                "concepts": concepts, "standard": described, "standard_missing": missing, "standard_blank": blank,
                "standard_elsewhere": elsewhere,
            }
            continue
        if values == "ddl_comment":
            # The list's own file is not in the repository, but DDL comments name some of its codes.
            # Each quote must be in the comment it is said to be in, word for word.
            concepts, places = {}, []
            for q in quoted.get(name, []):
                where = f"{q['table']}.{q['column']}" if q["column"] else f"table {q['table']}"
                said = column_comment.get((q["table"], q["column"])) if q["column"] else table_comment.get(q["table"])
                codes = [v.strip() for v in q["quote"].split(",")]
                if said is None:
                    problems.append(f"{COMMENT_VALUES}: {name}: {where} is not in the extract")
                elif not q["quote"] or q["quote"] not in said:
                    problems.append(f"{COMMENT_VALUES}: {name}: the quoted words are not in the DDL comment of {where}")
                elif not all(re.fullmatch(r"[A-Za-z0-9_]+", v) for v in codes):
                    problems.append(f"{COMMENT_VALUES}: {name}: the quote from {where} is not a comma-separated list of codes")
                else:
                    places.append(where)
                    for v in codes:
                        concepts.setdefault(v, []).append(where)
            if not concepts:
                problems.append(f"{CONFIG}: {name}: no quoted DDL comment in {COMMENT_VALUES} gives it a value")
                continue
            schemes[scheme_id] = {
                "id": scheme_id, "label": f"Values of {name}", "status": "ddl_comment", "entity": name,
                "source": "DDL comments of " + ", ".join(places) + f", quoted in {COMMENT_VALUES}",
                "note": f"[VERIFIED] {len(concepts)} codes are named in the DDL comments of {', '.join(places)}. "
                        f"[INFERRED] They are codes of {name}. The list is not complete. {row['note']}",
                "concepts": [{"notation": v, "label": v, "label_lang": None, "definition": "", "section": "",
                              "note": f"[VERIFIED] Named in the DDL comment of {' and of '.join(where)}."}
                             for v, where in concepts.items()],
            }
            continue
        scheme = {"id": scheme_id, "label": f"Values of {name}", "status": values, "entity": name,
                  "source": f"ddl/CAT_PreTrade_DDL_DeltaLake.sql: table {name}", "concepts": [],
                  "held_in": "", "held_count": 0, "held_file": ""}
        if values == "vendored_ontology":
            classes = row["value_classes"].split()
            if not row["vendored_ontology"] or not classes:
                problems.append(f"{CONFIG}: {name}: a vendored ontology and at least one value class are required")
            count, path = count_individuals(row["vendored_ontology"], classes, problems, name)
            scheme.update(held_in=row["vendored_ontology"], held_count=count, held_file=path)
            scheme["note"] = (f"[VERIFIED] The values are not repeated here. {path} holds {count} individuals of "
                              + ", ".join(c.rsplit('/', 1)[-1] for c in classes) + f". {row['note']}")
        else:
            scheme["note"] = "No values are modelled: no source for them is pinned in the repository. " + row["note"]
        if scheme_id in schemes:
            problems.append(f"{CONFIG}: {name}: scheme id {scheme_id} is already used")
        schemes[scheme_id] = scheme
    return problems, list(schemes.values()), collections_


# --- output --------------------------------------------------------------------

def turtle(schemes, collections_):
    concept_iri = lambda scheme, notation: f"<{CODE}{local(scheme)}/{local(notation)}>"  # noqa: E731
    out = [
        "# CAT Trade Lifecycle Ontology - code lists (SKOS).",
        "#",
        "# Generated by scripts/build_taxonomy.py from primary-sources/, the CHECK constraints in the DDL",
        "# and ontology/taxonomy/reference_schemes.csv. Do not edit by hand; re-run the script.",
        "",
        f"@prefix cat:     <{BASE}> .",
        "@prefix dcterms: <http://purl.org/dc/terms/> .",
        "@prefix owl:     <http://www.w3.org/2002/07/owl#> .",
        "@prefix rdfs:    <http://www.w3.org/2000/01/rdf-schema#> .",
        "@prefix skos:    <http://www.w3.org/2004/02/skos/core#> .",
        "@prefix xsd:     <http://www.w3.org/2001/XMLSchema#> .",
        "",
        f"<{MODULE}>",
        "    a owl:Ontology ;",
        f"    owl:versionIRI <{VERSION}> ;",
        '    rdfs:label "CAT Trade Lifecycle Ontology - code lists"@en ;',
        '    dcterms:license "https://www.apache.org/licenses/LICENSE-2.0"^^xsd:anyURI ;',
        f"    owl:imports <{SKOS_IRI}> .",
        "",
        "dcterms:license a owl:AnnotationProperty .",
        "dcterms:source a owl:AnnotationProperty .",
        "",
        "cat:specSection",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "specification section"@en ;',
        '    skos:definition "section of the pinned specification in which the concept is defined"@en .',
        "",
        "cat:standardValue",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "standard value"@en ;',
        '    skos:definition "value of an outside standard that the reference pipeline records for this code, '
        'such as a FIX tag value"@en .',
        "",
        "cat:valuesStatus",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "values status"@en ;',
        '    skos:definition "where the values of a concept scheme come from: primary_source, pipeline_seed, '
        'check_constraint, vendored_ontology, ddl_comment or not_pinned"@en .',
        "",
        "cat:valuesHeldIn",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "values held in"@en ;',
        '    skos:definition "vendored ontology that holds the values of a concept scheme as individuals; '
        'the scheme does not repeat them"@en .',
    ]
    for s in schemes:
        iri = f"<{CODE}{local(s['id'])}>"
        out += ["", iri, "    a owl:NamedIndividual , skos:ConceptScheme ;",
                f"    skos:prefLabel {lit(s['label'], 'en')} ;",
                f"    cat:valuesStatus {lit(s['status'])} ;"]
        if s.get("held_in"):
            out.append(f"    cat:valuesHeldIn <{s['held_in']}> ;")
        out += [f"    dcterms:source {lit(s['source'])} ;", f"    skos:editorialNote {lit(s['note'], 'en')} ."]
        for c in s["concepts"]:
            out += ["", concept_iri(s["id"], c["notation"]), "    a owl:NamedIndividual , skos:Concept ;",
                    f"    skos:inScheme {iri} ;", f"    skos:topConceptOf {iri} ;",
                    f"    skos:notation {lit(c['notation'])} ;"]
            if c["section"]:
                out.append(f"    cat:specSection {lit(c['section'])} ;")
            if c["definition"]:
                out.append(f"    skos:definition {lit(c['definition'], 'en')} ;")
            if c.get("standard_value"):
                out.append(f"    cat:standardValue {lit(c['standard_value'])} ;")
            if c.get("note"):
                out.append(f"    skos:editorialNote {lit(c['note'], 'en')} ;")
            out.append(f"    skos:prefLabel {lit(c['label'], c['label_lang'])} .")
    for col in collections_:
        out += ["", f"<{col['iri']}>", "    a owl:NamedIndividual , skos:Collection ;",
                f"    skos:prefLabel {lit(col['label'], 'en')} ;", f"    skos:editorialNote {lit(col['note'], 'en')} ;",
                "    skos:member " + " ,\n        ".join(concept_iri(col["scheme"], m) for m in col["members"]) + " ."]
    return "\n".join(out) + "\n"


def scheme_rows(schemes, collections_):
    allowed = collections.Counter(c["scheme"] for c in collections_ if c["kind"] == "allowed_values")
    return [{"scheme": s["id"], "iri": CODE + local(s["id"]), "values_status": s["status"],
             "concepts": len(s["concepts"]), "reference_entity": s["entity"],
             "check_constrained_columns": allowed.get(s["id"], 0),
             "values_held_in": s.get("held_in", ""), "individuals_in_vendored_file": s.get("held_count", "") or "",
             "vendored_file": s.get("held_file", ""), "source": s["source"]} for s in schemes]


def check_column_rows(collections_):
    return [{"table": c["table"], "column": c["column"], "scheme": c["scheme"], "scheme_iri": CODE + local(c["scheme"]),
             "collection_iri": c["iri"], "values_allowed": len(c["members"])}
            for c in collections_ if c["kind"] == "allowed_values"]


def to_csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def report(schemes, collections_):
    by_status = collections.Counter(s["status"] for s in schemes)
    concepts = collections.Counter()
    for s in schemes:
        concepts[s["status"]] += len(s["concepts"])
    kinds = collections.Counter(c["kind"] for c in collections_)
    wording = {"primary_source": "Values from a pinned primary source",
               "pipeline_seed": "Values from the rows the reference pipeline loads",
               "check_constraint": "Values from CHECK constraints only",
               "vendored_ontology": "Values held in a vendored ontology",
               "ddl_comment": "Some values, named in DDL comments (the list's own file is not in the repository)",
               "not_pinned": "No values: no pinned source"}
    lines = [
        "# P2 Taxonomy report", "",
        "Generated by `scripts/build_taxonomy.py`. Do not edit by hand; re-run the script.", "",
        f"`{TTL}` declares **{len(schemes)} concept schemes** with **{sum(concepts.values())} concepts** and "
        f"**{len(collections_)} collections**.", "",
        "| Where the values come from | Schemes | Concepts |", "|---|---:|---:|",
    ]
    lines += [f"| {wording[k]} | {by_status.get(k, 0)} | {concepts.get(k, 0)} |" for k in STATUSES]
    lines += ["", "| Collections | Count |", "|---|---:|",
              f"| CAT event types by category | {kinds.get('cat_event_category', 0)} |",
              f"| CAT event types by phase | {kinds.get('cat_event_phase', 0)} |",
              f"| Values one CHECK-constrained column allows | {kinds.get('allowed_values', 0)} |"]
    for status in STATUSES:
        lines += ["", f"## {wording[status]}", ""]
        rows = [s for s in schemes if s["status"] == status]
        if status == "vendored_ontology":
            lines += ["| Scheme | Reference entity | Vendored file | Individuals there |", "|---|---|---|---:|"]
            lines += [f"| `{s['id']}` | `{s['entity']}` | `{s['held_file']}` | {s['held_count']} |" for s in rows]
        elif status == "not_pinned":
            lines += ["| Scheme | Reference entity | Why no values |", "|---|---|---|"]
            lines += [f"| `{s['id']}` | `{s['entity']}` | {s['note'].split('repository. ', 1)[-1]} |" for s in rows]
        else:
            lines += ["| Scheme | Concepts | Source |", "|---|---:|---|"]
            lines += [f"| `{s['id']}` | {len(s['concepts'])} | {s['source']} |" for s in rows]
    lines += ["", "## Standard values checked against the pinned standards", "",
              "Some pipeline rows carry a value of an outside standard. Each is checked against the pinned copy.", "",
              "| Scheme | Checked against | Rows | In the standard | In another pinned version | No equivalent in the standard "
              "| In no pinned version |", "|---|---|---:|---:|---|---|---|"]
    for s in schemes:
        if s.get("standard"):
            missing, blank, elsewhere = s["standard_missing"], s["standard_blank"], s["standard_elsewhere"]
            lines.append(f"| `{s['id']}` | {s['standard']} | {len(s['concepts'])} | "
                         f"{len(s['concepts']) - len(missing) - len(blank) - len(elsewhere)} | "
                         + (", ".join(f"`{e}`" for e in elsewhere) or "none") + " | "
                         + (", ".join(f"`{b}`" for b in blank) or "none") + " | "
                         + (", ".join(f"`{m}`" for m in missing) or "none") + " |")
    lines += ["", "## Values each CHECK-constrained column allows", "",
              "| Column | Scheme | Values allowed | Values in the scheme |", "|---|---|---:|---:|"]
    size = {s["id"]: len(s["concepts"]) for s in schemes}
    lines += [f"| `{c['label'].split(' in ', 1)[1]}` | `{c['scheme']}` | {len(c['members'])} | {size[c['scheme']]} |"
              for c in collections_ if c["kind"] == "allowed_values"]
    return "\n".join(lines) + "\n"


def render():
    problems, schemes, collections_ = build()
    if problems:
        return problems, {}
    return [], {TTL: turtle(schemes, collections_),
                os.path.join(OUT_DIR, "schemes.csv"): to_csv(scheme_rows(schemes, collections_)),
                os.path.join(OUT_DIR, "check_columns.csv"): to_csv(check_column_rows(collections_)),
                os.path.join(OUT_DIR, "P2_TAXONOMY_REPORT.md"): report(schemes, collections_)}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="Fail if the committed files are stale; write nothing.")
    args = ap.parse_args(argv)
    problems, rendered = render()
    if problems:
        for p in problems:
            log("[taxonomy][FAIL] " + p)
        log(f"[taxonomy] FAILED with {len(problems)} problem(s).")
        return 1
    if args.check:
        stale = [rel for rel, content in rendered.items()
                 if not os.path.exists(os.path.join(REPO, rel))
                 or open(os.path.join(REPO, rel), encoding="utf-8").read() != content]
        if stale:
            log("[taxonomy][FAIL] stale or missing: " + ", ".join(sorted(stale))
                + ". Run python3 scripts/build_taxonomy.py and commit the result.")
            return 1
        log("[taxonomy] the taxonomy files are up to date.")
        return 0
    for rel, content in rendered.items():
        with open(os.path.join(REPO, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(content)
    log(f"[taxonomy] wrote {', '.join(sorted(rendered))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
