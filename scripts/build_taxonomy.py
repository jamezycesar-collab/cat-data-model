#!/usr/bin/env python3
"""P2 Taxonomy: build the code lists of the CAT ontology as SKOS concept schemes.

Generated, never edited by hand:

  ontology/ontology/cat-taxonomy.ttl      the SKOS module (schemes, concepts, collections)
  ontology/taxonomy/schemes.csv           one row per scheme: where its values come from
  ontology/taxonomy/P2_TAXONOMY_REPORT.md the same, for reading

Where the values come from decides what is modelled:

  primary source     CAT event types and CAIS enumerations. Each value is a
                     concept, read from the pinned CSVs under primary-sources/.
  CHECK constraint   A column whose values are enforced by CHECK (col IN (...))
                     and are not from a primary source gets a scheme of its own,
                     read from the DDL.
  vendored ontology  Country, currency and MIC. FIBO and LCC already hold these
                     as individuals, so the scheme points at the vendored
                     ontology and no concept is written here.
  not pinned         The other reference entities. Their values are typed into
                     pipeline code or loaded from files that are not in the
                     repository, so the scheme is declared and left empty.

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
import collections
import csv
import hashlib
import io
import json
import os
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
SPEC_PINS = "guardrails/spec_pins.json"
ENUMERATIONS = os.path.join("ontology", "extract", "enumerations.csv")
ENTITIES = os.path.join("ontology", "extract", "entities.csv")
IMPORTS = os.path.join("ontology", "imports")
STATUSES = ("primary_source", "check_constraint", "vendored_ontology", "not_pinned")
CONFIG_VALUES = ("primary_source", "vendored_ontology", "not_pinned")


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
    if len(codes) != pins["cat_im_spec"]["expected_event_count"]:
        problems.append(f"{EVENTS}: {len(codes)} rows, but {SPEC_PINS} expects "
                        f"{pins['cat_im_spec']['expected_event_count']}")
    schemes["cat_event_type"] = {
        "id": "cat_event_type", "label": "CAT reportable event types", "status": "primary_source",
        "entity": "ref_cat_event_type",
        "source": f"{EVENTS} (SHA-256 {sha256(EVENTS)}), extracted from {cat_spec}",
        "note": f"[VERIFIED] {len(codes)} event types read from {EVENTS}, which is extracted from {cat_spec}. "
                "The notation is the message type code, in the case the specification uses.",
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
        return "cat_event_type" if path.name == os.path.basename(EVENTS) else f"cais_{field}"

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
            "label": f"Values allowed in {table}.{column}", "kind": "allowed_values",
            "members": sorted(info["values"] & known),
            "note": f"[VERIFIED] The values the CHECK constraint on {table}.{column} allows, read from "
                    + ", ".join(sorted(info["files"])) + ".",
        })

    # --- reference entities ---
    reference = sorted(e["entity"] for e in read_csv(ENTITIES) if e["entity"].startswith("ref_"))
    config = read_csv(CONFIG)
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
        if values == "primary_source":
            if scheme_id not in schemes:
                problems.append(f"{CONFIG}: {name}: no primary-source scheme named {scheme_id}")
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
        "cat:valuesStatus",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "values status"@en ;',
        '    skos:definition "where the values of a concept scheme come from: primary_source, check_constraint, '
        'vendored_ontology or not_pinned"@en .',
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
    wording = {"primary_source": "Values from a pinned primary source", "check_constraint": "Values from CHECK constraints only",
               "vendored_ontology": "Values held in a vendored ontology", "not_pinned": "No values: no pinned source"}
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
