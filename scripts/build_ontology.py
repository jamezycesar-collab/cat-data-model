#!/usr/bin/env python3
"""P3 Ontology: build the core module of the CAT ontology from the P0, P1 and P2 outputs.

Generated, never edited by hand:

  ontology/ontology/cat-core.ttl          classes and properties
  ontology/core/classes.csv               one row per class
  ontology/core/properties.csv            one row per property
  ontology/core/code_column_candidates.csv  columns that look coded but state no reference table
  ontology/core/P3_ONTOLOGY_REPORT.md     counts and what was left out

The rules, each decided before the build and recorded in CLAUDE.md:

  Classes      One per concept in ontology/extract/scope.csv. The name is the
               DDL name in PascalCase; nothing is renamed.
  Parents      A P1 subclass match becomes rdfs:subClassOf. The FIBO or Commons
               parent is named by IRI and declared here; its ontology is not
               imported. A P1 close match is recorded as an annotation. A
               subtype link the DDL states (a foreign key that is the entity's
               whole primary key) becomes rdfs:subClassOf between two CAT classes.
  Columns      Audit columns (names starting with "_") are left out. A foreign
               key the DDL states, and that resolves, becomes an object
               property. Every other column becomes a datatype property of its
               own table, named <Class>.<column in camelCase>.
  Ranges       A datatype property gets an rdfs:range only where the SQL type
               has an OWL 2 datatype. DATE has none (xsd:date is outside the
               OWL 2 datatype map), so DATE columns carry only cat:sqlType;
               SHACL types them in P4.
  Shared       Validity and lineage columns get a shared parent property, but
               only the columns whose DDL comment is word for word the common
               one for that column name.
  Code lists   A foreign key to a reference entity also names the P2 concept
               scheme of that entity.

NOT NULL, keys and allowed values are not expressed here; they are SHACL, in P4.

Usage:
  python3 scripts/build_ontology.py            write the files
  python3 scripts/build_ontology.py --check    fail if the committed files are stale
  python3 scripts/build_ontology.py --probe [--strict] [--dl-budget SECONDS]
        validate the ontology together with every FIBO and Commons ontology
        its parents come from, imported in full.
"""
import argparse
import collections
import csv
import io
import os
import re
import shutil
import sys
import tempfile

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

BASE = "https://w3id.org/cat-tlc/"
VERSION = BASE + "0.2.0/"
TAXONOMY = BASE + "taxonomy/"
TTL = os.path.join("ontology", "ontology", "cat-core.ttl")
OUT_DIR = os.path.join("ontology", "core")
SCOPE = os.path.join("ontology", "extract", "scope.csv")
ENTITIES = os.path.join("ontology", "extract", "entities.csv")
ATTRIBUTES = os.path.join("ontology", "extract", "attributes.csv")
RELATIONSHIPS = os.path.join("ontology", "extract", "relationships.csv")
HUB_ATTRIBUTES = os.path.join("ontology", "extract", "hub_concept_attributes.csv")
HUB_LINKS = os.path.join("ontology", "extract", "hub_concept_links.csv")
ALIGNMENT = os.path.join("ontology", "alignment", "alignment_resolved.csv")
SCHEMES = os.path.join("ontology", "taxonomy", "schemes.csv")

# SQL type -> OWL 2 datatype. DATE is absent on purpose: xsd:date is not in the OWL 2 datatype map.
XSD = {"STRING": "xsd:string", "TIMESTAMP": "xsd:dateTime", "DECIMAL": "xsd:decimal", "INT": "xsd:integer",
       "BIGINT": "xsd:integer", "BOOLEAN": "xsd:boolean"}
# Column names that may get a shared parent property (validity and lineage columns).
SHARED_NAMES = ("record_source", "effective_date", "end_date", "effective_start_date", "effective_end_date",
                "is_active", "load_date", "last_updated_date")
# Phrases in a column comment that suggest the column holds a code from a reference list.
CODE_HINTS = (("ISO 3166", "country"), ("ISO 4217", "currency"), ("ISO 10383", "mic"), ("ISO 10962", "cfi_category"),
              ("ISO 20275", "entity_legal_form"), ("FIX tag 40", "order_type"), ("FIX tag 59", "time_in_force"),
              ("FIX tag 21", "handling_instruction"))


def log(msg):
    print(msg, file=sys.stderr)


def read_csv(rel):
    with open(os.path.join(REPO, rel), encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def pascal(name):
    return "".join(part[:1].upper() + part[1:] for part in name.split("_") if part)


def camel(name):
    converted = pascal(name)
    return converted[:1].lower() + converted[1:]


def words(name):
    return name.replace("_", " ").strip()


def lit(text, lang=None):
    escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "")
    return f'"{escaped}"' + (f"@{lang}" if lang else "")


def sql_base(data_type):
    return re.sub(r"[(<].*", "", data_type).strip().upper()


def build():
    """(problems, classes, properties, shared, candidates, left_out)."""
    problems = []
    scope = read_csv(SCOPE)
    entities = {e["entity"]: e for e in read_csv(ENTITIES)}
    alignment = {a["concept"]: a for a in read_csv(ALIGNMENT)}
    schemes = {s["reference_entity"]: s for s in read_csv(SCHEMES) if s["reference_entity"]}
    relationships = read_csv(RELATIONSHIPS)
    concepts = [s["concept"] for s in scope]

    names = collections.Counter(pascal(c) for c in concepts)
    for name, n in names.items():
        if n > 1:
            problems.append(f"class name {name} is produced by {n} concepts")
    for c in sorted(set(concepts) - set(alignment)):
        problems.append(f"{c}: in scope but not in the P1 alignment")

    # --- relationships the DDL states and that resolve ---
    stated = {}
    for r in relationships:
        in_ddl = "column_comment" in r["evidence"] or "constraint_comment" in r["evidence"]
        if in_ddl and (r["source_resolves"], r["target_resolves"]) == ("yes", "yes"):
            stated[(r["source_entity"], r["source_attribute"])] = r
    subtype = {key: r for key, r in stated.items() if r["cardinality"] == "1:1"}
    unverified = [r for r in relationships if r["evidence"] == "relationship_matrix"]
    unresolved = [r for r in relationships if "column_comment" in r["evidence"]
                  and (r["source_resolves"], r["target_resolves"]) != ("yes", "yes")]

    # --- classes ---
    classes = []
    for s in scope:
        name, a = s["concept"], alignment.get(s["concept"], {})
        parents = [(pascal(r["target_entity"]), "cat") for (src, _), r in sorted(subtype.items()) if src == name]
        classes.append({
            "concept": name, "iri": BASE + pascal(name), "kind": s["kind"], "area": s["area"],
            "label": words(name), "definition": s["description"],
            "source": f"{s['source_file']}: table {s['source_table']} (line {s['line']})",
            "match": a.get("match", ""), "target": a.get("target_iri", ""), "target_label": a.get("target_label", ""),
            "target_file": a.get("target_file", ""), "target_version": a.get("target_version_iri", ""),
            "rationale": a.get("rationale", ""), "cat_parents": [p for p, _ in parents],
            "scheme": schemes.get(name, {}).get("iri", ""),
        })

    # --- properties ---
    properties, candidates = [], []

    def add_datatype(concept, column, data_type, nullable, comment, source, extra_note=""):
        base = sql_base(data_type)
        properties.append({
            "iri": f"{BASE}{pascal(concept)}.{camel(column)}", "kind": "datatype", "concept": concept, "column": column,
            "label": words(column), "definition": comment, "sql_type": data_type, "range": XSD.get(base, ""),
            "nullable": nullable, "source": source, "target": "", "scheme": "", "parent": "", "note": extra_note,
        })

    for a in read_csv(ATTRIBUTES):
        if a["audit_column"] == "yes":
            continue
        entity, column = a["entity"], a["attribute"]
        source = f"{a['source_file']}: {entity}.{column} (line {a['line']})"
        key = (entity, column)
        if key in subtype:
            continue        # expressed as rdfs:subClassOf, not as a property
        if key in stated:
            r = stated[key]
            target_scheme = schemes.get(r["target_entity"], {}).get("iri", "")
            properties.append({
                "iri": f"{BASE}{pascal(entity)}.{camel(column)}", "kind": "object", "concept": entity, "column": column,
                "label": words(column), "definition": a["comment"], "sql_type": a["data_type"], "range": "",
                "nullable": a["nullable"], "source": source, "target": r["target_entity"], "scheme": target_scheme,
                "parent": "", "note": "",
            })
            continue
        note = ""
        if a["references"]:
            note = (f"The DDL comment states a foreign key to {a['references']}, which is not an entity or attribute "
                    "of the model, so the column is kept as a plain value.")
        add_datatype(entity, column, a["data_type"], a["nullable"], a["comment"], source, note)
        if not a["references"]:
            for phrase, scheme in CODE_HINTS:
                if phrase in a["comment"]:
                    candidates.append({"entity": entity, "attribute": column, "phrase_in_comment": phrase,
                                       "candidate_scheme": scheme, "status": "[SPECULATION] not stated by the DDL",
                                       "comment": a["comment"]})
                    break

    seen = {}
    for h in read_csv(HUB_ATTRIBUTES):
        if h["technical"] == "yes":
            continue
        key = (h["concept"], h["attribute"])
        source = f"{h['source_file']}: {h['source_table']}.{h['attribute']} (line {h['line']})"
        if key in seen:
            seen[key]["source"] += "; " + source     # the same column on the hub and on a satellite
            continue
        add_datatype(h["concept"], h["attribute"], h["data_type"], h["nullable"], h["comment"], source)
        seen[key] = properties[-1]

    iris = collections.Counter(p["iri"] for p in properties)
    for iri, n in iris.items():
        if n > 1:
            problems.append(f"property IRI {iri} is produced {n} times")

    # --- shared parent properties for validity and lineage columns ---
    shared = []
    for name in SHARED_NAMES:
        group = [p for p in properties if p["kind"] == "datatype" and p["column"] == name and p["definition"]]
        if len(group) < 2:
            continue
        wording, count = collections.Counter(p["definition"].strip() for p in group).most_common(1)[0]
        members = [p for p in group if p["definition"].strip() == wording]
        if count < 2:
            continue
        ranges = {p["range"] for p in members}
        iri = BASE + camel(name)
        if iri in iris:
            problems.append(f"shared property {iri} collides with a column property")
        for p in members:
            p["parent"] = iri
        shared.append({"iri": iri, "column": name, "label": words(name), "definition": wording,
                       "range": ranges.pop() if len(ranges) == 1 else "", "members": len(members),
                       "not_attached": sorted(p["iri"] for p in group if p not in members)})

    left_out = {
        "audit_columns": sum(a["audit_column"] == "yes" for a in read_csv(ATTRIBUTES)),
        "subtype_links": sorted(f"{s}.{c}" for s, c in subtype),
        "unverified_relationships": [f"{r['source_entity']}.{r['source_attribute']} -> {r['target_entity']}.{r['target_attribute']}"
                                     for r in unverified],
        "unresolved_foreign_keys": [f"{r['source_entity']}.{r['source_attribute']} -> {r['target_entity']}" for r in unresolved],
        "hub_links": [f"{h['link']} ({h['references_hubs'] or 'no hub referenced'})" for h in read_csv(HUB_LINKS)],
    }
    return problems, classes, properties, shared, candidates, left_out


# --- output --------------------------------------------------------------------

def turtle(classes, properties, shared):
    out = [
        "# CAT Trade Lifecycle Ontology - core module.",
        "#",
        "# Generated by scripts/build_ontology.py from ontology/extract/, ontology/alignment/ and",
        "# ontology/taxonomy/. Do not edit by hand; re-run the script.",
        "#",
        "# FIBO and OMG Commons parent classes are named by IRI and declared below. Their ontologies are",
        "# not imported: CI validates this module together with all of them (build_ontology.py --probe).",
        "",
        f"@prefix cat:     <{BASE}> .",
        "@prefix dcterms: <http://purl.org/dc/terms/> .",
        "@prefix owl:     <http://www.w3.org/2002/07/owl#> .",
        "@prefix rdfs:    <http://www.w3.org/2000/01/rdf-schema#> .",
        "@prefix skos:    <http://www.w3.org/2004/02/skos/core#> .",
        "@prefix xsd:     <http://www.w3.org/2001/XMLSchema#> .",
        "",
        f"<{BASE}>",
        "    a owl:Ontology ;",
        f"    owl:versionIRI <{VERSION}> ;",
        '    rdfs:label "CAT Trade Lifecycle Ontology - core"@en ;',
        '    dcterms:license "https://www.apache.org/licenses/LICENSE-2.0"^^xsd:anyURI ;',
        f"    owl:imports <{TAXONOMY}> .",
        "",
        "dcterms:license a owl:AnnotationProperty .",
        "dcterms:source a owl:AnnotationProperty .",
        "",
        "cat:closeMatchClass",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "close match class"@en ;',
        '    skos:definition "class in another ontology that is the nearest to this one but is not asserted as a parent"@en .',
        "",
        "cat:codeList",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "code list"@en ;',
        '    skos:definition "concept scheme holding the codes of a reference entity, or the scheme a property draws its values from"@en .',
        "",
        "cat:sqlType",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "SQL type"@en ;',
        '    skos:definition "data type of the column in the Delta Lake DDL"@en .',
        "",
        "# --- parent classes in FIBO and OMG Commons, named but not imported ---",
    ]
    for target in sorted({c["target"] for c in classes if c["match"] == "subclass"}):
        out.append(f"<{target}> a owl:Class .")

    out += ["", "# --- classes ---"]
    for c in classes:
        parents = [f"cat:{p}" for p in c["cat_parents"]]
        if c["match"] == "subclass":
            parents.append(f"<{c['target']}>")
        lines = [f"cat:{pascal(c['concept'])}", "    a owl:Class ;"]
        if parents:
            lines.append("    rdfs:subClassOf " + " , ".join(parents) + " ;")
        lines.append(f"    rdfs:label {lit(c['label'], 'en')} ;")
        if c["definition"]:
            lines.append(f"    skos:definition {lit(c['definition'], 'en')} ;")
        if c["match"] == "close":
            lines.append(f"    cat:closeMatchClass <{c['target']}> ;")
        if c["scheme"]:
            lines.append(f"    cat:codeList <{c['scheme']}> ;")
        if c["match"] == "none":
            note = "[INFERRED] No FIBO or OMG Commons class was matched. " + c["rationale"]
        else:
            note = (f"[VERIFIED] {c['target']} ('{c['target_label']}') is a class defined in {c['target_file']} "
                    f"(version {c['target_version']}). [INFERRED] {c['match']} match: {c['rationale']}")
        lines += [f"    skos:editorialNote {lit(note, 'en')} ;", f"    dcterms:source {lit(c['source'])} ."]
        out += [""] + lines

    out += ["", "# --- shared parent properties for validity and lineage columns ---"]
    for s in shared:
        lines = [f"cat:{camel(s['column'])}", "    a owl:DatatypeProperty ;", f"    rdfs:label {lit(s['label'], 'en')} ;",
                 f"    skos:definition {lit(s['definition'], 'en')} ;"]
        if s["range"]:
            lines.append(f"    rdfs:range {s['range']} ;")
        lines.append("    skos:editorialNote " + lit(
            f"[VERIFIED] Parent of the {s['members']} {s['column']} columns whose DDL comment is exactly this "
            "definition. Columns of the same name with a different comment are not attached.", "en") + " .")
        out += [""] + lines

    out += ["", "# --- properties ---"]
    for p in properties:
        kind = "owl:ObjectProperty" if p["kind"] == "object" else "owl:DatatypeProperty"
        lines = [f"<{p['iri']}>", f"    a {kind} ;"]
        if p["parent"]:
            lines.append(f"    rdfs:subPropertyOf <{p['parent']}> ;")
        lines.append(f"    rdfs:domain cat:{pascal(p['concept'])} ;")
        if p["kind"] == "object":
            lines.append(f"    rdfs:range cat:{pascal(p['target'])} ;")
        elif p["range"]:
            lines.append(f"    rdfs:range {p['range']} ;")
        lines.append(f"    rdfs:label {lit(p['label'], 'en')} ;")
        if p["definition"]:
            lines.append(f"    skos:definition {lit(p['definition'], 'en')} ;")
        if p["scheme"]:
            lines.append(f"    cat:codeList <{p['scheme']}> ;")
        if p["note"]:
            lines.append(f"    skos:editorialNote {lit(p['note'], 'en')} ;")
        lines += [f"    cat:sqlType {lit(p['sql_type'])} ;", f"    dcterms:source {lit(p['source'])} ."]
        out += [""] + lines
    return "\n".join(out) + "\n"


def to_csv(rows, fields):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=fields, lineterminator="\n", extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def report(classes, properties, shared, candidates, left_out):
    kinds = collections.Counter(p["kind"] for p in properties)
    datatype = [p for p in properties if p["kind"] == "datatype"]
    by_type = collections.Counter(sql_base(p["sql_type"]) for p in datatype)
    no_range = collections.Counter(sql_base(p["sql_type"]) for p in datatype if not p["range"])
    match = collections.Counter(c["match"] for c in classes)
    coded = [p for p in properties if p["scheme"]]
    lines = [
        "# P3 Ontology report", "",
        "Generated by `scripts/build_ontology.py`. Do not edit by hand; re-run the script.", "",
        f"`{TTL}` declares **{len(classes)} classes**, **{kinds['datatype']} datatype properties**, "
        f"**{kinds['object']} object properties** and **{len(shared)} shared parent properties**.", "",
        "## Classes", "",
        "| Parent | Classes |", "|---|---:|",
        f"| A FIBO or OMG Commons class (P1 subclass match) | {match['subclass']} |",
        f"| None from FIBO or Commons; nearest class recorded as an annotation (P1 close match) | {match['close']} |",
        f"| None; no class matched in P1 | {match['none']} |",
        "", f"{sum(bool(c['cat_parents']) for c in classes)} classes are also subclasses of another CAT class, from the subtype links the DDL states:", "",
    ]
    lines += [f"- `{pascal(c['concept'])}` is a subclass of " + ", ".join(f"`{p}`" for p in c["cat_parents"])
              for c in classes if c["cat_parents"]]
    lines += ["", f"{len({c['target'] for c in classes if c['match'] == 'subclass'})} distinct FIBO and Commons classes are named as parents. "
              "None of their ontologies is imported.",
              "", "## Datatype properties", "",
              "| SQL type | Properties | OWL range |", "|---|---:|---|"]
    lines += [f"| {t} | {n} | {XSD.get(t, 'none: no OWL 2 datatype') } |" for t, n in sorted(by_type.items())]
    lines += ["", f"{sum(no_range.values())} datatype properties have no `rdfs:range`: "
              + ", ".join(f"{n} {t}" for t, n in sorted(no_range.items())) + ". `xsd:date` is not in the OWL 2 datatype map, "
              "so DATE columns carry `cat:sqlType` only and are typed in SHACL in P4.",
              "", "## Shared parent properties", "",
              "| Property | Columns attached | Same name, different comment, not attached |", "|---|---:|---:|"]
    lines += [f"| `cat:{camel(s['column'])}` | {s['members']} | {len(s['not_attached'])} |" for s in shared]
    lines += ["", "## Object properties", "",
              f"{kinds['object']} foreign keys that the DDL states and that resolve. {len(coded)} of them point at a "
              "reference entity and name its code list:", ""]
    lines += [f"- `{p['iri'][len(BASE):]}` -> `{pascal(p['target'])}`, code list `{p['scheme'][len(BASE):]}`" for p in coded]
    lines += ["", "## Left out, and why", "",
              f"- **{left_out['audit_columns']} audit columns** (names starting with `_`): load bookkeeping, not business content.",
              f"- **{len(left_out['subtype_links'])} foreign keys that are subtype links**: expressed as `rdfs:subClassOf`, not as properties.",
              f"- **{len(left_out['unverified_relationships'])} relationship stated only in the relationship matrix**: unverified, not built: "
              + "; ".join(f"`{r}`" for r in left_out["unverified_relationships"]) + ".",
              f"- **{len(left_out['unresolved_foreign_keys'])} stated foreign key that does not resolve**: kept as a datatype property: "
              + "; ".join(f"`{r}`" for r in left_out["unresolved_foreign_keys"]) + ".",
              f"- **{len(left_out['hub_links'])} Data Vault links** between the hub concepts: not modelled; see the P3 gate.",
              "- **NOT NULL, keys and allowed values**: SHACL, in P4.",
              "", "## Columns that look coded but state no reference table", "",
              f"{len(candidates)} columns have a comment naming a standard that a reference entity carries, but no stated foreign key. "
              "They are plain values in the ontology. `code_column_candidates.csv` lists them for an owner to confirm.", "",
              "| Phrase in the comment | Columns | Scheme it would be |", "|---|---:|---|"]
    by_hint = collections.Counter((c["phrase_in_comment"], c["candidate_scheme"]) for c in candidates)
    lines += [f"| {phrase} | {n} | `{scheme}` |" for (phrase, scheme), n in sorted(by_hint.items())]
    return "\n".join(lines) + "\n"


def render():
    problems, classes, properties, shared, candidates, left_out = build()
    if problems:
        return problems, {}, None
    class_rows = [{"class": pascal(c["concept"]), "iri": c["iri"], "concept": c["concept"], "kind": c["kind"], "area": c["area"],
                   "match": c["match"], "external_parent": c["target"] if c["match"] == "subclass" else "",
                   "close_match": c["target"] if c["match"] == "close" else "", "cat_parents": " ".join(c["cat_parents"]),
                   "code_list": c["scheme"], "source": c["source"]} for c in classes]
    property_rows = [{"property": p["iri"][len(BASE):], "iri": p["iri"], "kind": p["kind"], "domain": pascal(p["concept"]),
                      "range": pascal(p["target"]) if p["kind"] == "object" else p["range"], "sql_type": p["sql_type"],
                      "nullable_in_ddl": p["nullable"], "shared_parent": p["parent"][len(BASE):] if p["parent"] else "",
                      "code_list": p["scheme"], "source": p["source"]} for p in properties]
    files = {
        TTL: turtle(classes, properties, shared),
        os.path.join(OUT_DIR, "classes.csv"): to_csv(class_rows, list(class_rows[0])),
        os.path.join(OUT_DIR, "properties.csv"): to_csv(property_rows, list(property_rows[0])),
        os.path.join(OUT_DIR, "code_column_candidates.csv"): to_csv(
            candidates, ["entity", "attribute", "phrase_in_comment", "candidate_scheme", "status", "comment"]),
        os.path.join(OUT_DIR, "P3_ONTOLOGY_REPORT.md"): report(classes, properties, shared, candidates, left_out),
    }
    return [], files, classes


def probe(classes, strict, dl_budget):
    """Validate the committed ontology together with every ontology its external parents come from."""
    import validate_ontology
    ontologies = sorted({c["target"][:c["target"].rfind("/") + 1] for c in classes if c["match"] == "subclass"})
    with tempfile.TemporaryDirectory() as tmp:
        onto = os.path.join(tmp, "ontology", "ontology")
        shutil.copytree(os.path.join(REPO, "ontology", "ontology"), onto)
        with open(os.path.join(onto, "full-imports-probe.ttl"), "w", encoding="utf-8") as fh:
            fh.write("@prefix owl: <http://www.w3.org/2002/07/owl#> .\n"
                     f"<{BASE}probe/full-imports/> a owl:Ontology ;\n    owl:imports "
                     + " ,\n        ".join(f"<{i}>" for i in ontologies) + " .\n")
        os.symlink(os.path.join(REPO, "ontology", "imports"), os.path.join(tmp, "ontology", "imports"))
        log(f"[ontology] probe: the committed ontology plus {len(ontologies)} FIBO and Commons ontologies imported in full.")
        return validate_ontology.main(["--root", tmp, "--dl-budget", str(dl_budget)] + (["--strict"] if strict else []))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="Fail if the committed files are stale; write nothing.")
    ap.add_argument("--probe", action="store_true", help="Validate together with the parents' ontologies, imported in full.")
    ap.add_argument("--strict", action="store_true", help="With --probe: run the validator in strict mode, as CI does.")
    ap.add_argument("--dl-budget", type=float, default=120, metavar="SECONDS",
                    help="With --probe: time allowed for HermiT on everything before the fallbacks run (default 120).")
    args = ap.parse_args(argv)
    problems, rendered, classes = render()
    if problems:
        for p in problems:
            log("[ontology][FAIL] " + p)
        log(f"[ontology] FAILED with {len(problems)} problem(s).")
        return 1
    if args.probe:
        return probe(classes, args.strict, args.dl_budget)
    if args.check:
        stale = [rel for rel, content in rendered.items()
                 if not os.path.exists(os.path.join(REPO, rel))
                 or open(os.path.join(REPO, rel), encoding="utf-8").read() != content]
        if stale:
            log("[ontology][FAIL] stale or missing: " + ", ".join(sorted(stale))
                + ". Run python3 scripts/build_ontology.py and commit the result.")
            return 1
        log("[ontology] the ontology files are up to date.")
        return 0
    os.makedirs(os.path.join(REPO, OUT_DIR), exist_ok=True)
    for rel, content in rendered.items():
        with open(os.path.join(REPO, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(content)
    log(f"[ontology] wrote {', '.join(sorted(rendered))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
