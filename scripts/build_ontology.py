#!/usr/bin/env python3
"""P3 Ontology: build the core module of the CAT ontology from the P0, P1 and P2 outputs.

Generated, never edited by hand:

  ontology/ontology/cat-core.ttl          classes and properties
  ontology/core/classes.csv               one row per class
  ontology/core/properties.csv            one row per property
  ontology/core/code_columns.csv          every property tied to a code list, and on what evidence
  ontology/core/P3_ONTOLOGY_REPORT.md     counts and what was left out

The rules, each decided before the build and recorded in CLAUDE.md:

  Classes      One per concept in ontology/extract/scope.csv, and one per Data
               Vault link between hub concepts (a relationship that carries
               columns of its own). The name is the DDL name in PascalCase;
               ontology/core/name_overrides.csv, written by hand, can replace it.
  Parents      A P1 subclass match becomes rdfs:subClassOf. The FIBO or Commons
               parent is named by IRI and declared here; its ontology is not
               imported. A P1 close match is recorded as an annotation, and so
               is a close or broader match of the second pass (FINOS CDM and
               ISO 20022), by the name of the target. A
               subtype link the DDL states (a foreign key that is the entity's
               whole primary key) becomes rdfs:subClassOf between two CAT classes.
  Columns      Audit columns (names starting with "_") and Data Vault load
               columns are left out. A foreign key the DDL states, and that
               resolves, becomes an object property; so does a link's key
               column that names a hub. Every other column becomes a datatype
               property of its own table, named <Class>.<column in camelCase>.
  Ranges       A datatype property gets an rdfs:range only where the SQL type
               has an OWL 2 datatype. DATE has none (xsd:date is outside the
               OWL 2 datatype map), so DATE columns carry only cat:sqlType;
               SHACL types them in P4.
  Shared       Validity and lineage columns get a shared parent property, but
               only the columns whose DDL comment is word for word the common
               one for that column name.
  Code lists   A property names the P2 concept scheme its values come from
               when the DDL supports it, and the evidence is recorded: a stated
               foreign key to a reference entity; a CHECK constraint on the
               column; or a row of ontology/core/code_column_links.csv, written
               by hand, whose quoted words must be found in the DDL comment.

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
VERSION = BASE + "0.3.1/"
TAXONOMY = BASE + "taxonomy/"
TTL = os.path.join("ontology", "ontology", "cat-core.ttl")
OUT_DIR = os.path.join("ontology", "core")
SCOPE = os.path.join("ontology", "extract", "scope.csv")
ENTITIES = os.path.join("ontology", "extract", "entities.csv")
ATTRIBUTES = os.path.join("ontology", "extract", "attributes.csv")
RELATIONSHIPS = os.path.join("ontology", "extract", "relationships.csv")
HUB_ATTRIBUTES = os.path.join("ontology", "extract", "hub_concept_attributes.csv")
HUB_REFERENCES = os.path.join("ontology", "extract", "hub_concept_references.csv")
HUB_LINKS = os.path.join("ontology", "extract", "hub_concept_links.csv")
HUB_LINK_REFERENCES = os.path.join("ontology", "extract", "hub_link_references.csv")
HUB_LINK_ATTRIBUTES = os.path.join("ontology", "extract", "hub_link_attributes.csv")
ALIGNMENT = os.path.join("ontology", "alignment", "alignment_resolved.csv")
STANDARDS = os.path.join("ontology", "alignment", "second_pass", "standards_alignment_resolved.csv")
# (standard, match) of the second alignment pass -> the annotation property that records it
STANDARD_MATCH = {("cdm", "close"): "cdmCloseMatch", ("cdm", "broader"): "cdmBroadMatch",
                  ("iso20022", "close"): "iso20022CloseMatch", ("iso20022", "broader"): "iso20022BroadMatch"}
SCHEMES = os.path.join("ontology", "taxonomy", "schemes.csv")
CHECK_COLUMNS = os.path.join("ontology", "taxonomy", "check_columns.csv")
CODE_LINKS = os.path.join(OUT_DIR, "code_column_links.csv")
NAME_OVERRIDES = os.path.join(OUT_DIR, "name_overrides.csv")

# SQL type -> OWL 2 datatype. DATE is absent on purpose: xsd:date is not in the OWL 2 datatype map.
XSD = {"STRING": "xsd:string", "TIMESTAMP": "xsd:dateTime", "DECIMAL": "xsd:decimal", "INT": "xsd:integer",
       "BIGINT": "xsd:integer", "BOOLEAN": "xsd:boolean"}
# Column names that may get a shared parent property (validity and lineage columns).
SHARED_NAMES = ("record_source", "effective_date", "end_date", "effective_start_date", "effective_end_date",
                "is_active", "load_date", "last_updated_date")
# Phrases in a column comment that suggest the column holds a code from a reference list. Every
# column they flag must have a decision in ontology/core/code_column_links.csv.
CODE_HINTS = ("ISO 3166", "ISO 4217", "ISO 10383", "ISO 10962", "ISO 20275", "FIX tag 40", "FIX tag 59", "FIX tag 21")
_overrides = {}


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


def class_name(ddl_name):
    """The class name for a table or concept: its override if one is written, else PascalCase."""
    return _overrides.get(ddl_name) or pascal(ddl_name)


def words(name):
    return name.replace("_", " ").strip()


def lit(text, lang=None):
    escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "")
    return f'"{escaped}"' + (f"@{lang}" if lang else "")


def sql_base(data_type):
    return re.sub(r"[(<].*", "", data_type).strip().upper()


def build():
    """(problems, classes, properties, shared, coded, left_out)."""
    problems = []
    scope = read_csv(SCOPE)
    entities = {e["entity"]: e for e in read_csv(ENTITIES)}
    attributes = read_csv(ATTRIBUTES)
    alignment = {a["concept"]: a for a in read_csv(ALIGNMENT)}
    standards = collections.defaultdict(list)
    for a in read_csv(STANDARDS):
        if (a["standard"], a["match"]) in STANDARD_MATCH:
            standards[a["concept"]].append((STANDARD_MATCH[(a["standard"], a["match"])], a["target_qualified_name"]))
    scheme_rows = read_csv(SCHEMES)
    scheme_of_entity = {s["reference_entity"]: s for s in scheme_rows if s["reference_entity"]}
    scheme_by_id = {s["scheme"]: s for s in scheme_rows}
    check = {(c["table"], c["column"]): c for c in read_csv(CHECK_COLUMNS)}
    relationships = read_csv(RELATIONSHIPS)
    links = read_csv(HUB_LINKS)
    concepts = [s["concept"] for s in scope]

    _overrides.clear()
    known_names = set(concepts) | {link["link"] for link in links}
    for row in read_csv(NAME_OVERRIDES):
        if row["ddl_name"] not in known_names:
            problems.append(f"{NAME_OVERRIDES}: {row['ddl_name']} is not a concept or link")
        elif not re.fullmatch(r"[A-Z][A-Za-z0-9]*", row["class_name"]):
            problems.append(f"{NAME_OVERRIDES}: {row['class_name']} is not a PascalCase name")
        elif not row["reason"].strip():
            problems.append(f"{NAME_OVERRIDES}: {row['ddl_name']}: a reason is required")
        else:
            _overrides[row["ddl_name"]] = row["class_name"]

    for name, n in collections.Counter(class_name(c) for c in known_names).items():
        if n > 1:
            problems.append(f"class name {name} is produced by {n} tables")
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

    # --- classes: the concepts in scope, then the links ---
    classes = []
    for s in scope:
        name, a = s["concept"], alignment.get(s["concept"], {})
        classes.append({
            "concept": name, "iri": BASE + class_name(name), "kind": s["kind"], "area": s["area"],
            "label": words(name), "definition": s["description"],
            "source": f"{s['source_file']}: table {s['source_table']} (line {s['line']})",
            "match": a.get("match", ""), "target": a.get("target_iri", ""), "target_label": a.get("target_label", ""),
            "target_file": a.get("target_file", ""), "target_version": a.get("target_version_iri", ""),
            "rationale": a.get("rationale", ""),
            "cat_parents": [class_name(r["target_entity"]) for (src, _), r in sorted(subtype.items()) if src == name],
            "scheme": scheme_of_entity.get(name, {}).get("iri", ""),
            "standards": sorted(standards.get(name, [])),
        })
    for link in links:
        classes.append({
            "concept": link["link"], "iri": BASE + class_name(link["link"]), "kind": "hub_link",
            "area": link["source_file"].split("/")[1], "label": words(link["link"]), "definition": link["description"],
            "source": f"{link['source_file']}: table {link['link']} (line {link['line']})",
            "match": "", "target": "", "target_label": "", "target_file": "", "target_version": "",
            "rationale": "", "cat_parents": [], "scheme": "", "standards": [],
        })

    # --- properties ---
    properties = []

    def add(kind, concept, column, data_type, nullable, comment, source, target=""):
        properties.append({
            "iri": f"{BASE}{class_name(concept)}.{camel(column)}", "kind": kind, "concept": concept, "column": column,
            "label": words(column), "definition": comment, "sql_type": data_type,
            "range": XSD.get(sql_base(data_type), "") if kind == "datatype" else "",
            "nullable": nullable, "source": source, "target": target, "parent": "", "note": "",
            "scheme": "", "collection": "", "code_basis": "", "code_note": "",
        })
        return properties[-1]

    def code(prop, scheme_iri, basis, note, collection=""):
        prop.update(scheme=scheme_iri, code_basis=basis, code_note=note, collection=collection)

    def code_from_check(prop, table, column):
        if (table, column) in check:
            c = check[(table, column)]
            code(prop, c["scheme_iri"], "check_constraint",
                 f"[VERIFIED] A CHECK constraint on {table}.{column} allows {c['values_allowed']} values of this code list.",
                 c["collection_iri"])

    by_column = {}
    for a in attributes:
        if a["audit_column"] == "yes":
            continue
        entity, column = a["entity"], a["attribute"]
        source = f"{a['source_file']}: {entity}.{column} (line {a['line']})"
        key = (entity, column)
        if key in subtype:
            continue        # expressed as rdfs:subClassOf, not as a property
        if key in stated:
            r = stated[key]
            prop = add("object", entity, column, a["data_type"], a["nullable"], a["comment"], source, r["target_entity"])
            target_scheme = scheme_of_entity.get(r["target_entity"])
            if target_scheme:
                code(prop, target_scheme["iri"], "foreign_key",
                     f"[VERIFIED] The DDL states a foreign key to {r['target_entity']}, whose codes this list holds.")
        else:
            prop = add("datatype", entity, column, a["data_type"], a["nullable"], a["comment"], source)
            if a["references"]:
                prop["note"] = (f"The DDL comment states a foreign key to {a['references']}, which is not an entity or "
                                "attribute of the model, so the column is kept as a plain value.")
        by_column[key] = (prop, a)

    seen = {}
    for h in read_csv(HUB_ATTRIBUTES):
        if h["technical"] == "yes":
            continue
        key = (h["concept"], h["attribute"])
        source = f"{h['source_file']}: {h['source_table']}.{h['attribute']} (line {h['line']})"
        if key in seen:
            seen[key]["source"] += "; " + source     # the same column on the hub and on a satellite
        else:
            seen[key] = add("datatype", h["concept"], h["attribute"], h["data_type"], h["nullable"], h["comment"], source)
        if not seen[key]["scheme"]:
            code_from_check(seen[key], h["source_table"], h["attribute"])

    # A foreign key one hub declares to another: the leg of a multi-leg order names its order.
    for r in read_csv(HUB_REFERENCES):
        if r["target_kind"] == "none":
            continue
        add("object", r["concept"], r["column"], "STRING", r["nullable"],
            f"The {words(r['target_concept'])} this {words(r['concept'])} belongs to, through the hash key of "
            f"{r['references_hub']}. The DDL declares the foreign key ({r['constraint']}).",
            f"{r['source_file']}: {r['source_table']}.{r['column']} (line {r['line']})", r["target_concept"])

    link_targets = collections.Counter()
    for r in read_csv(HUB_LINK_REFERENCES):
        if r["target_kind"] == "none":
            continue
        source = f"{r['source_file']}: {r['link']}.{r['column']} (line {r['line']})"
        add("object", r["link"], r["column"], "STRING", "no",
            f"The {words(r['target_concept'])} this link refers to, through the hash key of {r['references_hub']}.",
            source, r["target_concept"])
        link_targets[r["link"]] += 1
    seen = {}
    for h in read_csv(HUB_LINK_ATTRIBUTES):
        if h["technical"] == "yes":
            continue
        key = (h["link"], h["attribute"])
        source = f"{h['source_file']}: {h['source_table']}.{h['attribute']} (line {h['line']})"
        if key in seen:
            seen[key]["source"] += "; " + source
        else:
            seen[key] = add("datatype", h["link"], h["attribute"], h["data_type"], h["nullable"], h["comment"], source)
        if not seen[key]["scheme"]:
            code_from_check(seen[key], h["source_table"], h["attribute"])

    for iri, n in collections.Counter(p["iri"] for p in properties).items():
        if n > 1:
            problems.append(f"property IRI {iri} is produced {n} times")

    # --- code lists from the hand-written, quote-checked table ---
    decisions = {}
    for row in read_csv(CODE_LINKS):
        key, where = (row["entity"], row["attribute"]), f"{CODE_LINKS}: {row['entity']}.{row['attribute']}"
        if key in decisions:
            problems.append(f"{where}: listed more than once")
            continue
        decisions[key] = row
        if key not in by_column:
            problems.append(f"{where}: not a business column of the model")
            continue
        prop, attribute = by_column[key]
        if row["decision"] not in ("link", "no_link") or row["evidence"] not in ("column_comment", "reference_comment"):
            problems.append(f"{where}: decision must be link or no_link, and evidence column_comment or reference_comment")
            continue
        if row["decision"] == "no_link":
            if row["quote"] not in attribute["comment"] or not row["note"].strip():
                problems.append(f"{where}: a no_link row needs a quote found in the column comment and a note")
            continue
        scheme = scheme_by_id.get(row["scheme"])
        if scheme is None:
            problems.append(f"{where}: {row['scheme']} is not a concept scheme")
            continue
        if prop["kind"] != "datatype" or prop["scheme"]:
            problems.append(f"{where}: the column already has a relationship or a code list")
            continue
        if row["evidence"] == "column_comment":
            text, said_by = attribute["comment"], f"The DDL comment of {row['entity']}.{row['attribute']}"
        else:
            text = entities.get(scheme["reference_entity"], {}).get("description", "")
            said_by = f"The DDL comment of {scheme['reference_entity']}"
        if not row["quote"].strip() or row["quote"] not in text:
            problems.append(f"{where}: the quote is not in the DDL comment it is attributed to")
            continue
        note = f"[VERIFIED] {said_by} says: '{row['quote']}'. [INFERRED] The column takes its values from this code list."
        code(prop, scheme["iri"], row["evidence"], note + (" " + row["note"].strip() if row["note"].strip() else ""))
    for (entity, column), (prop, attribute) in by_column.items():
        if entity.startswith("ref_") or prop["kind"] != "datatype" or prop["scheme"]:
            continue
        hint = next((h for h in CODE_HINTS if h in attribute["comment"]), None)
        if hint and (entity, column) not in decisions:
            problems.append(f"{entity}.{column}: its comment mentions {hint} but {CODE_LINKS} has no decision for it")

    # --- reference-table comments that name a column the model does not have ---
    columns = {(a["entity"], a["attribute"]) for a in attributes}
    dangling = []
    for name, e in sorted(entities.items()):
        clause = re.search(r"enforces ([^;]+)", e["description"]) if name.startswith("ref_") else None
        for table, column in re.findall(r"\b([a-z_]+)\.([a-z_]+)\b", clause.group(1)) if clause else []:
            if (table, column) not in columns:
                dangling.append(f"{name} says it enforces {table}.{column}")

    # --- shared parent properties for validity and lineage columns ---
    shared = []
    iris = {p["iri"] for p in properties}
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

    coded = [p for p in properties if p["scheme"]]
    left_out = {
        "audit_columns": sum(a["audit_column"] == "yes" for a in attributes),
        "subtype_links": sorted(f"{s}.{c}" for s, c in subtype),
        "unverified_relationships": [f"{r['source_entity']}.{r['source_attribute']} -> {r['target_entity']}.{r['target_attribute']}"
                                     for r in unverified],
        "unresolved_foreign_keys": [f"{r['source_entity']}.{r['source_attribute']} -> {r['target_entity']}" for r in unresolved],
        "links_without_a_hub": sorted(link["link"] for link in links if not link_targets[link["link"]]),
        "no_link_decisions": sorted(f"{e}.{a}: {r['note']}" for (e, a), r in decisions.items() if r["decision"] == "no_link"),
        "dangling_reference_statements": dangling,
    }
    return problems, classes, properties, shared, coded, left_out


# --- output --------------------------------------------------------------------

def turtle(classes, properties, shared):
    out = [
        "# CAT Trade Lifecycle Ontology - core module.",
        "#",
        "# Generated by scripts/build_ontology.py from ontology/extract/, ontology/alignment/,",
        "# ontology/taxonomy/ and the hand-written tables under ontology/core/. Do not edit by hand.",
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
        "cat:cdmCloseMatch",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "CDM close match"@en ;',
        '    skos:definition "qualified name of the FINOS CDM type that means nearly the same thing as this class"@en .',
        "",
        "cat:cdmBroadMatch",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "CDM broad match"@en ;',
        '    skos:definition "qualified name of a FINOS CDM type that is more general than this class"@en .',
        "",
        "cat:iso20022CloseMatch",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "ISO 20022 close match"@en ;',
        '    skos:definition "name of the ISO 20022 business component, code set or identifier set that means nearly the same thing as this class"@en .',
        "",
        "cat:iso20022BroadMatch",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "ISO 20022 broad match"@en ;',
        '    skos:definition "name of an ISO 20022 business component that is more general than this class"@en .',
        "",
        "cat:codeList",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "code list"@en ;',
        '    skos:definition "concept scheme holding the codes of a reference entity, or the scheme a property draws its values from"@en .',
        "",
        "cat:allowedValues",
        "    a owl:AnnotationProperty ;",
        '    rdfs:label "allowed values"@en ;',
        '    skos:definition "collection of the concepts a CHECK constraint allows in the column this property comes from"@en .',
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
        lines = [f"cat:{class_name(c['concept'])}", "    a owl:Class ;"]
        if parents:
            lines.append("    rdfs:subClassOf " + " , ".join(parents) + " ;")
        lines.append(f"    rdfs:label {lit(c['label'], 'en')} ;")
        if c["definition"]:
            lines.append(f"    skos:definition {lit(c['definition'], 'en')} ;")
        if c["match"] == "close":
            lines.append(f"    cat:closeMatchClass <{c['target']}> ;")
        for prop, target in c["standards"]:
            lines.append(f"    cat:{prop} {lit(target)} ;")
        if c["scheme"]:
            lines.append(f"    cat:codeList <{c['scheme']}> ;")
        if c["kind"] == "hub_link":
            note = ("Relationship class for a Data Vault link: it connects the classes its object properties point at "
                    "and carries the link's own columns. It is not one of the concepts aligned in P1.")
        elif c["match"] == "none":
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
        lines.append(f"    rdfs:domain cat:{class_name(p['concept'])} ;")
        if p["kind"] == "object":
            lines.append(f"    rdfs:range cat:{class_name(p['target'])} ;")
        elif p["range"]:
            lines.append(f"    rdfs:range {p['range']} ;")
        lines.append(f"    rdfs:label {lit(p['label'], 'en')} ;")
        if p["definition"]:
            lines.append(f"    skos:definition {lit(p['definition'], 'en')} ;")
        if p["scheme"]:
            lines.append(f"    cat:codeList <{p['scheme']}> ;")
        if p["collection"]:
            lines.append(f"    cat:allowedValues <{p['collection']}> ;")
        for note in (p["note"], p["code_note"]):
            if note:
                lines.append(f"    skos:editorialNote {lit(note, 'en')} ;")
        lines += [f"    cat:sqlType {lit(p['sql_type'])} ;", f"    dcterms:source {lit(p['source'])} ."]
        out += [""] + lines
    return "\n".join(out) + "\n"


def to_csv(rows, fields):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=fields, lineterminator="\n", extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def report(classes, properties, shared, coded, left_out):
    kinds = collections.Counter(p["kind"] for p in properties)
    datatype = [p for p in properties if p["kind"] == "datatype"]
    by_type = collections.Counter(sql_base(p["sql_type"]) for p in datatype)
    no_range = collections.Counter(sql_base(p["sql_type"]) for p in datatype if not p["range"])
    concepts = [c for c in classes if c["kind"] != "hub_link"]
    link_classes = [c for c in classes if c["kind"] == "hub_link"]
    match = collections.Counter(c["match"] for c in concepts)
    basis = collections.Counter(p["code_basis"] for p in coded)
    wording = {"foreign_key": "A stated foreign key to a reference entity", "check_constraint": "A CHECK constraint on the column",
               "column_comment": "The column's own DDL comment names the standard (reviewed by hand)",
               "reference_comment": "The reference table's DDL comment names the column (reviewed by hand)"}
    lines = [
        "# P3 Ontology report", "",
        "Generated by `scripts/build_ontology.py`. Do not edit by hand; re-run the script.", "",
        f"`{TTL}` declares **{len(classes)} classes**, **{kinds['datatype']} datatype properties**, "
        f"**{kinds['object']} object properties** and **{len(shared)} shared parent properties**.", "",
        "## Classes", "",
        f"{len(concepts)} classes for the concepts in scope and {len(link_classes)} relationship classes for Data Vault links.", "",
        "| Parent of a concept class | Classes |", "|---|---:|",
        f"| A FIBO or OMG Commons class (P1 subclass match) | {match['subclass']} |",
        f"| None from FIBO or Commons; nearest class recorded as an annotation (P1 close match) | {match['close']} |",
        f"| None; no class matched in P1 | {match['none']} |",
        "", f"{sum(bool(c['cat_parents']) for c in classes)} classes are also subclasses of another CAT class, from the subtype links the DDL states:", "",
    ]
    lines += [f"- `{class_name(c['concept'])}` is a subclass of " + ", ".join(f"`{p}`" for p in c["cat_parents"])
              for c in classes if c["cat_parents"]]
    standard = collections.Counter(prop for c in classes for prop, _ in c["standards"])
    lines += ["", "### Matches in other standards", "",
              "The second alignment pass compares each concept with FINOS CDM and ISO 20022. Neither has IRIs to point at, "
              "so a close or broader match is recorded on the class as an annotation holding the name of the target.", "",
              "| Annotation | Classes that carry it |", "|---|---:|"]
    lines += [f"| `cat:{prop}` | {standard[prop]} |" for prop in STANDARD_MATCH.values()]
    lines += ["", f"{len({c['target'] for c in classes if c['match'] == 'subclass'})} distinct FIBO and Commons classes are named as parents. "
              "None of their ontologies is imported.",
              "", "### Relationship classes for Data Vault links", "",
              "| Class | Connects | Own attributes |", "|---|---|---:|"]
    for c in link_classes:
        targets = sorted({class_name(p["target"]) for p in properties if p["concept"] == c["concept"] and p["kind"] == "object"})
        own = sum(p["concept"] == c["concept"] and p["kind"] == "datatype" for p in properties)
        lines.append(f"| `{class_name(c['concept'])}` | " + (", ".join(f"`{t}`" for t in targets) or "no hub") + f" | {own} |")
    lines += ["", "## Datatype properties", "", "| SQL type | Properties | OWL range |", "|---|---:|---|"]
    lines += [f"| {t} | {n} | {XSD.get(t, 'none: no OWL 2 datatype')} |" for t, n in sorted(by_type.items())]
    lines += ["", f"{sum(no_range.values())} datatype properties have no `rdfs:range`: "
              + ", ".join(f"{n} {t}" for t, n in sorted(no_range.items())) + ". `xsd:date` is not in the OWL 2 datatype map, "
              "so DATE columns carry `cat:sqlType` only and are typed in SHACL in P4.",
              "", "## Shared parent properties", "",
              "| Property | Columns attached | Same name, different comment, not attached |", "|---|---:|---:|"]
    lines += [f"| `cat:{camel(s['column'])}` | {s['members']} | {len(s['not_attached'])} |" for s in shared]
    lines += ["", "## Properties tied to a code list", "",
              f"{len(coded)} properties name the concept scheme their values come from. `code_columns.csv` lists each with its evidence.", "",
              "| Evidence | Properties | Label |", "|---|---:|---|"]
    lines += [f"| {wording[k]} | {basis.get(k, 0)} | {'[VERIFIED]' if k in ('foreign_key', 'check_constraint') else '[VERIFIED] quote, [INFERRED] link'} |"
              for k in wording]
    by_scheme = collections.Counter(p["scheme"][len(BASE):] for p in coded)
    lines += ["", "| Code list | Properties |", "|---|---:|"] + [f"| `{k}` | {v} |" for k, v in sorted(by_scheme.items())]
    lines += ["", "Columns reviewed and deliberately not tied to a code list:", ""]
    lines += [f"- `{d.split(':', 1)[0]}`:{d.split(':', 1)[1]}" for d in left_out["no_link_decisions"]] or ["- none"]
    lines += ["", "## Left out, and why", "",
              f"- **{left_out['audit_columns']} audit columns** (names starting with `_`), and the Data Vault load columns of hubs, "
              "satellites and links: load bookkeeping, not business content.",
              f"- **{len(left_out['subtype_links'])} foreign keys that are subtype links**: expressed as `rdfs:subClassOf`, not as properties.",
              f"- **{len(left_out['unverified_relationships'])} relationships stated only in the relationship matrix**"
              + (": " + "; ".join(f"`{r}`" for r in left_out["unverified_relationships"]) if left_out["unverified_relationships"] else "") + ".",
              f"- **{len(left_out['unresolved_foreign_keys'])} stated foreign key that does not resolve**, kept as a datatype property: "
              + "; ".join(f"`{r}`" for r in left_out["unresolved_foreign_keys"]) + ".",
              f"- **{len(left_out['links_without_a_hub'])} link whose key columns name no hub**: it has a class and attributes but no relationships: "
              + ", ".join(f"`{name}`" for name in left_out["links_without_a_hub"]) + ".",
              "- **NOT NULL, keys and allowed values**: SHACL, in P4.",
              "", "## Reference-table comments that name a column the model does not have", "",
              "Each reference table's comment says which columns it enforces. These statements point at a table and column",
              "that do not exist, so they support no link:", ""]
    lines += [f"- {d}" for d in left_out["dangling_reference_statements"]] or ["- none"]
    return "\n".join(lines) + "\n"


def render():
    problems, classes, properties, shared, coded, left_out = build()
    if problems:
        return problems, {}, None
    class_rows = [{"class": class_name(c["concept"]), "iri": c["iri"], "ddl_name": c["concept"], "kind": c["kind"], "area": c["area"],
                   "match": c["match"], "external_parent": c["target"] if c["match"] == "subclass" else "",
                   "close_match": c["target"] if c["match"] == "close" else "", "cat_parents": " ".join(c["cat_parents"]),
                   **{prop: " ".join(t for q, t in c["standards"] if q == prop) for prop in STANDARD_MATCH.values()},
                   "code_list": c["scheme"], "source": c["source"]} for c in classes]
    property_rows = [{"property": p["iri"][len(BASE):], "iri": p["iri"], "kind": p["kind"], "domain": class_name(p["concept"]),
                      "range": class_name(p["target"]) if p["kind"] == "object" else p["range"], "sql_type": p["sql_type"],
                      "nullable_in_ddl": p["nullable"], "shared_parent": p["parent"][len(BASE):] if p["parent"] else "",
                      "code_list": p["scheme"], "source": p["source"]} for p in properties]
    code_rows = [{"property": p["iri"][len(BASE):], "kind": p["kind"], "code_list": p["scheme"], "evidence": p["code_basis"],
                  "allowed_values": p["collection"], "note": p["code_note"], "source": p["source"]} for p in coded]
    files = {
        TTL: turtle(classes, properties, shared),
        os.path.join(OUT_DIR, "classes.csv"): to_csv(class_rows, list(class_rows[0])),
        os.path.join(OUT_DIR, "properties.csv"): to_csv(property_rows, list(property_rows[0])),
        os.path.join(OUT_DIR, "code_columns.csv"): to_csv(
            code_rows, ["property", "kind", "code_list", "evidence", "allowed_values", "note", "source"]),
        os.path.join(OUT_DIR, "P3_ONTOLOGY_REPORT.md"): report(classes, properties, shared, coded, left_out),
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
