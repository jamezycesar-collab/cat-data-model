#!/usr/bin/env python3
"""P4 Constraints: generate the SHACL shapes of the core module, and the fixtures that prove them.

OWL says what things are; SHACL says what a valid record looks like. Every
constraint here restates something the DDL declares. Nothing is invented and
nothing is read from a column name.

  ontology/shapes/cat-core-shapes.ttl           the shapes
  ontology/constraints/property_shapes.csv      one row per property shape
  ontology/constraints/keys.csv                 one row per class: its key, or why it has none
  ontology/constraints/value_lists.csv          one row per list of allowed values
  ontology/constraints/fixtures.csv             one row per fixture: what it shows and the result expected
  ontology/constraints/P4_CONSTRAINTS_REPORT.md
  ontology/validation/sample_data/*.ttl         generated fixtures

What becomes a constraint, and how strong it is:

  Violation (the DDL declares it)
    type          sh:datatype from the column's SQL type. DATE is xsd:date here;
                  OWL 2 DL has no such datatype, which is why P3 left it out.
    number range  INT and BIGINT bounds; for DECIMAL(p,s) the whole-number part
                  allows p-s digits. The scale s is not expressed.
    NOT NULL      sh:minCount 1
    one value     sh:maxCount 1: a column holds one value per row. An ARRAY
                  column may hold several.
    foreign key   sh:class, the class of the table referred to
    CHECK         sh:in, the values the constraint lists
    primary key   a SPARQL constraint: no other record has the same key values.
                  Each key is a shape of its own, because SHACL takes the
                  severity from the shape and a hub's business key is a warning.

  Warning (read from a DDL comment, so an inference)
    code list     the value should be a code of the list the comment names. Also a
                  warning because the country, currency and market lists are
                  snapshots, while the pipelines load current lists at run time.
    format        a length a comment states (ontology/constraints/format_constraints.csv)
    hub key       a business key a hub's comment states (ontology/constraints/hub_keys.csv)

A record is a node. For an entity that is one row of its table. For a Data
Vault hub concept it is the hub row together with its satellite rows: a hub may
have no row in a satellite, or several over time, so a satellite column gets a
type and a value list but neither "required" nor "one value".

Usage:
  python3 scripts/build_shapes.py            write the files
  python3 scripts/build_shapes.py --check    fail if the committed files are stale
"""
import argparse
import collections
import csv
import io
import os
import re
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_ontology as bo  # noqa: E402
import vendor_imports  # noqa: E402

BASE = bo.BASE
SHAPES = BASE + "shapes/"
EXAMPLE = BASE + "example/"
TTL = os.path.join("ontology", "shapes", "cat-core-shapes.ttl")
OUT_DIR = os.path.join("ontology", "constraints")
FIXTURE_DIR = os.path.join("ontology", "validation", "sample_data")
REPORT = os.path.join(OUT_DIR, "P4_CONSTRAINTS_REPORT.md")
FORMATS = os.path.join(OUT_DIR, "format_constraints.csv")
HUB_KEYS = os.path.join(OUT_DIR, "hub_keys.csv")
CLASSES = os.path.join("ontology", "core", "classes.csv")
PROPERTIES = os.path.join("ontology", "core", "properties.csv")
CODE_COLUMNS = os.path.join("ontology", "core", "code_columns.csv")
ENTITIES = os.path.join("ontology", "extract", "entities.csv")
CATALOG = "docs/entity_catalog_expanded.md"
ATTRIBUTES = os.path.join("ontology", "extract", "attributes.csv")
SCOPE = os.path.join("ontology", "extract", "scope.csv")
ENUMERATIONS = os.path.join("ontology", "extract", "enumerations.csv")
HUB_ATTRIBUTES = os.path.join("ontology", "extract", "hub_concept_attributes.csv")
LINK_ATTRIBUTES = os.path.join("ontology", "extract", "hub_link_attributes.csv")
SCHEMES = os.path.join("ontology", "taxonomy", "schemes.csv")
REFERENCE_SCHEMES = os.path.join("ontology", "taxonomy", "reference_schemes.csv")
TAXONOMY_TTL = os.path.join("ontology", "ontology", "cat-taxonomy.ttl")
IMPORTS = os.path.join("ontology", "imports")

DATATYPE = {"STRING": "xsd:string", "TIMESTAMP": "xsd:dateTime", "DATE": "xsd:date", "DECIMAL": "xsd:decimal",
            "BOOLEAN": "xsd:boolean", "INT": "xsd:integer", "BIGINT": "xsd:integer"}
INTEGER_BOUNDS = {"INT": (-2 ** 31, 2 ** 31 - 1), "BIGINT": (-2 ** 63, 2 ** 63 - 1)}
SOURCE = re.compile(r"^(?P<file>\S+): (?P<table>\w+)\.(?P<column>\w+) \(line (?P<line>\d+)\)$")
ALLOWED_PREFIX = BASE + "collection/allowed_values/"
INFERRED_EVIDENCE = ("column_comment", "reference_comment")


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


def type_facts(sql_type):
    """What a SQL type says about a value: datatype, whether it is an array, and numeric bounds.

    Bounds are (lower, upper, inclusive). DECIMAL(p,s) allows p-s digits before the point, so the
    value lies strictly between -10^(p-s) and 10^(p-s).
    """
    array = re.fullmatch(r"ARRAY<(.+)>", sql_type.strip(), re.I)
    element = array.group(1) if array else sql_type
    base = bo.sql_base(element)
    if base not in DATATYPE:
        raise ValueError(f"no datatype is defined for the SQL type {sql_type}")
    facts = {"datatype": DATATYPE[base], "array": bool(array), "bounds": None, "base": base}
    if base in INTEGER_BOUNDS:
        facts["bounds"] = (*INTEGER_BOUNDS[base], True)
    elif base == "DECIMAL":
        m = re.fullmatch(r"DECIMAL\((\d+)\s*,\s*(\d+)\)", element.strip(), re.I)
        if m:
            limit = 10 ** (int(m.group(1)) - int(m.group(2)))
            facts["bounds"] = (-limit, limit, False)
    return facts


# ---------------------------------------------------------------- value lists

def scheme_notations():
    """{scheme IRI: sorted notations} read from the generated taxonomy."""
    import rdflib
    from rdflib.namespace import SKOS
    g = rdflib.Graph()
    g.parse(os.path.join(REPO, TAXONOMY_TTL), format="turtle")
    found = collections.defaultdict(set)
    for concept, scheme in g.subject_objects(SKOS.inScheme):
        for notation in g.objects(concept, SKOS.notation):
            found[str(scheme)].add(str(notation))
    return {k: sorted(v) for k, v in found.items()}


def vendored_tags(ontology_iri, class_iris):
    """(sorted tags, file) of the individuals of the given classes in one vendored ontology."""
    import rdflib
    from rdflib import RDF, URIRef
    table = vendor_imports.lookup_table(vendor_imports.load_manifest(os.path.join(REPO, IMPORTS)) or [])
    entry = table.get(vendor_imports.norm(ontology_iri))
    if entry is None:
        raise ValueError(f"{ontology_iri} is not a vendored ontology")
    path = os.path.join(REPO, IMPORTS, entry["path"])
    g = rdflib.Graph()
    g.parse(path, format=vendor_imports.FORMATS[os.path.splitext(path)[1]])
    tag_predicates = {p for p in g.predicates() if str(p).endswith("/hasTag")}
    if len(tag_predicates) != 1:
        raise ValueError(f"{entry['path']}: expected one hasTag property, found {len(tag_predicates)}")
    tag = tag_predicates.pop()
    tags = set()
    for class_iri in class_iris:
        individuals = set(g.subjects(RDF.type, URIRef(class_iri)))
        if not individuals:
            raise ValueError(f"no individual of {class_iri} in {entry['path']}")
        for individual in individuals:
            values = [str(v) for v in g.objects(individual, tag)]
            if len(values) != 1:
                raise ValueError(f"{individual} has {len(values)} tags")
            tags.add(values[0])
    return sorted(tags), os.path.join(IMPORTS, entry["path"]).replace(os.sep, "/")


def build_value_lists(code_columns, problems):
    """({list id: list}, {property name: (list id, severity, note)})."""
    lists, by_property = {}, {}
    enumerations = collections.defaultdict(list)
    for e in read_csv(ENUMERATIONS):
        enumerations[(e["table"], e["column"])].append(e["value"])
    schemes = {s["iri"]: s for s in read_csv(SCHEMES)}
    reference = {r["entity"]: r for r in read_csv(REFERENCE_SCHEMES)}
    notations = None
    for c in code_columns:
        if c["evidence"] == "check_constraint":
            if not c["allowed_values"].startswith(ALLOWED_PREFIX):
                problems.append(f"{c['property']}: a CHECK-constrained column with no collection of allowed values")
                continue
            table, column = c["allowed_values"][len(ALLOWED_PREFIX):].split(".", 1)
            values = sorted(enumerations.get((table, column), []))
            if not values:
                problems.append(f"{c['property']}: no CHECK values for {table}.{column} in {ENUMERATIONS}")
                continue
            list_id = f"allowed.{table}.{column}"
            lists[list_id] = {"id": list_id, "values": values, "severity": "Violation", "scheme": c["code_list"],
                              "source": f"[VERIFIED] the CHECK constraint on {table}.{column}"}
            by_property[c["property"]] = (list_id, "Violation", lists[list_id]["source"])
        elif c["evidence"] in INFERRED_EVIDENCE and c["kind"] == "datatype":
            scheme = schemes.get(c["code_list"])
            if scheme is None:
                problems.append(f"{c['property']}: {c['code_list']} is not a scheme in {SCHEMES}")
                continue
            list_id = f"codes.{scheme['scheme']}"
            if list_id not in lists:
                if scheme["values_status"] == "vendored_ontology":
                    row = reference[scheme["reference_entity"]]
                    try:
                        values, where = vendored_tags(row["vendored_ontology"], row["value_classes"].split())
                    except ValueError as e:
                        problems.append(f"{c['property']}: {e}")
                        continue
                    source = (f"[VERIFIED] {len(values)} codes read from the vendored snapshot {where}. "
                              "The pipelines load the current list at run time, so a code outside the snapshot is a warning.")
                elif int(scheme["concepts"] or 0) > 0:
                    if notations is None:
                        notations = scheme_notations()
                    values = notations.get(scheme["iri"], [])
                    source = f"[VERIFIED] {len(values)} notations of {scheme['iri']} in {TAXONOMY_TTL}"
                else:
                    values, source = [], "The list has no values in the repository, so nothing is checked."
                lists[list_id] = {"id": list_id, "values": values, "severity": "Warning", "scheme": scheme["iri"],
                                  "source": source}
            if lists[list_id]["values"]:
                by_property[c["property"]] = (list_id, "Warning", c["note"])
    return lists, by_property


# ---------------------------------------------------------------- build

def structures():
    """{(table, column): 'hub' | 'satellite' | 'link'} for the Data Vault tables."""
    found = {}
    for r in read_csv(HUB_ATTRIBUTES) + read_csv(LINK_ATTRIBUTES):
        found[(r["source_table"], r["attribute"])] = r["structure"]
    return found


def build():
    """(problems, model). The model is plain dicts and lists, in output order."""
    problems = []
    classes = {c["class"]: c for c in read_csv(CLASSES)}
    code_columns = read_csv(CODE_COLUMNS)
    lists, list_of = build_value_lists(code_columns, problems)
    vault = structures()
    comments = {(a["entity"], a["attribute"]): a["comment"] for a in read_csv(ATTRIBUTES)}

    formats = {}
    for f in read_csv(FORMATS):
        who = f"{FORMATS}: {f['entity']}.{f['attribute']}"
        comment = comments.get((f["entity"], f["attribute"]))
        if comment is None:
            problems.append(f"{who}: not a column in {ATTRIBUTES}")
        elif not f["quote"] or f["quote"] not in comment:
            problems.append(f"{who}: the quoted words are not in the DDL comment of the column")
        elif not (f["min_length"] or f["max_length"]):
            problems.append(f"{who}: states neither a minimum nor a maximum length")
        else:
            formats[(f["entity"], f["attribute"])] = f

    properties, by_class = [], collections.defaultdict(list)
    for p in read_csv(PROPERTIES):
        m = SOURCE.match(p["source"])
        if m is None:
            problems.append(f"{p['property']}: cannot read the source '{p['source']}'")
            continue
        cls = classes[p["domain"]]
        table, column = m.group("table"), m.group("column")
        if cls["kind"] == "transactional_entity":
            structure = "table"
        else:
            structure = vault.get((table, column)) or ("link" if cls["kind"] == "hub_link" and p["kind"] == "object" else None)
            if structure is None:
                problems.append(f"{p['property']}: {table}.{column} is not a column of a hub, link or satellite in the extract")
                continue
        per_record = structure != "satellite"       # one row of this table per record
        shape = {"name": p["property"], "class": p["domain"], "iri": p["iri"], "kind": p["kind"], "structure": structure,
                 "sql_type": p["sql_type"], "nullable": p["nullable_in_ddl"], "table": table, "column": column,
                 "file": m.group("file"), "line": m.group("line"), "datatype": "", "target": "", "bounds": None,
                 "array": False, "min": 1 if per_record and p["nullable_in_ddl"] == "no" else None,
                 "list": None, "format": None}
        if p["kind"] == "object":
            shape["target"] = p["range"]
        else:
            try:
                facts = type_facts(p["sql_type"])
            except ValueError as e:
                problems.append(f"{p['property']}: {e}")
                continue
            shape.update(datatype=facts["datatype"], bounds=facts["bounds"], array=facts["array"])
            if p["range"] and p["range"] != facts["datatype"]:
                problems.append(f"{p['property']}: the OWL range {p['range']} differs from the SHACL datatype {facts['datatype']}")
        shape["max"] = 1 if per_record and not shape["array"] else None
        if p["property"] in list_of:
            if p["kind"] != "datatype":
                problems.append(f"{p['property']}: a value list on an object property")
            else:
                shape["list"] = dict(zip(("id", "severity", "note"), list_of[p["property"]]))
        fmt = formats.pop((cls["ddl_name"], column), None) if cls["kind"] == "transactional_entity" else None
        if fmt:
            if shape["datatype"] != "xsd:string":
                problems.append(f"{FORMATS}: {cls['ddl_name']}.{column} is not a string column of its own")
            else:
                shape["format"] = fmt
        properties.append(shape)
        by_class[p["domain"]].append(shape)
    for entity, attribute in formats:
        problems.append(f"{FORMATS}: {entity}.{attribute} is not a datatype property of the ontology")

    # --- keys ---
    keys = []
    by_column = {(s["class"], s["column"]): s for s in properties}
    entities = {e["entity"]: e for e in read_csv(ENTITIES)}
    scope = {s["concept"]: s for s in read_csv(SCOPE)}
    hub_keys = {h["concept"]: h for h in read_csv(HUB_KEYS)}
    inline = {(a["concept"], a["attribute"]): a["inline_comment"] for a in read_csv(HUB_ATTRIBUTES) if a["structure"] == "hub"}
    for name, cls in classes.items():
        key = {"class": name, "properties": [], "severity": "", "evidence": "", "reason": ""}
        if cls["kind"] == "transactional_entity":
            e = entities[cls["ddl_name"]]
            stated = e["primary_key_in_column_comments"] or e["primary_key_in_entity_catalog"]
            columns = stated.replace(",", " ").split()
            found = [by_column.get((name, c)) for c in columns]
            if not columns:
                key["reason"] = "Neither the DDL nor the entity catalog states a primary key."
            elif all(found):
                key.update(properties=found, severity="Violation",
                           evidence="[VERIFIED] primary key stated in the DDL column comments" if e["primary_key_in_column_comments"]
                           else f"[VERIFIED] primary key stated in {CATALOG}; the DDL column comments do not state one")
            elif cls["cat_parents"]:
                key["reason"] = (f"The primary key ({stated}) is the link to {cls['cat_parents']}. A record of this class "
                                 f"is also a record of {cls['cat_parents']}, and that class's key covers it.")
            else:
                problems.append(f"{name}: the primary key column(s) {stated} are not properties of the class")
        elif cls["kind"] == "hub_concept":
            h = hub_keys.pop(cls["ddl_name"], None)
            if h is None:
                key["reason"] = ("The hub's primary key is its hash key, which the ontology leaves out, "
                                 "and its DDL comment states no business key.")
            else:
                found = [by_column.get((name, c)) for c in h["key_columns"].split()]
                hub_table = scope[cls["ddl_name"]]["source_table"]
                if h["quote_column"]:
                    # the words are in the `--` comment that follows one column of the hub
                    said = inline.get((cls["ddl_name"], h["quote_column"]))
                    where = f"the DDL comment on {hub_table}.{h['quote_column']}"
                else:
                    said, where = scope[cls["ddl_name"]]["description"], "the hub's DDL comment"
                if said is None:
                    problems.append(f"{HUB_KEYS}: {h['concept']}: {h['quote_column']} is not a column of the hub table")
                elif not h["quote"] or h["quote"] not in said:
                    problems.append(f"{HUB_KEYS}: {h['concept']}: the quoted words are not in {where}")
                elif not all(found) or any(s["structure"] != "hub" or s["min"] != 1 for s in found):
                    problems.append(f"{HUB_KEYS}: {h['concept']}: every key column must be a NOT NULL column of the hub table")
                else:
                    key.update(properties=found, severity="Warning",
                               evidence=f"[VERIFIED] {where} says: '{h['quote']}'. "
                                        f"[INFERRED] the columns that hold it are {h['key_columns'].replace(' ', ', ')}.")
        else:
            key["reason"] = "The link's primary key is its hash key, which the ontology leaves out."
        keys.append(key)
    for concept in hub_keys:
        problems.append(f"{HUB_KEYS}: {concept} is not a hub concept")

    return problems, {"classes": classes, "properties": properties, "by_class": by_class, "keys": keys, "lists": lists}


# ---------------------------------------------------------------- Turtle

def bound_lines(shape):
    if not shape["bounds"]:
        return []
    lower, upper, inclusive = shape["bounds"]
    if shape["datatype"] == "xsd:decimal":
        lower, upper = f'"{lower}.0"^^xsd:decimal', f'"{upper}.0"^^xsd:decimal'
    names = ("sh:minInclusive", "sh:maxInclusive") if inclusive else ("sh:minExclusive", "sh:maxExclusive")
    return [f"    {names[0]} {lower} ;", f"    {names[1]} {upper} ;"]


def describe(shape):
    null = "NOT NULL" if shape["nullable"] == "no" else "nullable"
    text = f"{shape['table']}.{shape['column']}: {shape['sql_type']}, {null} ({shape['file']}, line {shape['line']})."
    if shape["structure"] == "satellite":
        text += " A satellite column: a record may have no row of the satellite, or several, so no count is stated."
    if shape["array"]:
        text += " An array column: it may hold several values."
    return text


def list_message(shape, value_list):
    column, n = f"{shape['table']}.{shape['column']}", len(value_list["values"])
    if value_list["severity"] == "Violation":
        return f"The value is not one of the {n} values the CHECK constraint on {column} allows."
    return f"The value is not one of the {n} codes of {value_list['scheme']}, the list a DDL comment ties {column} to."


def key_query(key):
    patterns = []
    for i, s in enumerate(key["properties"], 1):
        patterns += [f"    $this <{s['iri']}> ?k{i} .", f"    ?other <{s['iri']}> ?k{i} ."]
    return "SELECT $this WHERE {\n" + "\n".join(patterns) + "\n    FILTER (?other != $this)\n}"


def turtle(model):
    out = [
        "# SHACL shapes for the CAT core module.",
        "# Generated by scripts/build_shapes.py. Do not edit by hand; re-run the script.",
        "",
        f"@prefix cat:     <{BASE}> .",
        f"@prefix cat-sh:  <{SHAPES}> .",
        "@prefix dcterms: <http://purl.org/dc/terms/> .",
        "@prefix owl:     <http://www.w3.org/2002/07/owl#> .",
        "@prefix rdfs:    <http://www.w3.org/2000/01/rdf-schema#> .",
        "@prefix sh:      <http://www.w3.org/ns/shacl#> .",
        "@prefix xsd:     <http://www.w3.org/2001/XMLSchema#> .",
        "",
        f"<{SHAPES}>",
        "    a owl:Ontology ;",
        '    rdfs:label "CAT Trade Lifecycle Ontology - shapes"@en ;',
        '    dcterms:license "https://www.apache.org/licenses/LICENSE-2.0"^^xsd:anyURI .',
        "",
        "# --- lists of allowed values ---",
    ]
    for value_list in model["lists"].values():
        if not value_list["values"]:
            continue
        out += [f"cat-sh:{value_list['id']}", "    a sh:NodeShape ;",
                f"    rdfs:comment {bo.lit(value_list['source'], 'en')} ;",
                "    sh:in ( " + " ".join(bo.lit(v) for v in value_list["values"]) + " ) .", ""]

    keys = {k["class"]: k for k in model["keys"]}
    out.append("# --- one node shape per class, with its property shapes ---")
    for name in model["classes"]:
        shapes = model["by_class"].get(name, [])
        extra = [f"cat-sh:{s['name']}-codes" for s in shapes if s["list"]] + [f"cat-sh:{s['name']}-format" for s in shapes if s["format"]]
        lines = [f"cat-sh:{name}Shape", "    a sh:NodeShape ;", f"    sh:targetClass cat:{name} ;"]
        members = [f"cat-sh:{s['name']}" for s in shapes] + extra
        if members:
            lines.append("    sh:property " + " ,\n        ".join(members) + " ;")
        lines[-1] = lines[-1][:-2] + " ."
        out += lines + [""]
        for s in shapes:
            lines = [f"cat-sh:{s['name']}", "    a sh:PropertyShape ;", f"    sh:path cat:{s['name']} ;"]
            if s["kind"] == "object":
                lines += [f"    sh:class cat:{s['target']} ;", "    sh:nodeKind sh:IRI ;"]
            else:
                lines.append(f"    sh:datatype {s['datatype']} ;")
                lines += bound_lines(s)
            if s["min"]:
                lines.append(f"    sh:minCount {s['min']} ;")
            if s["max"]:
                lines.append(f"    sh:maxCount {s['max']} ;")
            lines.append(f"    sh:description {bo.lit(describe(s), 'en')} .")
            out += lines + [""]
            if s["list"]:
                value_list = model["lists"][s["list"]["id"]]
                out += [f"cat-sh:{s['name']}-codes", "    a sh:PropertyShape ;", f"    sh:path cat:{s['name']} ;",
                        f"    sh:node cat-sh:{s['list']['id']} ;", f"    sh:severity sh:{s['list']['severity']} ;",
                        f"    sh:message {bo.lit(list_message(s, value_list), 'en')} ;",
                        f"    sh:description {bo.lit(s['list']['note'], 'en')} .", ""]
            if s["format"]:
                f = s["format"]
                lines = [f"cat-sh:{s['name']}-format", "    a sh:PropertyShape ;", f"    sh:path cat:{s['name']} ;"]
                if f["min_length"]:
                    lines.append(f"    sh:minLength {int(f['min_length'])} ;")
                if f["max_length"]:
                    lines.append(f"    sh:maxLength {int(f['max_length'])} ;")
                note = f"[VERIFIED] The DDL comment of {s['table']}.{s['column']} says: '{f['quote']}'. [INFERRED] The value has that length."
                lines += ["    sh:severity sh:Warning ;", f"    sh:description {bo.lit(note, 'en')} ."]
                out += lines + [""]
        key = keys[name]
        if key["properties"]:
            columns = ", ".join(s["column"] for s in key["properties"])
            # SHACL takes the severity from the shape, not from the constraint, so a key has a shape of its own.
            out += [f"cat-sh:{name}KeyShape", "    a sh:NodeShape ;", f"    sh:targetClass cat:{name} ;",
                    f"    sh:severity sh:{key['severity']} ;", f"    rdfs:comment {bo.lit(key['evidence'], 'en')} ;",
                    f"    sh:sparql cat-sh:{name}-key .", "",
                    f"cat-sh:{name}-key", "    a sh:SPARQLConstraint ;",
                    f"    sh:message {bo.lit('Another record of ' + name + ' has the same key (' + columns + ').', 'en')} ;",
                    '    sh:select """' + key_query(key) + '""" .', ""]
    return "\n".join(out).rstrip("\n") + "\n"


# ---------------------------------------------------------------- fixtures

SAMPLE = {"xsd:date": '"2026-01-02"^^xsd:date', "xsd:dateTime": '"2026-01-02T03:04:05Z"^^xsd:dateTime',
          "xsd:decimal": '"1.5"^^xsd:decimal', "xsd:boolean": "true", "xsd:integer": "1"}


def ancestors(model, name):
    """The class and every CAT class above it."""
    found, queue = [], [name]
    while queue:
        current = queue.pop(0)
        if current not in found:
            found.append(current)
            queue += model["classes"][current]["cat_parents"].split()
    return found


def shapes_of(model, name):
    return [s for cls in ancestors(model, name) for s in model["by_class"].get(cls, [])]


def instance(name, n=1):
    return f"ex:{name}-{n}"


def sample_values(model, shape, subject):
    if shape["kind"] == "object":
        return [instance(shape["target"])]
    if shape["list"]:
        values = [bo.lit(model["lists"][shape["list"]["id"]]["values"][0])]
    elif shape["format"]:
        values = [bo.lit("A" * int(shape["format"]["min_length"] or shape["format"]["max_length"]))]
    elif shape["datatype"] == "xsd:string":
        values = [bo.lit(f"{subject[3:]} {shape['column']}")]
    else:
        values = [SAMPLE[shape["datatype"]]]
    if shape["array"]:
        values.append(bo.lit(f"{subject[3:]} {shape['column']} second") if shape["datatype"] == "xsd:string" else "2")
    return values


def record(model, name, every_property, n=1):
    """The triples of one valid record of a class: (subject, predicate, object) in Turtle terms."""
    subject = instance(name, n)
    triples = [(subject, "a", f"cat:{name}")]
    for s in shapes_of(model, name):
        if every_property or s["min"]:
            triples += [(subject, f"cat:{s['name']}", v) for v in sample_values(model, s, subject)]
    return triples


def closure(model, names):
    """The classes whose records a valid minimal record of the given classes refers to."""
    found, queue = [], list(names)
    while queue:
        current = queue.pop(0)
        if current not in found:
            found.append(current)
            queue += [s["target"] for s in shapes_of(model, current) if s["kind"] == "object" and s["min"]]
    return found


def serialise(title, lines, triples):
    out = [f"# {title}", "# Generated by scripts/build_shapes.py. Do not edit by hand; re-run the script."]
    out += [f"# {line}" for line in lines]
    out += ["", f"@prefix cat: <{BASE}> .", f"@prefix ex:  <{EXAMPLE}> .", "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .", ""]
    grouped = collections.OrderedDict()
    for s, p, o in triples:
        grouped.setdefault(s, []).append((p, o))
    for s, pairs in grouped.items():
        out.append(s)
        out += [f"    {p} {o} {';' if i < len(pairs) - 1 else '.'}" for i, (p, o) in enumerate(pairs)]
        out.append("")
    return "\n".join(out).rstrip("\n") + "\n"


def smallest(model, candidates):
    """The candidate shape whose class needs the fewest other records to be valid; ties go to file order."""
    return min(candidates, key=lambda s: len(closure(model, [s["class"]])), default=None)


def fixtures(model):
    """[{file, kind, title, shows, focus, property, component, severity, text}]"""
    props = model["properties"]
    made = []

    def add(file, kind, title, shows, triples, focus="", shape=None, component="", severity=""):
        expect = [f"Expected: {severity.lower()} from {component} on {focus}."] if component else ["Expected: no result of any severity."]
        made.append({"file": file, "kind": kind, "shows": shows, "focus": focus.replace("ex:", EXAMPLE),
                     "property": shape["iri"] if shape else "", "component": component, "severity": severity,
                     "text": serialise(title, [shows] + expect, triples)})

    names = list(model["classes"])
    add("valid_required_properties_only.ttl", "valid", "One record of every class, with only the properties the DDL requires.",
        "Every NOT NULL column is filled and nothing else. The shapes must accept it.",
        [t for name in names for t in record(model, name, False)])
    add("valid_every_property.ttl", "valid", "One record of every class, with every property filled.",
        "Every column is filled with a value of its type, from its list of allowed values where it has one.",
        [t for name in names for t in record(model, name, True)])

    def base(shape):
        """The smallest valid data set that holds a record of the shape's class: required properties only."""
        return [t for name in closure(model, [shape["class"]]) for t in record(model, name, False)]

    def replace(triples, subject, shape, values):
        kept = [t for t in triples if not (t[0] == subject and t[1] == f"cat:{shape['name']}")]
        return kept + [(subject, f"cat:{shape['name']}", v) for v in values]

    plain = [s for s in props if s["kind"] == "datatype" and not s["list"] and not s["format"]]
    s = smallest(model, [s for s in plain if s["min"] and s["datatype"] == "xsd:string"])
    subject = instance(s["class"])
    add("invalid_missing_required_value.ttl", "invalid", f"One {s['class']} record with no {s['column']}.",
        f"{s['table']}.{s['column']} is NOT NULL, so a record without it is rejected.",
        replace(base(s), subject, s, []), subject, s, "MinCountConstraintComponent", "Violation")

    add("invalid_two_values_for_one_column.ttl", "invalid", f"One {s['class']} record with two values of {s['column']}.",
        "A column holds one value per row, so two values are rejected.",
        replace(base(s), subject, s, [bo.lit("first"), bo.lit("second")]), subject, s, "MaxCountConstraintComponent", "Violation")

    s = smallest(model, [s for s in plain if s["min"] and s["datatype"] == "xsd:date"])
    subject = instance(s["class"])
    add("invalid_date_written_as_text.ttl", "invalid", f"One {s['class']} record whose {s['column']} is text, not a date.",
        f"{s['table']}.{s['column']} is a DATE column, so a plain string is rejected.",
        replace(base(s), subject, s, [bo.lit("2026-01-02")]), subject, s, "DatatypeConstraintComponent", "Violation")

    s = smallest(model, [s for s in plain if s["bounds"] and s["bounds"][2] and s["min"]])
    subject = instance(s["class"])
    add("invalid_number_out_of_range.ttl", "invalid", f"One {s['class']} record whose {s['column']} is too large for its SQL type.",
        f"{s['table']}.{s['column']} is {s['sql_type']}; {s['bounds'][1] + 1} does not fit.",
        replace(base(s), subject, s, [str(s["bounds"][1] + 1)]), subject, s, "MaxInclusiveConstraintComponent", "Violation")

    checked = [s for s in props if s["list"] and s["list"]["severity"] == "Violation"]
    events = [s for s in checked if s["list"]["id"].endswith("event_code")]
    s = smallest(model, events or checked)
    subject = instance(s["class"])
    allowed = model["lists"][s["list"]["id"]]["values"]
    wrong = allowed[0].lower() if allowed[0].lower() not in allowed else "NOT_AN_ALLOWED_VALUE"
    add("invalid_value_outside_check_constraint.ttl", "invalid", f"One {s['class']} record whose {s['column']} is '{wrong}'.",
        f"The CHECK constraint on {s['table']}.{s['column']} lists '{allowed[0]}' but not '{wrong}': codes are case-sensitive.",
        replace(base(s), subject, s, [bo.lit(wrong)]), subject, s, "NodeConstraintComponent", "Violation")

    s = smallest(model, [s for s in props if s["kind"] == "object" and s["min"]
                         and s["target"] not in ancestors(model, s["class"])
                         and s["class"] not in ancestors(model, s["target"])])
    subject = instance(s["class"])
    add("invalid_reference_to_wrong_class.ttl", "invalid", f"One {s['class']} record whose {s['column']} points at itself, not at a {s['target']}.",
        f"{s['table']}.{s['column']} is a foreign key to {s['target']}, so a reference to anything else is rejected.",
        replace(base(s), subject, s, [subject]), subject, s, "ClassConstraintComponent", "Violation")

    key = smallest(model, [k["properties"][0] for k in model["keys"] if k["severity"] == "Violation" and len(k["properties"]) == 1])
    subject, second = instance(key["class"]), instance(key["class"], 2)
    twin = [(second, p, o) for s_, p, o in record(model, key["class"], False) if p != f"cat:{key['name']}"]
    twin = [(second, p, o.replace(f"{key['class']}-1 ", f"{key['class']}-2 ")) for _, p, o in twin]
    twin.append((second, f"cat:{key['name']}", sample_values(model, key, subject)[0]))
    add("invalid_duplicate_primary_key.ttl", "invalid", f"Two {key['class']} records with the same {key['column']}.",
        f"{key['table']}.{key['column']} is the primary key, so two records with the same value are rejected.",
        base(key) + twin, subject, key, "SPARQLConstraintComponent", "Violation")

    s = smallest(model, [s for s in props if s["list"] and s["list"]["severity"] == "Warning" and s["min"]]
                 or [s for s in props if s["list"] and s["list"]["severity"] == "Warning"])
    subject = instance(s["class"])
    add("warning_code_not_in_list.ttl", "warning", f"One {s['class']} record whose {s['column']} is not a code of its list.",
        f"A DDL comment ties {s['table']}.{s['column']} to a code list. The tie is an inference, so an unknown code is a warning.",
        replace(base(s), subject, s, [bo.lit("NOT-A-LISTED-CODE")]), subject, s, "NodeConstraintComponent", "Warning")

    s = smallest(model, [s for s in props if s["format"] and s["format"]["min_length"]])
    if s:
        subject = instance(s["class"])
        add("warning_length_stated_in_comment.ttl", "warning", f"One {s['class']} record whose {s['column']} is too short.",
            f"The DDL comment of {s['table']}.{s['column']} states a length. A comment is not enforced, so a wrong length is a warning.",
            replace(base(s), subject, s, [bo.lit("TOO-SHORT")]), subject, s, "MinLengthConstraintComponent", "Warning")
    return made


# ---------------------------------------------------------------- report

def report(model, made):
    props, keys, lists = model["properties"], model["keys"], model["lists"]
    datatype = [s for s in props if s["kind"] == "datatype"]
    by_type = collections.Counter(s["datatype"] for s in datatype)
    satellite = [s for s in props if s["structure"] == "satellite"]
    key_kinds = collections.Counter(k["severity"] or "none" for k in keys)
    code = [s for s in props if s["list"]]
    used = collections.Counter(s["list"]["id"] for s in code)
    lines = [
        "# P4 Constraints report", "",
        "Generated by `scripts/build_shapes.py`. Do not edit by hand; re-run the script.", "",
        f"`{TTL}` holds **{len(model['classes'])} node shapes**, one per class, **{len(props)} property shapes**, "
        f"one per property, and **{sum(1 for k in keys if k['properties'])} key shapes**.", "",
        "## Violations: what the DDL declares", "",
        "| Constraint | From | Property shapes |", "|---|---|---:|",
        f"| Type (`sh:datatype`) | the column's SQL type | {len(datatype)} |",
        f"| Class of the record referred to (`sh:class`) | a stated foreign key, or a link's key column | {len(props) - len(datatype)} |",
        f"| Required (`sh:minCount 1`) | `NOT NULL` | {sum(1 for s in props if s['min'])} |",
        f"| One value (`sh:maxCount 1`) | a column holds one value per row | {sum(1 for s in props if s['max'])} |",
        f"| Number range | `INT`, `BIGINT` and `DECIMAL(p,s)` | {sum(1 for s in props if s['bounds'])} |",
        f"| Allowed values (`sh:in`) | a `CHECK` constraint | {sum(1 for s in code if s['list']['severity'] == 'Violation')} |",
        f"| Unique key (SPARQL) | a stated primary key | {key_kinds['Violation']} classes |", "",
        "Datatypes: " + ", ".join(f"`{t}` {n}" for t, n in sorted(by_type.items())) + ". "
        f"The {by_type['xsd:date']} `xsd:date` properties are the DATE columns that P3 left without an OWL range.", "",
        "## Warnings: what a DDL comment says", "",
        "| Constraint | From | Count |", "|---|---|---:|",
        f"| Value is a code of a list | a comment naming the list, reviewed in `ontology/core/code_column_links.csv` | {sum(1 for s in code if s['list']['severity'] == 'Warning')} property shapes |",
        f"| Length | a comment stating it, quoted in `{FORMATS}` | {sum(1 for s in props if s['format'])} property shapes |",
        f"| Unique business key (SPARQL) | a hub comment stating it, quoted in `{HUB_KEYS}` | {key_kinds['Warning']} classes |", "",
        "## Lists of allowed values", "",
        "| List | Values | Severity | Used by | Source |", "|---|---:|---|---:|---|",
    ]
    for value_list in lists.values():
        lines.append(f"| `{value_list['id']}` | {len(value_list['values'])} | {value_list['severity'] if value_list['values'] else 'not checked'} | "
                     f"{used[value_list['id']]} | {value_list['source']} |")
    lines += ["", "## Keys", "",
              f"{key_kinds['Violation']} classes have a primary key, {key_kinds['Warning']} have a business key read from a comment, "
              f"and {key_kinds['none']} have none:", ""]
    lines += [f"- `{k['class']}`: {k['reason']}" for k in keys if not k["properties"] and model["classes"][k["class"]]["kind"] != "hub_link"]
    lines += [f"- The {sum(1 for c in model['classes'].values() if c['kind'] == 'hub_link')} link classes: "
              "the link's primary key is its hash key, which the ontology leaves out."]
    lines += ["", "## What is not expressed", "",
              f"- **Satellite columns** ({len(satellite)} property shapes) have a type and, where there is one, a value list, "
              "but no count: a hub may have no row in a satellite, or several.",
              "- **The scale of a DECIMAL.** `DECIMAL(18,4)` limits a value to 14 digits before the point, which is checked, "
              "and 4 after, which SHACL Core cannot state.",
              "- **Object-valued code lists.** A foreign key to a reference table is checked as a reference to a record of that "
              "class, not against the list's values.",
              "- **Lists with no values.** A column tied to a list that has no values in the repository is not checked: "
              + (", ".join(f"`{v['id']}`" for v in lists.values() if not v["values"]) or "none") + ".",
              "", "## Fixtures", "",
              f"Generated into `{FIXTURE_DIR}/`. The validator requires a valid fixture to raise nothing, an invalid one to raise "
              "a violation, and a warning fixture to raise a warning and no violation. The tests check the exact constraint.", "",
              "| Fixture | Shows | Expected |", "|---|---|---|"]
    for f in made:
        expected = f"{f['severity'].lower()}: `{f['component']}`" if f["component"] else "nothing"
        lines.append(f"| `{f['file']}` | {f['shows']} | {expected} |")
    return "\n".join(lines) + "\n"


def render():
    problems, model = build()
    if problems:
        return problems, {}, None
    made = fixtures(model)
    used = collections.Counter(s["list"]["id"] for s in model["properties"] if s["list"])
    property_rows = [[s["name"], s["class"], s["kind"], s["datatype"] or s["target"], s["min"] or "", s["max"] or "",
                      s["bounds"][0] if s["bounds"] else "", s["bounds"][1] if s["bounds"] else "",
                      ("inclusive" if s["bounds"][2] else "exclusive") if s["bounds"] else "",
                      s["list"]["id"] if s["list"] else "", s["list"]["severity"] if s["list"] else "",
                      s["format"]["min_length"] if s["format"] else "", s["format"]["max_length"] if s["format"] else "",
                      s["structure"], s["sql_type"], s["nullable"], f"{s['file']}: {s['table']}.{s['column']} (line {s['line']})"]
                     for s in model["properties"]]
    files = {
        TTL: turtle(model),
        os.path.join(OUT_DIR, "property_shapes.csv"): to_csv(
            ["property_shape", "class", "kind", "datatype_or_class", "min_count", "max_count", "lower_bound", "upper_bound",
             "bounds", "value_list", "value_list_severity", "min_length", "max_length", "structure", "sql_type",
             "nullable_in_ddl", "source"], property_rows),
        os.path.join(OUT_DIR, "keys.csv"): to_csv(
            ["class", "key_properties", "severity", "evidence", "reason_for_no_key"],
            [[k["class"], " ".join(s["name"] for s in k["properties"]), k["severity"], k["evidence"], k["reason"]] for k in model["keys"]]),
        os.path.join(OUT_DIR, "value_lists.csv"): to_csv(
            ["value_list", "values", "severity", "code_list", "used_by_property_shapes", "source"],
            [[v["id"], len(v["values"]), v["severity"] if v["values"] else "", v["scheme"], used[v["id"]], v["source"]]
             for v in model["lists"].values()]),
        os.path.join(OUT_DIR, "fixtures.csv"): to_csv(
            ["fixture", "kind", "shows", "focus_node", "property", "expected_component", "expected_severity"],
            [[f["file"], f["kind"], f["shows"], f["focus"], f["property"], f["component"], f["severity"]] for f in made]),
        REPORT: report(model, made),
    }
    for f in made:
        files[os.path.join(FIXTURE_DIR, f["file"])] = f["text"]
    return [], files, model


def stray_fixtures(files):
    """Fixture files on disk that the generator did not write."""
    folder = os.path.join(REPO, FIXTURE_DIR)
    wanted = {os.path.basename(rel) for rel in files if rel.startswith(FIXTURE_DIR)}
    return sorted(f for f in os.listdir(folder) if f.endswith(".ttl") and f not in wanted) if os.path.isdir(folder) else []


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="Fail if the committed files are stale.")
    args = ap.parse_args(argv)
    problems, files, model = render()
    if problems:
        for p in problems:
            log(f"[shapes][FAIL] {p}")
        return 1
    stray = stray_fixtures(files)
    if args.check:
        stale = [rel for rel, text in files.items()
                 if not os.path.exists(os.path.join(REPO, rel))
                 or open(os.path.join(REPO, rel), encoding="utf-8").read() != text]
        if stale or stray:
            for rel in stale:
                log(f"[shapes][FAIL] stale: {rel}")
            for name in stray:
                log(f"[shapes][FAIL] {FIXTURE_DIR}/{name} is not a generated fixture")
            log("[shapes][FAIL] run python3 scripts/build_shapes.py and commit the result.")
            return 1
        log("[shapes] the shapes, reports and fixtures are up to date.")
        return 0
    for rel, text in files.items():
        os.makedirs(os.path.dirname(os.path.join(REPO, rel)), exist_ok=True)
        with open(os.path.join(REPO, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    for name in stray:
        log(f"[shapes][WARN] {FIXTURE_DIR}/{name} is not a generated fixture; remove it or the check will fail.")
    props = model["properties"]
    log(f"[shapes] {len(model['classes'])} node shapes, {len(props)} property shapes, "
        f"{sum(1 for k in model['keys'] if k['properties'])} keys, "
        f"{sum(1 for v in model['lists'].values() if v['values'])} value lists, "
        f"{sum(1 for rel in files if rel.startswith(FIXTURE_DIR))} fixtures -> {TTL}, {OUT_DIR}/, {FIXTURE_DIR}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
