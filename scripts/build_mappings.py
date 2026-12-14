#!/usr/bin/env python3
"""P5 Mapping: how the ontology is realised in the tables, as R2RML.

OWL says what things are and SHACL what a valid record looks like. This says
where each thing is stored: which table holds the records of a class, which
column holds each property, and how a record gets its identifier.

  ontology/mapping/cat-core-r2rml.ttl   the mapping, in W3C R2RML
  ontology/mapping/physical_map.csv     one row per property: table, column, how it is mapped
  ontology/mapping/identifiers.csv      one row per class: the columns that identify a record
  ontology/mapping/P5_MAPPING_REPORT.md counts, and what the mapping rests on

Nothing here is typed in. The tables and columns come from the property list
of the core module (ontology/core/properties.csv), which records the DDL line
each property was read from. The identifiers come from the keys of P4
(ontology/constraints/keys.csv).

How a record is identified. Identifiers are relative IRIs, resolved against
the base IRI the R2RML processor is given, so the data lives in the
deployer's namespace and not in the ontology's:

  entity            <Class>/{key column}/...        the primary key
  subtype entity    <Parent>/{key column}           the same node as its parent's row
  hub concept       <Class>/{hash key}              the hub's hash key
  link              <Class>/{hash key}              the link's hash key

How a reference is mapped:

  template   the column holds the key of the record it refers to (a foreign key to a
             single-column key, or a hash key that names a hub)
  join       the column holds a code of a reference table, whose key is the code and a
             start date; the reference is to every version of that code
  core_hub   a link names an instrument, venue or party through a hub of the core Data
             Vault; the hub's business key is taken to be the entity's key, as
             ddl/dv2/dv2_mapping.md states

Three crosswalks are written beside the mapping. Each restates a source file of
the repository and checks it:

  ontology/mapping/order_type_translation.csv   the firm's order types as CAT orderType values
  ontology/mapping/class_cat_events.csv         the CAT event types each entity records
  ontology/mapping/fix_tags.csv                 the FIX tags that carry each property

Two tables are written by hand, and the generator checks every row of them:

  ontology/mapping/cat_spec_quotes.csv   passages of the pinned CAT specification, each with the
                                         PDF page it is on; the quote must be on that page
  ontology/mapping/order_type_to_cat.csv what those passages say about an order type

Usage:
  python3 scripts/build_mappings.py            write the files
  python3 scripts/build_mappings.py --check    fail if the committed files are stale
"""
import argparse
import collections
import csv
import io
import json
import os
import re
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_ontology as bo  # noqa: E402
import build_shapes as bs  # noqa: E402
import build_taxonomy as bt  # noqa: E402

BASE = bo.BASE
MAPPING = BASE + "mapping/"
OUT_DIR = os.path.join("ontology", "mapping")
R2RML = os.path.join(OUT_DIR, "cat-core-r2rml.ttl")
REPORT = os.path.join(OUT_DIR, "P5_MAPPING_REPORT.md")
RELATIONSHIPS = os.path.join("ontology", "extract", "relationships.csv")
HUB_REFERENCES = os.path.join("ontology", "extract", "hub_concept_references.csv")
HUB_LINK_REFERENCES = os.path.join("ontology", "extract", "hub_link_references.csv")
CORE_HUBS = os.path.join("ontology", "extract", "core_hubs.csv")
DV2_MAPPING = "ddl/dv2/dv2_mapping.md"
# The column of a reference table that says which version of a code a row is.
VERSION_COLUMN = "effective_start_date"
SPEC_QUOTES = os.path.join(OUT_DIR, "cat_spec_quotes.csv")
ORDER_TYPE_EVIDENCE = os.path.join(OUT_DIR, "order_type_to_cat.csv")
ORDER_TYPE_PIPELINE = ("ref-data-pipelines/ingestion/dlt_ref_fix_enums.py", "ORDER_TYPES")
SPEC_PINS = "guardrails/spec_pins.json"
EVENTS = "primary-sources/cat_im_event_types.csv"
CATALOG = "docs/entity_catalog_expanded.md"
FIX_TAG_MAP = "docs/fix_tag_mappings.csv"
CAT_FIELD_MAP = "ddl/gold/06_cat_field_mapping.csv"
GOLD_PIPELINES = "dlt-pipelines"
TABLES = os.path.join("ontology", "extract", "tables.csv")
FIX_FIELDS = (("FIX Latest", "primary-sources/fix_field_names.csv"), ("FIX 4.2", "primary-sources/fix42_field_names.csv"))
_pages = {}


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


def stated_hub_keys():
    """{hub: (entity, column)} from the hub table of ddl/dv2/dv2_mapping.md, with the line of each row."""
    found, inside = {}, False
    with open(os.path.join(REPO, DV2_MAPPING), encoding="utf-8") as fh:
        for number, line in enumerate(fh, 1):
            if line.startswith("## "):
                inside = line.strip() == "## 3. Hub Mapping"
            cells = [c.strip() for c in line.strip().strip("|").split("|")] if inside and line.startswith("|") else []
            if len(cells) >= 3 and re.fullmatch(r"hub_\w+", cells[0]):
                entity, column = (re.fullmatch(r"`(\w+)`", c) for c in cells[1:3])
                if entity and column:
                    found[cells[0]] = (entity.group(1), column.group(1), number)
    return found


def spec_page(number):
    """The text of one page of the pinned CAT IM specification, with runs of white space as one space."""
    if "reader" not in _pages:
        import pypdf
        pin = json.loads(open(os.path.join(REPO, SPEC_PINS), encoding="utf-8").read())["cat_im_spec"]
        _pages["reader"] = pypdf.PdfReader(os.path.join(REPO, "primary-sources", pin["filename"]))
        _pages["version"] = pin["version"]
    if number not in _pages:
        pages = _pages["reader"].pages
        _pages[number] = re.sub(r"\s+", " ", pages[number - 1].extract_text() or "") if 0 < number <= len(pages) else ""
    return _pages[number]


def catalog_events():
    """[(entity, line, cell)] for each row of the entity catalog that names CAT events."""
    found, header = [], []
    with open(os.path.join(REPO, CATALOG), encoding="utf-8") as fh:
        for number, line in enumerate(fh, 1):
            if not line.startswith("|"):
                header = []
                continue
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if set("".join(cells)) <= set("-: "):
                continue
            if not header:
                header = [c.lower() for c in cells]
                continue
            column = next((i for i, h in enumerate(header) if h.startswith("cat event")), None)
            entity = re.fullmatch(r"`(\w+)`", cells[0])
            if column is not None and entity and column < len(cells) and cells[column] not in ("", "-"):
                found.append((entity.group(1), number, cells[column]))
    return found


def build_crosswalks(classes, properties, problems):
    """The three crosswalks: (order type rows, event rows, FIX tag rows, facts for the report)."""
    name_of = {c["ddl_name"]: name for name, c in classes.items()}
    facts = {}

    # --- the firm's order types as CAT orderType values ---
    quotes = {}
    for q in read_csv(SPEC_QUOTES):
        if not q["quote"] or re.sub(r"\s+", " ", q["quote"]) not in spec_page(int(q["pdf_page"])):
            problems.append(f"{SPEC_QUOTES}: {q['id']}: the quote is not on PDF page {q['pdf_page']} of the pinned specification")
        else:
            quotes[q["id"]] = q
    facts["spec_version"] = _pages.get("version", "")
    values_quote = quotes.get("order_type_values", {}).get("quote", "")
    cat_values = re.findall(r"\b([A-Z]{3}) [A-Z][a-z]+", values_quote)
    if "price_rule" not in quotes or not cat_values:
        problems.append(f"{SPEC_QUOTES}: the rows order_type_values and price_rule are needed")
    rows, _ = bt.seed_rows(*ORDER_TYPE_PIPELINE)
    stated = {}
    for e in read_csv(ORDER_TYPE_EVIDENCE):
        where = f"{ORDER_TYPE_EVIDENCE}: {e['order_type_code']}"
        if e["order_type_code"] in stated:
            problems.append(f"{where}: listed twice")
        stated[e["order_type_code"]] = e
        if (e["reading"] or "") not in (("states", "implies") if e["cat_order_type"] else ("",)):
            problems.append(f"{where}: reading must be 'states' or 'implies' where an order type is given, and empty otherwise")
        if e["reading"] == "implies" and not e["note"].strip():
            problems.append(f"{where}: a reading of the passage needs a note saying what it rests on")
        # A value the passage states must be in it word for word. A reading of the passage must at least quote it.
        for value, quote, literal in ((e["cat_order_type"], e["order_type_quote"], e["reading"] == "states"),
                                      (e["cat_handling_instruction"], e["handling_quote"], True)):
            if bool(value) != bool(quote):
                problems.append(f"{where}: a value needs a quote, and a quote a value")
            elif value and quote not in quotes:
                problems.append(f"{where}: '{quote}' is not a checked passage of {SPEC_QUOTES}")
            elif value and literal and not re.search(rf"\b{re.escape(value)}\b", quotes[quote]["quote"]):
                problems.append(f"{where}: {value} is not in the quoted passage '{quote}'")
        if e["cat_order_type"] and e["cat_order_type"] not in cat_values:
            problems.append(f"{where}: {e['cat_order_type']} is not an allowed value of orderType")
    for code in sorted(set(stated) - {r[0] for r in rows}):
        problems.append(f"{ORDER_TYPE_EVIDENCE}: {code} is not an order type the pipeline loads")

    def cite(quote_id):
        q = quotes[quote_id]
        return f"{q['where']} (PDF page {q['pdf_page']}): '{q['quote']}'"

    order_rows = []
    for r in rows:
        code, requires_price = r[0], r[5]
        e = stated.get(code, {})
        by_rule = "LMT" if requires_price else "MKT"
        from_spec = e.get("cat_order_type", "")
        status = {"states": "the specification states it", "implies": "read from the specification's wording",
                  "": "price rule only"}[e.get("reading", "")]
        basis = []
        if from_spec and e["order_type_quote"] in quotes and e["reading"] == "states":
            basis.append(f"[VERIFIED] {cite(e['order_type_quote'])}.")
        elif from_spec and e["order_type_quote"] in quotes:
            basis.append(f"[INFERRED] {e['note']} {cite(e['order_type_quote'])}.")
        if "price_rule" in quotes:
            basis.append(f"[INFERRED] The pipeline row says the order type {'requires' if requires_price else 'does not require'} "
                         f"a price, and the specification says of price: {cite('price_rule')}, which gives {by_rule}.")
        if e.get("cat_handling_instruction") and e["handling_quote"] in quotes:
            basis.append(f"[VERIFIED] handlingInstructions: {cite(e['handling_quote'])}.")
        order_rows.append([code, r[1], "yes" if requires_price else "no", from_spec, by_rule, from_spec or by_rule,
                           e.get("cat_handling_instruction", ""), status,
                           "" if not from_spec else "yes" if from_spec == by_rule else "no", " ".join(basis)])
    facts["cat_order_types"] = cat_values
    facts["cat_order_types_unused"] = sorted(set(cat_values) - {r[5] for r in order_rows})

    # --- the CAT event types each entity records, as the entity catalog states them ---
    events = {e["message_type"]: e for e in read_csv(EVENTS)}
    event_rows = []
    for entity, line, cell in catalog_events():
        if entity not in name_of:
            problems.append(f"{CATALOG} (line {line}): {entity} is not an entity of the model")
            continue
        for token in re.findall(r"\b[A-Z]{3,6}\b", cell):
            e = events.get(token)
            event_rows.append([name_of[entity], entity, token, "yes" if e else "no", e["event_name"] if e else "",
                               e["section"] if e else "", f"{CATALOG} (line {line})"])
    facts["events_in_spec"] = len(events)

    # --- the FIX tags that carry each property, as docs/fix_tag_mappings.csv states them ---
    field_names = [(label, {r["tag"]: r["name"] for r in read_csv(rel)}) for label, rel in FIX_FIELDS]
    column_property = {(s["table"], s["column"]): s for s in properties}
    fix_rows = []
    for number, r in enumerate(read_csv(FIX_TAG_MAP), 2):
        tag, name = r["fix_tag"], r["fix_field_name"]
        version = next((label for label, names in field_names if names.get(tag) == name), "")
        latest = field_names[0][1].get(tag, "")
        if version == "FIX Latest":
            name_check = "the name of this tag in FIX Latest"
        elif version:
            name_check = (f"the name of this tag in {version}; "
                          + (f"FIX Latest calls it {latest}" if latest else "FIX Latest has no such tag"))
        else:
            name_check = f"not the name of this tag: FIX Latest calls tag {tag} " + (latest or "nothing")
        shape = column_property.get((r["target_entity"], r["target_column"]))
        if shape:
            status = "mapped"
        elif r["target_entity"] not in name_of:
            status = "the entity is not in the model"
        elif r["target_column"] in ("", "-"):
            status = "no column is named"
        else:
            status = "the column is not in the model"
        fix_rows.append([tag, name, name_check, r["fix_msg_type"], r["target_entity"], r["target_column"],
                         shape["name"] if shape else "", status, f"{FIX_TAG_MAP} (line {number})"])
    # --- why CAT fields are not tied to the ontology yet ---
    # The CAT field map ends at the Gold tables. Tying a CAT field to a property needs the lineage from
    # Gold back to Silver, and the only statement of it is the Gold pipelines' code.
    defined = {t["table"] for t in read_csv(TABLES)}
    reads = collections.defaultdict(set)
    for base, _, names in sorted(os.walk(os.path.join(REPO, GOLD_PIPELINES))):
        for file in sorted(names):
            rel = os.path.relpath(os.path.join(base, file), REPO).replace(os.sep, "/")
            if file.endswith(".py") and "/tests/" not in rel:
                for table in re.findall(r"\{SILVER_DB\}\.(\w+)", open(os.path.join(REPO, rel), encoding="utf-8").read()):
                    reads[table].add(rel)
    cat_fields = read_csv(CAT_FIELD_MAP)
    facts.update(cat_field_rows=len(cat_fields), cat_fields=len({r["cat_json_field"] for r in cat_fields}),
                 gold_tables=len({r["gold_table"] for r in cat_fields}), silver_read=len(reads),
                 silver_missing={t: sorted(files) for t, files in sorted(reads.items()) if t not in defined})
    return order_rows, event_rows, fix_rows, facts


# ---------------------------------------------------------------- build

def build():
    """(problems, model)."""
    problems, shapes_model = bs.build()
    problems = list(problems)
    classes = shapes_model["classes"]                     # {class name: row of classes.csv}
    by_class = shapes_model["by_class"]                   # {class name: [property shape]}
    keys = {k["class"]: k for k in shapes_model["keys"]}
    name_of = {c["ddl_name"]: name for name, c in classes.items()}
    scope = {s["concept"]: s for s in read_csv(bs.SCOPE)}
    relationships = read_csv(RELATIONSHIPS)
    subtype_link = {r["source_entity"]: r for r in relationships if r["cardinality"] == "1:1"
                    and (r["source_resolves"], r["target_resolves"]) == ("yes", "yes")}
    foreign_key = {(r["source_entity"], r["source_attribute"]): r for r in relationships}
    declared = {}                                         # {(table, column): the name as the DDL writes it}
    first_column = {}                                     # {Data Vault table: its hash key}
    for a in read_csv(bs.HUB_ATTRIBUTES):
        declared[(a["source_table"], a["attribute"])] = a["declared_name"]
        if a["ordinal"] == "1":
            first_column[a["source_table"]] = a["attribute"]
    for a in read_csv(bs.LINK_ATTRIBUTES):
        if a["ordinal"] == "1":
            first_column[a["source_table"]] = a["attribute"]
    link_reference = {(r["link"], r["column"]): r for r in read_csv(HUB_LINK_REFERENCES)}
    core_hubs = {h["hub"]: h for h in read_csv(CORE_HUBS)}
    hub_rule = stated_hub_keys()

    comments = {(a["entity"], a["attribute"]): a["comment"] for a in read_csv(bs.ATTRIBUTES)}

    def shape_comment(table, column):
        return comments.get((table, column), "")

    def column_name(table, column):
        return declared.get((table, column), column)

    # --- how a record of each class is identified ---
    identity = {}
    for name, cls in classes.items():
        table = cls["ddl_name"]
        if cls["kind"] == "transactional_entity":
            if cls["cat_parents"]:
                link = subtype_link.get(table)
                if link is None or name_of.get(link["target_entity"]) != cls["cat_parents"]:
                    problems.append(f"{name}: a subtype with no one-to-one foreign key to {cls['cat_parents']}")
                    continue
                identity[name] = {"table": table, "columns": [link["source_attribute"]], "root": None,
                                  "parent": cls["cat_parents"], "parent_columns": [link["target_attribute"]],
                                  "basis": f"the subtype's foreign key {table}.{link['source_attribute']}, which is also its "
                                           f"primary key: a row is the same record as its {link['target_entity']} row"}
            else:
                key = keys[name]
                if not key["properties"] or any(s["table"] != table for s in key["properties"]):
                    problems.append(f"{name}: no primary key on its own table to identify a record by")
                    continue
                identity[name] = {"table": table, "columns": [s["column"] for s in key["properties"]], "root": name,
                                  "basis": key["evidence"]}
        else:
            table = scope[table]["source_table"] if cls["kind"] == "hub_concept" else table
            if table not in first_column:
                problems.append(f"{name}: {table} has no first column in the extract")
                continue
            identity[name] = {"table": table, "columns": [first_column[table]], "root": name,
                              "basis": f"[VERIFIED] the hash key of {table}, its first column and its declared primary key"}
    for name, ident in identity.items():                  # a subtype is the same node as its parent's row
        seen = [name]
        while ident["root"] is None:
            parent = identity.get(ident["parent"])
            if parent is None or ident["parent"] in seen or ident["parent_columns"] != parent["columns"]:
                problems.append(f"{name}: its parent {ident['parent']} is not identified by the column the subtype refers to")
                break
            ident["root"] = parent["root"]
            seen.append(ident["parent"])
    identity = {name: i for name, i in identity.items() if i["root"]}

    def template(name, columns=None):
        ident = identity[name]
        columns = columns or [column_name(ident["table"], c) for c in ident["columns"]]
        return ident["root"] + "/" + "/".join("{" + c + "}" for c in columns)

    # --- one triples map per table that holds properties of a class ---
    maps, rows, auxiliary = collections.OrderedDict(), [], collections.OrderedDict()
    for name, cls in classes.items():
        if name not in identity:
            continue
        ident = identity[name]
        maps[name] = {"id": name, "class": name, "table": ident["table"], "subject": template(name), "typed": True,
                      "explode": None, "objects": []}
        for shape in by_class.get(name, []):
            table, column = shape["table"], shape["column"]
            if table == ident["table"]:
                target_map, subject_columns = name, None
            else:                                         # a satellite: the same record, by the same hash key
                if cls["kind"] == "transactional_entity" or first_column.get(table) != ident["columns"][0]:
                    problems.append(f"{shape['name']}: {table} is not {ident['table']} and not a satellite keyed like it")
                    continue
                target_map, subject_columns = f"{name}.{table}", [column_name(table, first_column[table])]
            if shape["array"]:                            # one triple per element of the array
                target_map, subject_columns = f"{name}.{table}.{column}", [column_name(table, first_column[table])]
            if target_map not in maps:
                maps[target_map] = {"id": target_map, "class": name, "table": table,
                                    "subject": template(name, subject_columns), "typed": False,
                                    "explode": column_name(table, column) if shape["array"] else None, "objects": []}
            entry = {"property": shape["name"], "iri": shape["iri"], "column": column_name(table, column),
                     "kind": "column", "datatype": "", "target": "", "template": "", "join": None, "parent": "",
                     "basis": ""}
            if shape["kind"] == "datatype":
                entry["datatype"] = "" if shape["datatype"] == "xsd:string" else shape["datatype"]
                entry["basis"] = "the column holds the value"
            else:
                target = shape["target"]
                entry["target"] = target
                if target not in identity:
                    problems.append(f"{shape['name']}: its target {target} has no identifier")
                    continue
                t = identity[target]
                reference = link_reference.get((table, column))
                if reference and reference["target_kind"] == "transactional_entity":
                    hub = core_hubs.get(reference["references_hub"])
                    rule = hub_rule.get(reference["references_hub"])
                    business = hub["business_key_columns"].split() if hub else []
                    if not hub or not rule or len(business) != 1 or len(t["columns"]) != 1:
                        problems.append(f"{shape['name']}: no single business key to reach {target} through "
                                        f"{reference['references_hub']}")
                        continue
                    if name_of.get(rule[0]) != target or rule[1] != t["columns"][0]:
                        problems.append(f"{shape['name']}: {DV2_MAPPING} keys {reference['references_hub']} on "
                                        f"{rule[0]}.{rule[1]}, which is not the key of {target}")
                        continue
                    auxiliary[hub["hub"]] = {"id": f"hub.{hub['hub']}", "class": target, "table": hub["hub"],
                                             "subject": template(target, business), "typed": False, "explode": None,
                                             "objects": [], "hash_key": hub["hash_key"], "business_key": business[0],
                                             "comment": hub["business_key_comment"], "rule": rule}
                    entry.update(kind="core_hub", parent=f"hub.{hub['hub']}", join=(entry["column"], hub["hash_key"]),
                                 basis=f"[VERIFIED] {DV2_MAPPING} (line {rule[2]}) gives the business key of {hub['hub']} as "
                                       f"{rule[0]}.{rule[1]}. [INFERRED] {hub['hub']}.{business[0]} therefore holds the key "
                                       f"of the {rule[0]} record. The hub's DDL comment describes the column as "
                                       f"'{hub['business_key_comment']}'.")
                elif len(t["columns"]) == 1:
                    stated = foreign_key.get((table, column))
                    if cls["kind"] == "transactional_entity":
                        if not stated or stated["target_attribute"] not in (t["columns"][0], ""):
                            problems.append(f"{shape['name']}: the foreign key does not name the key column of {target}")
                            continue
                        if stated["target_attribute"]:
                            entry["basis"] = (f"the column holds {stated['target_entity']}.{stated['target_attribute']}, "
                                              f"the key of the record it refers to")
                        else:
                            entry["basis"] = (f"[INFERRED] the DDL comment names the table {stated['target_entity']} but no "
                                              f"column; the column is taken to hold its key, {t['columns'][0]}. "
                                              f"The comment reads: '{shape_comment(table, column)}'")
                    else:
                        if not column.endswith(t["columns"][0]):
                            problems.append(f"{shape['name']}: {column} does not hold the hash key {t['columns'][0]}")
                            continue
                        entry["basis"] = f"the column holds the hash key of {t['table']}"
                    entry.update(kind="template", template=template(target, [entry["column"]]))
                else:
                    codes = [c for c in t["columns"] if c != VERSION_COLUMN]
                    if len(codes) != 1 or VERSION_COLUMN not in t["columns"]:
                        problems.append(f"{shape['name']}: {target} has a composite key that is not a code and a start date")
                        continue
                    entry.update(kind="join", parent=target, join=(entry["column"], codes[0]),
                                 basis=f"[INFERRED] the column holds {t['table']}.{codes[0]}. A code has one row per "
                                       f"version ({VERSION_COLUMN}), so the reference is to every version of the code.")
            maps[target_map]["objects"].append(entry)
            rows.append([name, shape["name"], shape["kind"], table, entry["column"], shape["structure"], entry["kind"],
                         entry["target"], entry["datatype"] or ("xsd:string" if shape["kind"] == "datatype" else ""),
                         target_map, entry["basis"]])
    for aux in auxiliary.values():
        maps[aux["id"]] = aux

    mapped = {r[1] for r in rows}
    for name, shapes in by_class.items():
        for shape in shapes:
            if shape["name"] not in mapped and name in identity:
                problems.append(f"{shape['name']}: not mapped")
    order_rows, event_rows, fix_rows, facts = build_crosswalks(classes, shapes_model["properties"], problems)
    return problems, {"classes": classes, "identity": identity, "maps": maps, "rows": rows, "auxiliary": auxiliary,
                      "properties": shapes_model["properties"], "order_types": order_rows, "events": event_rows,
                      "fix_tags": fix_rows, "facts": facts}


# ---------------------------------------------------------------- R2RML

def turtle(model):
    lit = bo.lit
    out = [
        "# CAT Trade Lifecycle Ontology - physical mapping (W3C R2RML).",
        "#",
        "# Generated by scripts/build_mappings.py from ontology/core/properties.csv and",
        "# ontology/constraints/keys.csv. Do not edit by hand; re-run the script.",
        "#",
        "# Subject and object templates are relative IRIs. Give the R2RML processor the base IRI",
        "# under which your records should live.",
        "",
        f"@prefix cat:  <{BASE}> .",
        f"@prefix map:  <{MAPPING}> .",
        "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .",
        "@prefix rr:   <http://www.w3.org/ns/r2rml#> .",
        "@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .",
    ]
    for m in model["maps"].values():
        out += ["", f"map:{m['id']}", "    a rr:TriplesMap ;"]
        if m["explode"]:
            key = re.search(r"\{(\w+)\}", m["subject"]).group(1)
            query = f"SELECT {key}, explode({m['explode']}) AS {m['explode']} FROM {m['table']}"
            out += [f"    rdfs:comment {lit('One row per element of the array column ' + m['explode'] + '. Spark SQL.', 'en')} ;",
                    f"    rr:logicalTable [ rr:sqlQuery {lit(query)} ] ;"]
        else:
            if "rule" in m:
                out.append("    rdfs:comment " + lit(
                    f"Not a class of its own: resolves a hash key of {m['table']} to the {m['rule'][0]} record it stands for.",
                    "en") + " ;")
            out.append(f"    rr:logicalTable [ rr:tableName {lit(m['table'])} ] ;")
        subject = f"rr:template {lit(m['subject'])}" + (f" ; rr:class cat:{m['class']}" if m["typed"] else "")
        out.append(f"    rr:subjectMap [ {subject} ]" + (" ;" if m["objects"] else " ."))
        for i, o in enumerate(m["objects"]):
            if o["kind"] == "column":
                obj = f"rr:column {lit(o['column'])}" + (f" ; rr:datatype {o['datatype']}" if o["datatype"] else "")
            elif o["kind"] == "template":
                obj = f"rr:template {lit(o['template'])} ; rr:termType rr:IRI"
            else:
                obj = (f"rr:parentTriplesMap map:{o['parent']} ; "
                       f"rr:joinCondition [ rr:child {lit(o['join'][0])} ; rr:parent {lit(o['join'][1])} ]")
            out.append(f"    rr:predicateObjectMap [ rr:predicate cat:{o['property']} ; rr:objectMap [ {obj} ] ]"
                       + (" ;" if i < len(m["objects"]) - 1 else " ."))
    return "\n".join(out) + "\n"


# ---------------------------------------------------------------- report

def report(model):
    rows, maps, identity, classes = model["rows"], model["maps"], model["identity"], model["classes"]
    kinds = collections.Counter(r[6] for r in rows)
    structures = collections.Counter(r[5] for r in rows)
    tables = {m["table"] for m in maps.values()}
    by_kind = collections.Counter(classes[name]["kind"] for name in identity)
    subtypes = sorted(name for name, i in identity.items() if i["root"] != name)
    lines = [
        "# P5 Mapping report", "",
        "Generated by `scripts/build_mappings.py`. Do not edit by hand; re-run the script.", "",
        f"`{R2RML}` maps **{len(identity)} classes** and **{len(rows)} properties** onto **{len(tables)} tables**, "
        f"in **{len(maps)} triples maps**.", "",
        "## How a record is identified", "",
        "| Kind of class | Classes | Identifier |", "|---|---:|---|",
        f"| Entity | {by_kind['transactional_entity'] - len(subtypes)} | its primary key: `<Class>/{{key}}` |",
        f"| Subtype entity | {len(subtypes)} | its parent's identifier, so both rows describe one record |",
        f"| Hub concept | {by_kind['hub_concept']} | the hub's hash key |",
        f"| Link | {by_kind['hub_link']} | the link's hash key |", "",
        "Subtypes: " + ", ".join(f"`{s}` (as `{identity[s]['root']}`)" for s in subtypes) + ".", "",
        "Identifiers with more than one column:", "",
    ]
    lines += [f"- `{name}`: " + ", ".join(f"`{c}`" for c in i["columns"])
              for name, i in identity.items() if len(i["columns"]) > 1]
    lines += ["", "## How each property is mapped", "",
              "| Mapping | Properties | Meaning |", "|---|---:|---|",
              f"| Column | {kinds['column']} | the column holds the value |",
              f"| Template | {kinds['template']} | the column holds the key of the record referred to |",
              f"| Join to a reference table | {kinds['join']} | the column holds a code; the reference is to every version of it |",
              f"| Join through a core hub | {kinds['core_hub']} | a link reaches an entity through a hub of the core Data Vault |",
              "", "| Where the column is | Properties |", "|---|---:|",
              f"| An entity's own table | {structures['table']} |", f"| A hub | {structures['hub']} |",
              f"| A link | {structures['link']} |", f"| A satellite | {structures['satellite']} |", "",
              "Array columns, mapped with one triple per element: "
              + ", ".join(f"`{m['table']}.{m['explode']}`" for m in maps.values() if m["explode"]) + ".", "",
              "## References to a reference table", "",
              "| Property | Reference table | Joined on |", "|---|---|---|"]
    for m in maps.values():
        lines += [f"| `{o['property']}` | `{identity[o['parent']]['table']}` | `{o['join'][0]}` = `{o['join'][1]}` |"
                  for o in m["objects"] if o["kind"] == "join"]
    loose = [r for r in rows if r[6] == "template" and "names the table" in r[10]]
    lines += ["", "## Foreign keys that name a table but no column", "",
              "The column is taken to hold the key of the table it names.", ""]
    lines += [f"- `{r[1]}` ({r[3]}.{r[4]}): {r[10].split('The comment reads: ', 1)[-1]}" for r in loose] or ["- none"]
    lines += ["", "## References through a hub of the core Data Vault", "",
              f"`{DV2_MAPPING}` gives each hub's business key as a column of an entity. The hub's own DDL comment "
              "describes the column differently. The mapping follows the first; the second is shown so the two can be compared.",
              "", "| Hub | Business key column | " + DV2_MAPPING + " says | The hub's DDL comment says | Used by |",
              "|---|---|---|---|---|"]
    for aux in model["auxiliary"].values():
        users = sorted(o["property"] for m in maps.values() for o in m["objects"] if o["parent"] == aux["id"])
        lines.append(f"| `{aux['table']}` | `{aux['business_key']}` | `{aux['rule'][0]}.{aux['rule'][1]}` (line {aux['rule'][2]}) "
                     f"| {aux['comment']} | " + ", ".join(f"`{u}`" for u in users) + " |")
    # --- crosswalks ---
    orders, events, fix, facts = model["order_types"], model["events"], model["fix_tags"], model["facts"]
    status = collections.Counter(r[7] for r in orders)
    lines += ["", "## The firm's order types as CAT `orderType` values", "",
              f"The CAT field `orderType` allows {', '.join(f'`{v}`' for v in facts['cat_order_types'])} (CAT IM Technical "
              f"Specifications {facts['spec_version']}, Appendix G). `ref_order_type` holds {len(orders)} order types of the "
              "firm's own. Each is given a CAT value in one of two ways: a passage of the specification that names the kind "
              "of order, or the specification's rule that a price is required for `LMT` and must be blank for `MKT`, applied "
              "to the pipeline row's `requires_price`.", "",
              "| Basis | Order types |", "|---|---:|"]
    lines += [f"| {k[0].upper() + k[1:]} | {status[k]} |" for k in sorted(status)]
    lines += ["", "| Order type | Requires a price | Specification | Price rule | CAT `orderType` | `handlingInstructions` | Basis |",
              "|---|---|---|---|---|---|---|"]
    lines += [f"| `{r[0]}` | {r[2]} | {r[3] or '-'} | {r[4]} | **{r[5]}** | {r[6] or '-'} | {r[7]} |" for r in orders]
    differ = [r[0] for r in orders if r[8] == "no"]
    lines += ["", "Where the specification and the price rule differ, the specification is followed: "
              + (", ".join(f"`{c}`" for c in differ) or "nowhere") + "."]
    if facts["cat_order_types_unused"]:
        lines += ["", "No order type of the firm translates to: " + ", ".join(f"`{v}`" for v in facts["cat_order_types_unused"]) + "."]
    known = [r for r in events if r[3] == "yes"]
    unknown = sorted({r[2] for r in events if r[3] == "no"})
    lines += ["", "## CAT event types per entity", "",
              f"`{CATALOG}` names CAT events for {len({r[1] for r in events})} entities: {len(known)} statements, of "
              f"{len({r[2] for r in known})} distinct event types out of the {facts['events_in_spec']} in `{EVENTS}`.", "",
              "| Entity | Event types |", "|---|---|"]
    per_entity = collections.OrderedDict()
    for r in known:
        per_entity.setdefault(r[1], []).append(r[2])
    lines += [f"| `{entity}` | {', '.join(codes)} |" for entity, codes in per_entity.items()]
    lines += ["", "Codes the catalog names that are not CAT IM event types: "
              + (", ".join(f"`{c}` ({', '.join(sorted({r[1] for r in events if r[2] == c}))})" for c in unknown) or "none") + "."]
    fix_status = collections.Counter(r[7] for r in fix)
    wrong = [r for r in fix if r[2].startswith("not the name")]
    lines += ["", "## FIX tags per property", "",
              f"`{FIX_TAG_MAP}` has {len(fix)} rows. {fix_status['mapped']} name a column of the model and so a property.", "",
              "| Row | Count |", "|---|---:|"]
    lines += [f"| {k[0].upper() + k[1:]} | {v} |" for k, v in sorted(fix_status.items())]
    lines += ["", "Rows whose column is not in the model:", ""]
    lines += [f"- tag {r[0]} {r[1]}: `{r[4]}.{r[5]}`" for r in fix if r[7] == "the column is not in the model"] or ["- none"]
    lines += ["", "Rows whose field name is not the name of the tag in the pinned FIX files:", ""]
    lines += [f"- tag {r[0]} {r[1]}: {r[2]}" for r in wrong] or ["- none"]
    lines += ["", "Rows that use a FIX 4.2 name which a later version changed or removed:", ""]
    lines += [f"- tag {r[0]} {r[1]}: {r[2]}" for r in fix if r[2].startswith("the name of this tag in FIX 4.2")] or ["- none"]
    lines += ["", "## CAT fields are not tied to the ontology yet", "",
              f"`{CAT_FIELD_MAP}` ties {facts['cat_fields']} CAT fields to columns of {facts['gold_tables']} Gold tables, in "
              f"{facts['cat_field_rows']} rows that `guardrails/validate_field_specifications.py` checks. The ontology describes the model "
              "below Gold, so tying a CAT field to a property needs the lineage from each Gold column back to Silver. The "
              f"only statement of that lineage is the code of the Gold pipelines under `{GOLD_PIPELINES}/`. They read "
              f"{facts['silver_read']} Silver tables, and {len(facts['silver_missing'])} of those are not defined by any DDL "
              "file, so the lineage cannot be followed:", ""]
    lines += [f"- `{t}`, read by " + ", ".join(f"`{f.rsplit('/', 1)[-1]}`" for f in files)
              for t, files in facts["silver_missing"].items()] or ["- none"]
    return "\n".join(lines) + "\n"


def render():
    problems, model = build()
    if problems:
        return problems, {}
    identifiers = [[name, model["classes"][name]["kind"], i["table"], " ".join(i["columns"]),
                    model["maps"][name]["subject"], i["basis"]] for name, i in model["identity"].items()]
    return [], {
        R2RML: turtle(model),
        os.path.join(OUT_DIR, "physical_map.csv"): to_csv(
            ["class", "property", "kind", "table", "column", "structure", "mapping", "target_class", "datatype",
             "triples_map", "basis"], model["rows"]),
        os.path.join(OUT_DIR, "identifiers.csv"): to_csv(
            ["class", "kind", "table", "identifier_columns", "subject_template", "basis"], identifiers),
        os.path.join(OUT_DIR, "order_type_translation.csv"): to_csv(
            ["order_type_code", "order_type_name", "requires_price", "specification_says", "price_rule_gives",
             "cat_order_type", "cat_handling_instruction", "basis", "price_rule_agrees", "evidence"], model["order_types"]),
        os.path.join(OUT_DIR, "class_cat_events.csv"): to_csv(
            ["class", "entity", "code", "is_a_cat_event_type", "event_name", "section", "source"], model["events"]),
        os.path.join(OUT_DIR, "fix_tags.csv"): to_csv(
            ["fix_tag", "fix_field_name", "name_check", "fix_msg_type", "entity", "column", "property", "status", "source"],
            model["fix_tags"]),
        REPORT: report(model),
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="Fail if the committed files are stale; write nothing.")
    args = ap.parse_args(argv)
    problems, files = render()
    if problems:
        for p in problems:
            log(f"[mapping][FAIL] {p}")
        return 1
    if args.check:
        stale = [rel for rel, text in files.items() if not os.path.exists(os.path.join(REPO, rel))
                 or open(os.path.join(REPO, rel), encoding="utf-8").read() != text]
        if stale:
            log("[mapping][FAIL] stale or missing: " + ", ".join(sorted(stale))
                + ". Run python3 scripts/build_mappings.py and commit the result.")
            return 1
        log("[mapping] the mapping files are up to date.")
        return 0
    for rel, text in files.items():
        os.makedirs(os.path.dirname(os.path.join(REPO, rel)), exist_ok=True)
        with open(os.path.join(REPO, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    log("[mapping] wrote " + ", ".join(sorted(files)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
