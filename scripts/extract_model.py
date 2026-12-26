#!/usr/bin/env python3
"""P0 Extract: inventory the data model from the repository's source files.

Everything the ontology is built from is read here, from the DDL and the other
source files, never typed in by hand:

  ontology/extract/tables.csv         every CREATE TABLE in every DDL file
  ontology/extract/entities.csv       the transactional entities (the full Delta
                                      Lake DDL is the canonical copy)
  ontology/extract/attributes.csv     every column of those entities
  ontology/extract/relationships.csv  foreign keys, with the evidence for each
  ontology/extract/enumerations.csv   value lists enforced by CHECK constraints
  ontology/extract/scope.csv          the concepts the ontology models: every
                                      transactional entity, plus each business
                                      concept that exists only as a Data Vault
                                      hub (multi-leg, option and CAIS)
  ontology/extract/hub_concept_attributes.csv   columns of those hubs and of
                                      the satellites attached to them
  ontology/extract/hub_concept_links.csv        the links that connect them
  ontology/extract/hub_concept_references.csv   foreign keys a hub declares to another hub
  ontology/extract/core_hubs.csv      the hubs of the core Data Vault (ddl/dv2/): hash key,
                                      business key column and what its comment says it holds
  ontology/extract/hub_link_references.csv      which hub each key column of a link names
  ontology/extract/hub_link_attributes.csv      columns of each link and of its satellites
  ontology/extract/summary.json       counts and reconciliation results
  ontology/extract/P0_EXTRACT_REPORT.md   the same, for reading

What counts as evidence. The transactional DDL declares no PRIMARY KEY or
FOREIGN KEY constraints: keys are stated in column comments ("FK to
party.party_id", "Primary key"), in commented-out CONSTRAINT lines, in
docs/entity_catalog_expanded.md and in docs/relationship_matrix.csv. Each key
and relationship is therefore written with the sources that state it, and the
report lists where those sources disagree or point at something that does not
exist. Nothing is inferred from column names.

Usage:
  python3 scripts/extract_model.py            write the files
  python3 scripts/extract_model.py --check    fail if the committed files are stale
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

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402
from validate_check_constraints import extract_check_constraints  # noqa: E402

OUT_DIR = os.path.join("ontology", "extract")
CANONICAL = "ddl/CAT_PreTrade_DDL_DeltaLake.sql"
DIALECT_FILES = {
    "delta": CANONICAL,
    "hive": "ddl/CAT_PreTrade_DDL_Hive.sql",
    "fabric_lakehouse": "ddl/CAT_PreTrade_DDL_Fabric_Lakehouse.sql",
    "fabric_warehouse": "ddl/CAT_PreTrade_DDL_Fabric_Warehouse.sql",
}
SPLIT_DIR = "ddl/expanded-model"
CATALOG = "docs/entity_catalog_expanded.md"
MATRIX = "docs/relationship_matrix.csv"
EVENTS = "primary-sources/cat_im_event_types.csv"
CAIS_ENUMS = "primary-sources/cais_enumerations.csv"
SPEC_PINS = "guardrails/spec_pins.json"
FIELD_MAPPING = "ddl/gold/06_cat_field_mapping.csv"

_CONSTRAINT_WORDS = {"constraint", "primary", "foreign", "check", "unique"}
_COLUMN_END = re.compile(
    r"\b(NOT\s+NULL|NULL|DEFAULT|GENERATED|COMMENT|CHECK|PRIMARY\s+KEY|REFERENCES|CONSTRAINT|IDENTITY)\b", re.I)
_QUOTED = r"'((?:[^']|'')*)'"
_FK_IN_COMMENT = re.compile(r"\bFK to (\w+)(?:\.(\w+))?")
_PK_IN_COMMENT = re.compile(r"\bprimary key\b|\bPK\b", re.I)
_FK_DECLARED = re.compile(
    r"\bCONSTRAINT\s+(\w+)\s+FOREIGN\s+KEY\s*\((\w+)\)\s*REFERENCES\s+(?:\w+\.)?(\w+)\s*\((\w+)\)", re.I)
_FK_CONSTRAINT_LINE = re.compile(
    r"--.*?CONSTRAINT\s+(\w+)\s+FOREIGN\s+KEY\s*\((\w+)\)\s*REFERENCES\s+(\w+)\s*\((\w+)\)", re.I)
# Columns every Data Vault structure carries; they describe the load, not the business concept.
_DV2_TECHNICAL = {"load_dts", "load_end_dts", "record_source", "hash_diff", "dv2_source_hk"}
_PREFIX_TYPES = [("hub_", "hub"), ("link_", "link"), ("sat_", "satellite"), ("pit_", "point_in_time"),
                 ("bridge_", "bridge"), ("dim_", "dimension"), ("fact_", "fact"), ("ref_", "reference")]


EVENT_MODEL_SUFFIX = "_events_silver_delta.sql"


def read(rel):
    with open(os.path.join(REPO, rel), encoding="utf-8") as fh:
        return fh.read()


def sha256(rel):
    with open(os.path.join(REPO, rel), "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def ddl_files():
    found = []
    for base, _, names in os.walk(os.path.join(REPO, "ddl")):
        found += [os.path.relpath(os.path.join(base, n), REPO).replace(os.sep, "/")
                  for n in names if n.endswith(".sql")]
    return sorted(found)


# --- SQL parsing ---------------------------------------------------------------

def blank_comments(sql):
    """Replace `-- ...` and `/* ... */` comments with spaces, outside string literals.

    Newlines and every offset are kept, so positions in the result are positions in `sql`.
    """
    out, i, quoted = [], 0, False
    while i < len(sql):
        ch = sql[i]
        if ch == "'":
            quoted = not quoted
        elif not quoted and (sql.startswith("--", i) or sql.startswith("/*", i)):
            if sql.startswith("--", i):
                end = sql.find("\n", i)
                end = len(sql) if end == -1 else end
            else:
                end = sql.find("*/", i + 2)
                end = len(sql) if end == -1 else end + 2
            out.append(re.sub(r"[^\n]", " ", sql[i:end]))
            i = end
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def find_unquoted(text, char, start=0):
    """Index of the first `char` at or after `start` that is outside a string literal, or -1."""
    quoted = False
    for i in range(start, len(text)):
        if text[i] == "'":
            quoted = not quoted
        elif text[i] == char and not quoted:
            return i
    return -1


def split_top_level(body):
    """Split a CREATE TABLE body on its top-level commas. Yields (offset, item)."""
    depth = angle = start = 0
    quoted = False
    for i, ch in enumerate(body):
        if ch == "'":
            quoted = not quoted
        elif quoted:
            continue
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "<" and re.search(r"(ARRAY|MAP|STRUCT)\s*$", body[:i], re.I):
            angle += 1
        elif ch == ">" and angle:
            angle -= 1
        elif ch == "," and depth == 0 and angle == 0:
            yield start, body[start:i]
            start = i + 1
    yield start, body[start:]


def unquote(text):
    return text.replace("''", "'")


def blank_check_text_in_literals(sql):
    """Blank every string literal that mentions CHECK, keeping offsets.

    A column comment can describe a constraint in words, as in
    COMMENT '... CHECK (risk_framework IN (''FRTB'', ''CRR''))'. That text is
    documentation, not a constraint, and must not be read as one. The values of
    a real CHECK list are literals too, but they never contain the word CHECK.
    """
    def blank(match):
        literal = match.group(0)
        return "'" + " " * (len(literal) - 2) + "'" if re.search(r"\bCHECK\b", literal, re.I) else literal
    return re.sub(_QUOTED, blank, sql)


def parse_column(item):
    """Parse one column definition. Returns None for a constraint row or an empty item."""
    m = re.match(r"\s*[`\"\[]?(\w+)[`\"\]]?\s+(.*)$", item, re.S)
    if not m or m.group(1).lower() in _CONSTRAINT_WORDS:
        return None
    name, rest = m.group(1), m.group(2).strip()
    comment = re.search(r"\bCOMMENT\s+" + _QUOTED, rest, re.I | re.S)
    # Find where the type ends: the first column keyword outside quotes and parentheses.
    masked = re.sub(_QUOTED, lambda q: "'" + " " * (len(q.group(0)) - 2) + "'", rest)
    depth, type_end = 0, len(rest)
    for km in _COLUMN_END.finditer(masked):
        depth = masked[:km.start()].count("(") - masked[:km.start()].count(")")
        if depth == 0:
            type_end = km.start()
            break
    default = re.search(r"\bDEFAULT\s+(.+?)(?=\s+(?:NOT\s+NULL|NULL|GENERATED|COMMENT|CHECK|CONSTRAINT)\b|$)",
                        masked, re.I | re.S)
    return {
        "name": name.lower(),
        "declared_name": name,      # as written in the DDL; eight hub columns are in mixed case
        "data_type": re.sub(r"\s+", " ", rest[:type_end]).strip(),
        "nullable": not re.search(r"\bNOT\s+NULL\b", masked, re.I),
        "default": re.sub(r"\s+", " ", rest[default.start(1):default.end(1)]).strip() if default else "",
        "generated": bool(re.search(r"\bGENERATED\b", masked, re.I)),
        "comment": unquote(comment.group(1)) if comment else "",
    }


def inline_comment(text, start):
    """The `-- ...` comment that ends the line of `text` holding position `start`, or ''."""
    end = text.find("\n", start)
    line = text[start:len(text) if end == -1 else end]
    quoted = False
    for i, ch in enumerate(line):
        if ch == "'":
            quoted = not quoted
        elif not quoted and line.startswith("--", i):
            return line[i + 2:].strip()
    return ""


def parse_tables(rel):
    """Every CREATE TABLE in one file: name, line, columns, table comment, properties, CHECK lists."""
    text = read(rel)
    tables = []
    for name, body, body_start, body_end, _ in find_create_tables(text):
        clean = blank_comments(body)
        columns = []
        for offset, item in split_top_level(clean):
            col = parse_column(item)
            if col:
                lead = len(item) - len(item.lstrip())
                col["line"] = text.count("\n", 0, body_start + offset + lead) + 1
                col["inline_comment"] = inline_comment(text, body_start + offset + lead)
                columns.append(col)
        tail_end = find_unquoted(text, ";", body_end)
        tail = text[body_end:len(text) if tail_end == -1 else tail_end]
        table_comment = re.search(r"^\s*COMMENT\s+" + _QUOTED, tail, re.I | re.M)
        partition = re.search(r"PARTITIONED\s+BY\s*\(([^)]*)\)", tail, re.I)
        tables.append({
            "name": name.lower(),
            "file": rel,
            "line": text.count("\n", 0, text.rfind("CREATE", 0, body_start)) + 1,
            "end": body_end,
            "columns": columns,
            "comment": unquote(table_comment.group(1)) if table_comment else "",
            "properties": {k: unquote(v) for k, v in re.findall(_QUOTED + r"\s*=\s*" + _QUOTED, tail)},
            "partitioned_by": [c.strip().split()[0].lower() for c in partition.group(1).split(",") if c.strip()]
            if partition else [],
            "checks": extract_check_constraints(blank_check_text_in_literals(clean)),
            # Foreign keys declared as constraints. `clean` has no comments, so a commented-out
            # CONSTRAINT line is not one of them.
            "foreign_keys": [{"constraint": m.group(1).lower(), "column": m.group(2).lower(),
                              "target_table": m.group(3).lower(), "target_column": m.group(4).lower(),
                              "line": text.count("\n", 0, body_start + m.start()) + 1}
                             for m in _FK_DECLARED.finditer(clean)],
        })
    return tables


# --- classification ------------------------------------------------------------

def dialect_of(rel):
    name = os.path.basename(rel).lower()
    if "fabric_warehouse" in name:
        return "fabric_warehouse"
    if "fabric_lakehouse" in name:
        return "fabric_lakehouse"
    if "hive" in name or "expanded-model-hive" in rel:
        return "hive"
    return "delta"


def structure_of(table, rel):
    """(structure_type, layer) from the table's name prefix and the folder it is in."""
    in_transactional = rel.startswith(("ddl/CAT_PreTrade_DDL_", "ddl/expanded-model"))
    for prefix, kind in _PREFIX_TYPES:
        if table.startswith(prefix):
            if kind == "reference":
                return ("reference_entity", "transactional") if in_transactional else ("reference", "silver_dv2")
            return kind, "gold" if kind in ("dimension", "fact") else "silver_dv2"
    if in_transactional:
        return "entity", "transactional"
    return "operational", "gold" if "/gold/" in rel or "gold" in os.path.basename(rel) else "silver_dv2"


# --- other sources -------------------------------------------------------------

def parse_catalog():
    """{entity: {"type": ..., "primary_key": [...]}} from the entity catalog's Markdown tables."""
    found, header = {}, []
    for line in read(CATALOG).splitlines():
        if not line.startswith("|"):
            header = []
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if set("".join(cells)) <= set("-: "):
            continue
        if not header:
            header = [c.lower() for c in cells]
            continue
        entity = re.fullmatch(r"`(\w+)`", cells[0])
        if not entity or header[0] != "entity":
            continue
        row = dict(zip(header, cells))
        # A row with fewer cells than its header leaves the key column unstated.
        key = row.get("primary key", "") if len(cells) == len(header) else ""
        found[entity.group(1)] = {
            "type": row.get("type", ""),
            "primary_key": re.findall(r"\w+", re.sub(r"\(FK\)", "", key.replace("`", ""))),
            "complete_row": len(cells) == len(header),
        }
    return found


def csv_rows(rel):
    return list(csv.DictReader(io.StringIO(read(rel))))


# --- extraction ----------------------------------------------------------------

def extract():
    files = ddl_files()
    parsed = {rel: parse_tables(rel) for rel in files}

    # tables.csv: every CREATE TABLE everywhere
    table_rows = []
    for rel in files:
        for t in parsed[rel]:
            kind, layer = structure_of(t["name"], rel)
            table_rows.append({"table": t["name"], "structure_type": kind, "layer": layer,
                               "dialect": dialect_of(rel), "source_file": rel, "line": t["line"],
                               "column_count": len(t["columns"])})
    table_rows.sort(key=lambda r: (r["table"], r["source_file"]))

    canonical = {t["name"]: t for t in parsed[CANONICAL]}
    by_dialect = {d: {t["name"]: t for t in parsed[rel]} for d, rel in DIALECT_FILES.items()}
    split_files = sorted(f for f in files if re.match(SPLIT_DIR + r"/\d\d_", f))
    split = {t["name"]: t for rel in split_files for t in parsed[rel]}
    catalog = parse_catalog()

    def column_names(table):
        return {c["name"] for c in table["columns"]}

    # relationships: gather every stated foreign key, with its evidence
    stated = collections.defaultdict(lambda: {"evidence": set(), "cardinality": "", "description": ""})
    for name, t in canonical.items():
        for col in t["columns"]:
            for target, target_col in _FK_IN_COMMENT.findall(col["comment"]):
                stated[(name, col["name"], target.lower(), target_col.lower())]["evidence"].add("column_comment")
    text = read(CANONICAL)
    ordered = sorted(canonical.values(), key=lambda t: t["end"])
    orphan_constraints = []
    for m in _FK_CONSTRAINT_LINE.finditer(text):
        constraint, column, target, target_col = (g.lower() for g in m.groups())
        before = [t for t in ordered if t["end"] <= m.start()]
        owner = next((t for t in reversed(before[-2:]) if column in {c["name"] for c in t["columns"]}), None)
        if owner:
            stated[(owner["name"], column, target, target_col)]["evidence"].add("constraint_comment")
        else:
            orphan_constraints.append(constraint)
    matrix = csv_rows(MATRIX)
    for row in matrix:
        key = tuple(row[k].strip().lower() for k in ("source_entity", "source_column", "target_entity", "target_column"))
        stated[key]["evidence"].add("relationship_matrix")
        stated[key]["cardinality"] = row["cardinality"].strip()
        stated[key]["description"] = row["description"].strip()

    def resolves(entity, column):
        if entity not in canonical:
            return "no_such_entity"
        if column and column not in {c["name"] for c in canonical[entity]["columns"]}:
            return "no_such_attribute"
        return "yes"

    relationship_rows = []
    for (src, src_col, dst, dst_col), info in sorted(stated.items()):
        relationship_rows.append({
            "source_entity": src, "source_attribute": src_col, "target_entity": dst, "target_attribute": dst_col,
            "cardinality": info["cardinality"], "evidence": "+".join(sorted(info["evidence"])),
            "source_resolves": resolves(src, src_col), "target_resolves": resolves(dst, dst_col),
            "description": info["description"],
        })

    # entities.csv and attributes.csv
    entity_rows, attribute_rows = [], []
    for name in sorted(canonical):
        t = canonical[name]
        pk_comment = [c["name"] for c in t["columns"] if _PK_IN_COMMENT.search(c["comment"])]
        pk_catalog = catalog.get(name, {}).get("primary_key", [])
        if pk_comment and pk_catalog:
            pk_status = "agree" if set(pk_comment) == set(pk_catalog) else "differ"
        else:
            pk_status = "comment_only" if pk_comment else "catalog_only" if pk_catalog else "none_stated"
        entity_rows.append({
            "entity": name,
            "subject_area": t["properties"].get("subject_area", ""),
            "column_count": len(t["columns"]),
            "primary_key_in_column_comments": " ".join(pk_comment),
            "primary_key_in_entity_catalog": " ".join(pk_catalog),
            "primary_key_status": pk_status,
            "in_hive": "yes" if name in by_dialect["hive"] else "no",
            "in_fabric_lakehouse": "yes" if name in by_dialect["fabric_lakehouse"] else "no",
            "in_fabric_warehouse": "yes" if name in by_dialect["fabric_warehouse"] else "no",
            "in_entity_catalog": "yes" if name in catalog else "no",
            "catalog_type": catalog.get(name, {}).get("type", ""),
            "pii_columns": t["properties"].get("pii_columns", "").replace(",", " "),
            "partitioned_by": " ".join(t["partitioned_by"]),
            "source_file": t["file"], "line": t["line"],
            "split_file": split[name]["file"] if name in split else "",
            "description": t["comment"],
        })
        for ordinal, col in enumerate(t["columns"], 1):
            target = _FK_IN_COMMENT.search(col["comment"])
            attribute_rows.append({
                "entity": name, "ordinal": ordinal, "attribute": col["name"], "data_type": col["data_type"],
                "nullable": "yes" if col["nullable"] else "no", "default": col["default"],
                "generated": "yes" if col["generated"] else "no",
                "audit_column": "yes" if col["name"].startswith("_") else "no",
                "references": (target.group(1).lower() + ("." + target.group(2).lower() if target.group(2) else ""))
                if target else "",
                "source_file": t["file"], "line": col["line"], "comment": col["comment"],
            })

    # scope.csv, hub_concept_attributes.csv, hub_concept_links.csv: business concepts that have a
    # Data Vault hub but no transactional entity. A hub's first column is its hash key; a
    # satellite belongs to the hub or link whose hash key is its own first column; a link
    # references the hub whose hash key each of its other key columns names (also with a role
    # prefix, as in parent_option_order_hk).
    core_dv2 = {t["name"]: t for rel in files if rel.startswith("ddl/dv2/dv2_") and "fabric" not in rel
                for t in parsed[rel]}
    # The equity Silver model is not among these files, and neither is the option event model
    # (ddl/option/NN_option_events_silver_delta.sql), which is built on its pattern: their hubs are the
    # keys of event families, not business concepts. They are listed with the hubs outside the core
    # files, and no concept is made of them.
    product = {t["name"]: t for rel in files
               if re.search(r"/(cais|multileg|option)/\d\d_\w+_silver_delta\.sql$", rel) and not rel.endswith(EVENT_MODEL_SUFFIX)
               for t in parsed[rel]}
    all_hubs = {n: t for n, t in {**core_dv2, **product}.items() if n.startswith("hub_")}
    hub_key = {n: t["columns"][0]["name"] for n, t in all_hubs.items() if t["columns"]}
    concept_hubs = {n: t for n, t in product.items() if n.startswith("hub_") and n not in core_dv2}

    def parent_of(satellite):
        key = satellite["columns"][0]["name"] if satellite["columns"] else ""
        return next((n for n, t in product.items()
                     if n.startswith(("hub_", "link_")) and t["columns"] and t["columns"][0]["name"] == key), "")

    satellites = collections.defaultdict(list)
    for n, t in sorted(product.items()):
        if n.startswith("sat_"):
            satellites[parent_of(t)].append(n)

    scope_rows = [{"concept": r["entity"], "kind": "transactional_entity", "source_table": r["entity"],
                   "area": r["subject_area"], "attribute_count": r["column_count"],
                   "source_file": r["source_file"], "line": r["line"], "description": r["description"]}
                  for r in entity_rows]
    hub_attribute_rows = []
    for hub in sorted(concept_hubs):
        concept = hub[len("hub_"):]
        before = len(hub_attribute_rows)
        for table_name in [hub] + satellites.get(hub, []):
            t = product[table_name]
            for ordinal, col in enumerate(t["columns"], 1):
                hub_attribute_rows.append({
                    "concept": concept, "source_table": table_name,
                    "structure": "hub" if table_name == hub else "satellite",
                    "ordinal": ordinal, "attribute": col["name"], "data_type": col["data_type"],
                    "nullable": "yes" if col["nullable"] else "no",
                    "technical": "yes" if col["name"] in _DV2_TECHNICAL or col["name"].endswith("_hk") else "no",
                    "source_file": t["file"], "line": col["line"], "comment": col["comment"],
                    "inline_comment": col["inline_comment"], "declared_name": col["declared_name"],
                })
        scope_rows.append({"concept": concept, "kind": "hub_concept", "source_table": hub,
                           "area": concept_hubs[hub]["file"].split("/")[1],
                           "attribute_count": sum(r["technical"] == "no" for r in hub_attribute_rows[before:]),
                           "source_file": concept_hubs[hub]["file"], "line": concept_hubs[hub]["line"],
                           "description": concept_hubs[hub]["comment"]})
    scope_rows.sort(key=lambda r: (r["kind"] != "transactional_entity", r["concept"]))

    # A hub may declare a foreign key to another hub (a leg names its parent order). The hash-key
    # column is left out as an attribute, so the declared constraint is the only record of it.
    hub_reference_rows = []
    for hub in sorted(concept_hubs):
        t = concept_hubs[hub]
        columns = {c["name"]: c for c in t["columns"]}
        for fk in t["foreign_keys"]:
            target = fk["target_table"]
            if target == hub or target not in all_hubs or fk["column"] not in columns:
                continue
            bare = target[len("hub_"):]
            kind = "hub_concept" if target in concept_hubs else "transactional_entity" if bare in canonical else "none"
            hub_reference_rows.append({
                "concept": hub[len("hub_"):], "source_table": hub, "column": fk["column"],
                "nullable": "yes" if columns[fk["column"]]["nullable"] else "no",
                "references_hub": target, "target_kind": kind, "target_concept": bare if kind != "none" else "",
                "constraint": fk["constraint"], "source_file": t["file"], "line": fk["line"],
            })

    # The hubs of the core Data Vault. A product link reaches an instrument, a venue or a party
    # through one of them, so the mapping needs the hub's key columns and what the DDL says they hold.
    core_hub_rows = []
    for hub, t in sorted(core_dv2.items()):
        if not hub.startswith("hub_") or not t["columns"]:
            continue
        business = [c for c in t["columns"][1:]
                    if not c["name"].endswith("_hk") and c["name"] not in _DV2_TECHNICAL | {"load_date"}]
        bare = hub[len("hub_"):]
        core_hub_rows.append({
            "hub": hub, "hash_key": t["columns"][0]["name"],
            "business_key_columns": " ".join(c["name"] for c in business),
            "business_key_comment": " | ".join(c["comment"] for c in business),
            "entity_of_the_same_name": bare if bare in canonical else "",
            "source_file": t["file"], "line": t["line"],
        })

    hub_link_rows, hub_link_reference_rows, hub_link_attribute_rows = [], [], []
    for n, t in sorted(product.items()):
        if not n.startswith("link_"):
            continue
        names = [c["name"] for c in t["columns"]]
        for col in t["columns"][1:]:
            matches = [h for h, key in hub_key.items() if col["name"] == key or col["name"].endswith("_" + key)]
            if not matches:
                continue
            hub = max(matches, key=lambda h: len(hub_key[h]))
            bare = hub[len("hub_"):]
            kind = "hub_concept" if hub in concept_hubs else "transactional_entity" if bare in canonical else "none"
            hub_link_reference_rows.append({
                "link": n, "column": col["name"], "references_hub": hub, "target_kind": kind,
                "target_concept": bare if kind != "none" else "", "source_file": t["file"], "line": col["line"],
            })
        for table_name in [n] + satellites.get(n, []):
            for ordinal, col in enumerate(product[table_name]["columns"], 1):
                hub_link_attribute_rows.append({
                    "link": n, "source_table": table_name, "structure": "link" if table_name == n else "satellite",
                    "ordinal": ordinal, "attribute": col["name"], "data_type": col["data_type"],
                    "nullable": "yes" if col["nullable"] else "no",
                    "technical": "yes" if col["name"] in _DV2_TECHNICAL or col["name"].endswith("_hk") else "no",
                    "source_file": product[table_name]["file"], "line": col["line"], "comment": col["comment"],
                })
        # Each hash-key column after the link's own names one hub: the hub with the longest key
        # that the column equals or ends with, so multileg_order_hk is not read as order_hk.
        referenced = set()
        for column in names[1:]:
            matches = [h for h, key in hub_key.items() if column == key or column.endswith("_" + key)]
            if matches:
                referenced.add(max(matches, key=lambda h: len(hub_key[h])))
        referenced = sorted(referenced)
        hub_link_rows.append({
            "link": n, "references_hubs": " ".join(referenced),
            "references_a_hub_concept": "yes" if any(h in concept_hubs for h in referenced) else "no",
            "satellites": " ".join(satellites.get(n, [])),
            "descriptive_columns": " ".join(c for c in names if c not in _DV2_TECHNICAL and not c.endswith("_hk")),
            "source_file": t["file"], "line": t["line"], "description": t["comment"],
        })

    # enumerations.csv: CHECK (col IN (...)) lists, wherever they are declared
    enum_sources = collections.defaultdict(set)
    for rel in files:
        for t in parsed[rel]:
            for column, values in t["checks"]:
                for value in values:
                    enum_sources[(t["name"], column, value)].add(rel)
    enumeration_rows = [{"table": tb, "column": col, "value": val, "source_files": " ".join(sorted(src))}
                        for (tb, col, val), src in sorted(enum_sources.items())]

    # --- reconciliation ---
    parity = {}
    for dialect in ("hive", "fabric_lakehouse", "fabric_warehouse"):
        other = by_dialect[dialect]
        parity[dialect] = {
            "missing_entities": sorted(set(canonical) - set(other)),
            "extra_entities": sorted(set(other) - set(canonical)),
            "entities_with_different_columns": sorted(
                n for n in set(canonical) & set(other) if column_names(canonical[n]) != column_names(other[n])),
        }
    split_diff = sorted(n for n in set(canonical) & set(split)
                        if [c["name"] for c in canonical[n]["columns"]] != [c["name"] for c in split[n]["columns"]])

    distinct = collections.defaultdict(set)
    for row in table_rows:
        distinct[(row["layer"], row["structure_type"])].add(row["table"])
    dv2_core = {t["name"]: structure_of(t["name"], rel)[0] for rel in files
                if rel.startswith("ddl/dv2/dv2_") and "fabric" not in rel for t in parsed[rel]}
    hubs_core = {n for n, k in dv2_core.items() if k == "hub"}
    hubs_all = distinct[("silver_dv2", "hub")]

    events = csv_rows(EVENTS)
    codes = [r["message_type"] for r in events]
    pins = json.loads(read(SPEC_PINS))
    cais = csv_rows(CAIS_ENUMS)
    readme = re.search(r"(?:about|has) (\d+) (?:transactional )?entities", read("README.md"))
    catalog_total = re.search(r"\*\*Total unique entities:\*\*\s*(\d+)", read(CATALOG))

    summary = {
        "scope": {
            "concepts": len(scope_rows),
            "transactional_entities": sum(r["kind"] == "transactional_entity" for r in scope_rows),
            "hub_concepts": sorted(r["concept"] for r in scope_rows if r["kind"] == "hub_concept"),
            "hub_concept_attributes": sum(r["technical"] == "no" for r in hub_attribute_rows),
            "hub_concept_references": len(hub_reference_rows),
            "core_hubs": len(core_hub_rows),
            "hub_concept_links": len(hub_link_rows),
            "links_referencing_a_hub_concept": sum(r["references_a_hub_concept"] == "yes" for r in hub_link_rows),
            "link_references": len(hub_link_reference_rows),
            "link_references_without_a_concept": sorted(
                f"{r['link']}.{r['column']} -> {r['references_hub']}" for r in hub_link_reference_rows
                if r["target_kind"] == "none"),
            "link_attributes": sum(r["technical"] == "no" for r in hub_link_attribute_rows),
            "satellites_without_a_parent": sorted(satellites.get("", [])),
            "concept_names_that_are_also_entities": sorted(
                {r["concept"] for r in scope_rows if r["kind"] == "hub_concept"} & set(canonical)),
        },
        "entities": {
            "in_canonical_delta_ddl": len(canonical),
            "per_dialect": {d: len(t) for d, t in by_dialect.items()},
            "in_split_files": len(split),
            "in_entity_catalog": len(catalog),
            "entity_catalog_stated_total": int(catalog_total.group(1)) if catalog_total else None,
            "readme_stated_total": int(readme.group(1)) if readme else None,
            "in_ddl_not_in_catalog": sorted(set(canonical) - set(catalog)),
            "in_catalog_not_in_ddl": sorted(set(catalog) - set(canonical)),
            "by_subject_area": dict(sorted(collections.Counter(r["subject_area"] for r in entity_rows).items())),
            "split_files_with_different_columns": split_diff,
        },
        "attributes": {
            "total": len(attribute_rows),
            "audit_columns": sum(r["audit_column"] == "yes" for r in attribute_rows),
            "not_nullable": sum(r["nullable"] == "no" for r in attribute_rows),
            "without_comment": sum(not r["comment"] for r in attribute_rows),
            "data_types": dict(sorted(collections.Counter(
                re.sub(r"\(.*", "", r["data_type"]).upper() for r in attribute_rows).items())),
        },
        "primary_keys": {
            "status": dict(sorted(collections.Counter(r["primary_key_status"] for r in entity_rows).items())),
            "differ": sorted(r["entity"] for r in entity_rows if r["primary_key_status"] == "differ"),
            "none_stated": sorted(r["entity"] for r in entity_rows if r["primary_key_status"] == "none_stated"),
            "catalog_rows_missing_cells": sorted(n for n, c in catalog.items() if not c["complete_row"]),
            "catalog_keys_naming_missing_attributes": sorted(
                f"{n}.{k}" for n, c in catalog.items() if n in canonical
                for k in c["primary_key"] if k not in column_names(canonical[n])),
        },
        "relationships": {
            "total": len(relationship_rows),
            "by_evidence": dict(sorted(collections.Counter(r["evidence"] for r in relationship_rows).items())),
            "relationship_matrix_rows": len(matrix),
            "unresolved": [f'{r["source_entity"]}.{r["source_attribute"]} -> {r["target_entity"]}.{r["target_attribute"]}'
                           f' ({r["evidence"]}; source {r["source_resolves"]}, target {r["target_resolves"]})'
                           for r in relationship_rows if (r["source_resolves"], r["target_resolves"]) != ("yes", "yes")],
            "constraint_comments_without_an_owner": sorted(orphan_constraints),
        },
        "enumerations": {
            "check_constrained_columns": len({(r["table"], r["column"]) for r in enumeration_rows}),
            "check_values": len(enumeration_rows),
            "check_constrained_columns_on_transactional_entities": len(
                {(r["table"], r["column"]) for r in enumeration_rows if r["table"] in canonical}),
            "reference_entities": sorted(n for n in canonical if n.startswith("ref_")),
        },
        "dialect_parity": parity,
        "tables": {
            "create_table_statements": len(table_rows),
            "distinct_tables": len({r["table"] for r in table_rows}),
            "distinct_by_layer_and_type": {f"{layer}/{kind}": len(names) for (layer, kind), names in sorted(distinct.items())},
        },
        "data_vault": {
            "core_files_by_type": dict(sorted(collections.Counter(dv2_core.values()).items())),
            "hubs_outside_the_core_files": sorted(hubs_all - hubs_core),
            "tables_named_position_in_silver_or_gold": sorted(
                r["table"] for r in table_rows if "position" in r["table"] and r["layer"] != "transactional"),
            "transactional_position_entities": sorted(n for n in canonical if "position" in n),
        },
        "primary_sources": {
            "cat_event_types": {"file": EVENTS, "sha256": sha256(EVENTS), "rows": len(events),
                                "distinct_codes": len(set(codes)),
                                "retired": sum(1 for r in events if (r.get("retired_from") or "").strip()),
                                "active": sum(1 for r in events if not (r.get("retired_from") or "").strip()),
                                "pinned_expected_count": pins["cat_im_spec"]["expected_event_count"],
                                "pinned_spec_version": pins["cat_im_spec"]["version"],
                                "codes_not_upper_case": sorted(c for c in codes if c != c.upper()),
                                "by_category": dict(sorted(collections.Counter(r["category"] for r in events).items()))},
            "cais_enumerations": {"file": CAIS_ENUMS, "sha256": sha256(CAIS_ENUMS), "rows": len(cais),
                                  "pinned_spec_version": pins["cais_spec"]["version"],
                                  "by_field": dict(sorted(collections.Counter(r["enum_field"] for r in cais).items()))},
            "cat_field_mapping_rows": len(csv_rows(FIELD_MAPPING)),
        },
    }
    return {
        "tables.csv": table_rows, "entities.csv": entity_rows, "attributes.csv": attribute_rows,
        "relationships.csv": relationship_rows, "enumerations.csv": enumeration_rows,
        "scope.csv": scope_rows, "hub_concept_attributes.csv": hub_attribute_rows,
        "hub_concept_references.csv": hub_reference_rows, "core_hubs.csv": core_hub_rows,
        "hub_concept_links.csv": hub_link_rows, "hub_link_references.csv": hub_link_reference_rows,
        "hub_link_attributes.csv": hub_link_attribute_rows,
    }, summary


# --- output --------------------------------------------------------------------

def to_csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def bullets(items, empty="none"):
    return "\n".join(f"- `{i}`" for i in items) if items else f"- {empty}"


def report(s):
    e, a, pk, r, en, dv, ps = (s[k] for k in ("entities", "attributes", "primary_keys", "relationships",
                                               "enumerations", "data_vault", "primary_sources"))
    ev, ca = ps["cat_event_types"], ps["cais_enumerations"]
    lines = [
        "# P0 Extract report",
        "",
        "Generated by `scripts/extract_model.py` from the repository's source files. Do not edit by hand;",
        "re-run the script. Every number below is counted from a source file by the script.",
        "",
        "## Discrepancies between sources",
        "",
        "Each row is a place where two source files disagree, or where a source points at something that",
        "does not exist. The sections below list the items. None is resolved here: the DDL is treated as",
        "the model, and the other files as statements about it.",
        "",
        "| Check | Count |",
        "|---|---:|",
        f"| Entities: README total minus DDL count | {'not stated' if e['readme_stated_total'] is None else e['readme_stated_total'] - e['in_canonical_delta_ddl']} |",
        f"| Entities in the DDL that the entity catalog does not list | {len(e['in_ddl_not_in_catalog'])} |",
        f"| Entities the entity catalog lists that are not in the DDL | {len(e['in_catalog_not_in_ddl'])} |",
        f"| Entities whose columns differ between dialects | {sum(len(p['entities_with_different_columns']) + len(p['missing_entities']) + len(p['extra_entities']) for p in s['dialect_parity'].values())} |",
        f"| Entities whose split file differs from the canonical file | {len(e['split_files_with_different_columns'])} |",
        f"| Entities with no primary key stated anywhere | {len(pk['none_stated'])} |",
        f"| Entities whose key differs between column comments and catalog | {len(pk['differ'])} |",
        f"| Catalog keys naming an attribute the entity does not have | {len(pk['catalog_keys_naming_missing_attributes'])} |",
        f"| Stated foreign keys that do not resolve | {len(r['unresolved'])} |",
        f"| CAT event codes: CSV rows minus pinned expected count | {ps['cat_event_types']['rows'] - ps['cat_event_types']['pinned_expected_count']} |",
        f"| Silver or Gold tables named for Position | {len(dv['tables_named_position_in_silver_or_gold'])} |",
        "",
        "## Scope",
        "",
        f"The ontology models **{s['scope']['concepts']} concepts**: the {s['scope']['transactional_entities']} transactional entities, and",
        f"{len(s['scope']['hub_concepts'])} business concepts that have a Data Vault hub but no transactional entity. `scope.csv` lists them.",
        "",
        "Concepts taken from hubs:", bullets(s["scope"]["hub_concepts"]), "",
        f"Their hubs and satellites carry {s['scope']['hub_concept_attributes']} business attributes (load metadata and hash keys",
        f"excluded). The same files define {s['scope']['hub_concept_links']} links; {s['scope']['links_referencing_a_hub_concept']} of them reference at least one of these concepts.",
        f"Foreign keys a hub declares to another hub (`hub_concept_references.csv`): {s['scope']['hub_concept_references']}.",
        "",
        f"The links name a hub in {s['scope']['link_references']} of their key columns, and the links and their satellites carry",
        f"{s['scope']['link_attributes']} business attributes of their own.",
        "",
        "Link key columns that name a hub with no concept or entity in scope:",
        bullets(s["scope"]["link_references_without_a_concept"]), "",
        "Satellites whose first column matches no hub or link:", bullets(s["scope"]["satellites_without_a_parent"]), "",
        "Hub concepts whose name is also a transactional entity:",
        bullets(s["scope"]["concept_names_that_are_also_entities"]), "",
        "## 1. Entities",
        "",
        f"The transactional model has **{e['in_canonical_delta_ddl']} entities**, counted as `CREATE TABLE` statements in",
        f"`{CANONICAL}`.",
        "",
        "| Where | Count |",
        "|---|---:|",
    ]
    lines += [f"| `{DIALECT_FILES[d]}` | {n} |" for d, n in e["per_dialect"].items()]
    lines += [
        f"| `{SPLIT_DIR}/NN_*.sql` (split by subject area) | {e['in_split_files']} |",
        f"| `{CATALOG}`, entities listed | {e['in_entity_catalog']} |",
        f"| `{CATALOG}`, stated total | {e['entity_catalog_stated_total']} |",
        f"| `README.md`, stated total | {'not stated' if e['readme_stated_total'] is None else e['readme_stated_total']} |",
        "",
        "In the DDL but not in the entity catalog:", bullets(e["in_ddl_not_in_catalog"]), "",
        "In the entity catalog but not in the DDL:", bullets(e["in_catalog_not_in_ddl"]), "",
        "Split files whose column list differs from the canonical file:",
        bullets(e["split_files_with_different_columns"]), "",
        "| Subject area (`subject_area` table property) | Entities |", "|---|---:|",
    ]
    lines += [f"| {k or '(not set)'} | {v} |" for k, v in e["by_subject_area"].items()]
    lines += ["", "### The same entities in the other dialects", "",
              "| Dialect | Missing entities | Extra entities | Entities with a different column set |", "|---|---:|---:|---:|"]
    lines += [f"| {d} | {len(p['missing_entities'])} | {len(p['extra_entities'])} | {len(p['entities_with_different_columns'])} |"
              for d, p in s["dialect_parity"].items()]
    for d, p in s["dialect_parity"].items():
        if p["entities_with_different_columns"]:
            lines += ["", f"Different column set in {d}:", bullets(p["entities_with_different_columns"])]
    lines += [
        "", "## 2. Attributes", "",
        f"**{a['total']} attributes** across the {e['in_canonical_delta_ddl']} entities; {a['audit_columns']} are audit columns",
        f"(name starts with `_`), {a['not_nullable']} are `NOT NULL`, and {a['without_comment']} have no comment.",
        "", "| Data type | Attributes |", "|---|---:|",
    ]
    lines += [f"| {k} | {v} |" for k, v in a["data_types"].items()]
    lines += [
        "", "## 3. Primary keys", "",
        "The DDL declares no `PRIMARY KEY` constraints. A key is stated in a column comment, in the entity",
        "catalog, or both.", "", "| Status | Entities |", "|---|---:|",
    ]
    lines += [f"| {k} | {v} |" for k, v in pk["status"].items()]
    lines += ["", "Column comments and catalog name different keys:", bullets(pk["differ"]), "",
              "No key stated anywhere:", bullets(pk["none_stated"]), "",
              "Catalog rows with a missing cell (their key column cannot be read):",
              bullets(pk["catalog_rows_missing_cells"]), "",
              "Catalog keys that name an attribute the entity does not have:",
              bullets(pk["catalog_keys_naming_missing_attributes"])]
    lines += [
        "", "## 4. Relationships", "",
        f"**{r['total']} distinct foreign keys** are stated. The DDL declares none as an enforced constraint.",
        f"`{MATRIX}` has {r['relationship_matrix_rows']} rows.",
        "", "| Stated in | Foreign keys |", "|---|---:|",
    ]
    lines += [f"| {k} | {v} |" for k, v in r["by_evidence"].items()]
    lines += ["", "Stated foreign keys that point at an entity or attribute that does not exist:",
              bullets(r["unresolved"]), "",
              "Commented-out `CONSTRAINT` lines whose column is not in the table above them:",
              bullets(r["constraint_comments_without_an_owner"])]
    lines += [
        "", "## 5. Enumerations", "",
        f"`CHECK (column IN (...))` constraints enforce {en['check_values']} values on {en['check_constrained_columns']} columns",
        f"across all DDL files; {en['check_constrained_columns_on_transactional_entities']} of those columns are on transactional entities.",
        "Most enumerations of the transactional model are held in its reference entities, whose rows are",
        "loaded by `ref-data-pipelines/` and are not part of the DDL:", bullets(en["reference_entities"]),
        "", "### Primary sources", "",
        f"- `{ev['file']}`: {ev['rows']} rows, {ev['distinct_codes']} distinct event codes; `{SPEC_PINS}` expects",
        f"  {ev['pinned_expected_count']} for CAT IM v{ev['pinned_spec_version']}. Codes not in upper case: {len(ev['codes_not_upper_case'])}.",
        f"- `{ca['file']}`: {ca['rows']} rows over {len(ca['by_field'])} enumerated fields (CAIS v{ca['pinned_spec_version']}).",
        f"- `{FIELD_MAPPING}`: {ps['cat_field_mapping_rows']} rows.",
        "", "## 6. Silver and Gold structures", "",
        f"{s['tables']['create_table_statements']} `CREATE TABLE` statements define {s['tables']['distinct_tables']} distinct tables across all dialects.",
        "", "| Layer / structure | Distinct tables |", "|---|---:|",
    ]
    lines += [f"| {k} | {v} |" for k, v in s["tables"]["distinct_by_layer_and_type"].items()]
    lines += [
        "", "Hubs defined outside `ddl/dv2/` (business concepts that have no transactional entity):",
        bullets(dv["hubs_outside_the_core_files"]), "",
        "Position check (Position must not be in Silver):", "",
        f"- Transactional entities: {', '.join('`' + n + '`' for n in dv['transactional_position_entities']) or 'none'}",
        f"- Silver or Gold tables with `position` in the name: {', '.join('`' + n + '`' for n in dv['tables_named_position_in_silver_or_gold']) or 'none'}",
        "",
    ]
    return "\n".join(lines)


def render():
    files, summary = extract()
    out = {name: to_csv(rows) for name, rows in files.items()}
    out["summary.json"] = json.dumps(summary, indent=2, sort_keys=False) + "\n"
    out["P0_EXTRACT_REPORT.md"] = report(summary)
    return out, summary


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="Fail if the committed extract is stale; write nothing.")
    args = ap.parse_args(argv)
    rendered, summary = render()
    target = os.path.join(REPO, OUT_DIR)
    if args.check:
        stale = []
        for name, content in rendered.items():
            path = os.path.join(target, name)
            if not os.path.exists(path) or open(path, encoding="utf-8").read() != content:
                stale.append(name)
        if stale:
            print("[extract][FAIL] stale or missing under ontology/extract/: " + ", ".join(sorted(stale))
                  + ". Run python3 scripts/extract_model.py and commit the result.", file=sys.stderr)
            return 1
        print("[extract] ontology/extract/ is up to date.", file=sys.stderr)
        return 0
    os.makedirs(target, exist_ok=True)
    for name, content in rendered.items():
        with open(os.path.join(target, name), "w", encoding="utf-8", newline="") as fh:
            fh.write(content)
    e = summary["entities"]
    print(f"[extract] {e['in_canonical_delta_ddl']} entities, {summary['attributes']['total']} attributes, "
          f"{summary['relationships']['total']} relationships, {summary['enumerations']['check_values']} CHECK values "
          f"-> {OUT_DIR}/", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
