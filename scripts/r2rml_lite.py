#!/usr/bin/env python3
"""A small R2RML evaluator, for testing the mapping that build_mappings.py writes.

It is not an R2RML processor. It runs the subset of R2RML that the generator
emits, over tables held in memory, so that the tests can turn rows into
triples and compare them with what the ontology and the shapes expect:

  rr:logicalTable   rr:tableName, or the one rr:sqlQuery form the generator writes for an
                    array column: SELECT key, explode(col) AS col FROM table
  rr:subjectMap     rr:template, rr:class
  rr:objectMap      rr:column (with rr:datatype), rr:template with rr:termType rr:IRI,
                    rr:parentTriplesMap with one rr:joinCondition

As R2RML requires, a NULL in a column that a term needs produces no triple, and
a value put into an IRI template is percent-encoded.

    graph = evaluate(mapping_graph, {"party": [{"party_id": "p1", ...}]}, "https://example.org/data/")
"""
import re
from urllib.parse import quote

import rdflib
from rdflib import RDF, Literal, URIRef

RR = rdflib.Namespace("http://www.w3.org/ns/r2rml#")
_EXPLODE = re.compile(r"SELECT (\w+), explode\((\w+)\) AS (\w+) FROM (\w+)")
_PLACEHOLDER = re.compile(r"\{(\w+)\}")


def iri_safe(value):
    """The value as it may appear inside an IRI: everything but unreserved characters is percent-encoded."""
    return quote(str(value), safe="-._~")


def expand(template, row):
    """The template with each {column} replaced by the row's value, or None if a value is NULL."""
    values = [row.get(c) for c in _PLACEHOLDER.findall(template)]
    if any(v is None for v in values):
        return None
    return _PLACEHOLDER.sub(lambda m: iri_safe(row[m.group(1)]), template)


def logical_rows(g, triples_map, tables):
    table = g.value(triples_map, RR.logicalTable)
    name, query = g.value(table, RR.tableName), g.value(table, RR.sqlQuery)
    if name is not None:
        return tables.get(str(name), [])
    m = _EXPLODE.fullmatch(str(query))
    if m is None or m.group(2) != m.group(3):
        raise ValueError(f"{triples_map}: a query this evaluator does not run: {query}")
    key, column, _, source = m.groups()
    return [{key: row.get(key), column: element} for row in tables.get(source, []) for element in (row.get(column) or [])]


def subject_of(g, triples_map, row, base):
    path = expand(str(g.value(g.value(triples_map, RR.subjectMap), RR.template)), row)
    return None if path is None else URIRef(base + path)


def evaluate(g, tables, base):
    """The triples the mapping `g` produces from `tables` ({table name: [row dict]}), under the base IRI."""
    out = rdflib.Graph()
    for triples_map in sorted(g.subjects(RDF.type, RR.TriplesMap)):
        rows = logical_rows(g, triples_map, tables)
        subject_map = g.value(triples_map, RR.subjectMap)
        for row in rows:
            subject = subject_of(g, triples_map, row, base)
            if subject is None:
                continue
            for cls in g.objects(subject_map, RR["class"]):
                out.add((subject, RDF.type, cls))
            for pom in g.objects(triples_map, RR.predicateObjectMap):
                predicate, object_map = g.value(pom, RR.predicate), g.value(pom, RR.objectMap)
                column, template = g.value(object_map, RR.column), g.value(object_map, RR.template)
                parent = g.value(object_map, RR.parentTriplesMap)
                if column is not None:
                    value = row.get(str(column))
                    if value is not None:
                        out.add((subject, predicate, Literal(value, datatype=g.value(object_map, RR.datatype))))
                elif template is not None:
                    path = expand(str(template), row)
                    if path is not None:
                        out.add((subject, predicate, URIRef(base + path)))
                elif parent is not None:
                    join = g.value(object_map, RR.joinCondition)
                    child, parent_column = str(g.value(join, RR.child)), str(g.value(join, RR.parent))
                    if row.get(child) is None:
                        continue
                    for other in logical_rows(g, parent, tables):
                        if other.get(parent_column) == row[child]:
                            target = subject_of(g, parent, other, base)
                            if target is not None:
                                out.add((subject, predicate, target))
                else:
                    raise ValueError(f"{triples_map}: an object map this evaluator does not run")
    return out
