"""
Tests for scripts/build_ontology.py (the P3 ontology generator).

They read the generated core module back with rdflib and check it against
the P0 extract, the P1 alignment and the P2 schemes, rule by rule: what
becomes a class, which parents it gets, what each column becomes, which
ranges are asserted, and what is deliberately left out.

Run: python3 scripts/test_build_ontology.py
"""
import collections
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import build_ontology as bo  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
SKOS = "http://www.w3.org/2004/02/skos/core#"
XSD = "http://www.w3.org/2001/XMLSchema#"
_cache = {}


def _graph():
    if "g" not in _cache:
        import rdflib
        g = rdflib.Graph()
        g.parse(REPO / bo.TTL, format="turtle")
        _cache["g"] = g
    return _cache["g"]


def _rows(rel):
    return list(csv.DictReader(open(REPO / rel, encoding="utf-8", newline="")))


def _u(iri):
    from rdflib import URIRef
    return URIRef(iri)


def _cat(local):
    return _u(bo.BASE + local)


def test_committed_ontology_is_current():
    problems, rendered, _ = bo.render()
    assert problems == [], problems
    for rel, content in rendered.items():
        path = REPO / rel
        assert path.exists(), f"{rel} is missing; run python3 scripts/build_ontology.py"
        assert path.read_text(encoding="utf-8") == content, f"{rel} is stale; run python3 scripts/build_ontology.py"


def test_naming_is_mechanical():
    assert bo.pascal("legal_entity") == "LegalEntity" and bo.pascal("ref_cat_event_type") == "RefCatEventType"
    assert bo.camel("entity_name") == "entityName" and bo.camel("addr_line_1") == "addrLine1" and bo.camel("lei") == "lei"
    assert bo.sql_base("DECIMAL(38, 18)") == "DECIMAL" and bo.sql_base("ARRAY<STRING>") == "ARRAY"
    # Nothing is renamed: the subtype table keeps its DDL name.
    from rdflib import OWL, RDF
    assert (_cat("EquityAttributes"), RDF.type, OWL.Class) in _graph()


def test_one_class_per_concept_in_scope_and_per_link():
    from rdflib import OWL, RDF, RDFS
    g = _graph()
    names = [s["concept"] for s in _rows(bo.SCOPE)] + [link["link"] for link in _rows(bo.HUB_LINKS)]
    cat_classes = {str(c) for c in g.subjects(RDF.type, OWL.Class) if str(c).startswith(bo.BASE)}
    assert cat_classes == {bo.BASE + bo.pascal(n) for n in names}
    for n in names:
        node = _cat(bo.pascal(n))
        assert len(list(g.objects(node, RDFS.label))) == 1, n
        assert len(list(g.objects(node, _u("http://purl.org/dc/terms/source")))) == 1, n


def test_links_are_relationship_classes_with_their_own_columns():
    from rdflib import OWL, RDF, RDFS
    g = _graph()
    for r in _rows(bo.HUB_LINK_REFERENCES):
        node = _u(f"{bo.BASE}{bo.pascal(r['link'])}.{bo.camel(r['column'])}")
        assert (node, RDF.type, OWL.ObjectProperty) in g, r
        assert list(g.objects(node, RDFS.domain)) == [_cat(bo.pascal(r["link"]))], r
        assert list(g.objects(node, RDFS.range)) == [_cat(bo.pascal(r["target_concept"]))], r
    # A link from an order to itself keeps both ends apart: parent and child.
    child = bo.BASE + "LinkOptionChildOrder."
    assert (_u(child + "parentOptionOrderHk"), RDFS.range, _cat("OptionOrder")) in g
    assert (_u(child + "childOptionOrderHk"), RDFS.range, _cat("OptionOrder")) in g
    for h in _rows(bo.HUB_LINK_ATTRIBUTES):
        node = _u(f"{bo.BASE}{bo.pascal(h['link'])}.{bo.camel(h['attribute'])}")
        if h["technical"] == "yes":
            assert (node, RDF.type, OWL.DatatypeProperty) not in g, h["attribute"]
        else:
            assert (node, RDF.type, OWL.DatatypeProperty) in g, h["attribute"]
    # The CAIS customer link carries the customer's role, which a plain relationship could not hold.
    assert (_u(bo.BASE + "LinkCaisFdidCustomer.customerRole"), RDF.type, OWL.DatatypeProperty) in g


def test_a_name_override_replaces_the_mechanical_name():
    real = bo.read_csv

    def fake(rel):
        if rel == bo.NAME_OVERRIDES:
            return [{"ddl_name": "equity_attributes", "class_name": "Equity", "reason": "owner decision"}]
        return real(rel)
    bo.read_csv = fake
    try:
        problems, classes, properties, _, _, _ = bo.build()
        assert problems == [], problems
        assert bo.BASE + "Equity" in {c["iri"] for c in classes}
        assert bo.BASE + "EquityAttributes" not in {c["iri"] for c in classes}
        assert any(p["iri"].startswith(bo.BASE + "Equity.") for p in properties)
        bo.read_csv = lambda rel: ([{"ddl_name": "no_such_table", "class_name": "X", "reason": "r"}]
                                   if rel == bo.NAME_OVERRIDES else real(rel))
        assert any("no_such_table is not a concept or link" in p for p in bo.build()[0])
    finally:
        bo.read_csv = real
        bo.build()      # restore the names the committed files use
    assert _rows(bo.NAME_OVERRIDES) == [], "no override is in force; the committed names are mechanical"


def test_second_pass_matches_are_annotations_on_the_class():
    g = _graph()
    expected = {}
    for a in _rows(bo.STANDARDS):
        prop = bo.STANDARD_MATCH.get((a["standard"], a["match"]))
        if prop:
            expected.setdefault((a["concept"], prop), set()).add(a["target_qualified_name"])
    assert expected, "the second pass has matches"
    for prop in bo.STANDARD_MATCH.values():
        found = {}
        for subject, value in g.subject_objects(_cat(prop)):
            found.setdefault(str(subject), set()).add(str(value))
        want = {bo.BASE + bo.class_name(c): v for (c, q), v in expected.items() if q == prop}
        assert found == want, prop
    # A related match is a pointer for the reader, not an alignment: it is not written to the ontology.
    related = next(a for a in _rows(bo.STANDARDS) if a["match"] == "related")
    node = _cat(bo.class_name(related["concept"]))
    values = {str(v) for prop in bo.STANDARD_MATCH.values() for v in g.objects(node, _cat(prop))}
    assert related["target_qualified_name"] not in values
    assert str(next(g.objects(_cat("Party"), _cat("cdmCloseMatch")))) == "cdm.base.staticdata.party.Party"
    assert str(next(g.objects(_cat("Party"), _cat("iso20022CloseMatch")))) == "Party"


def test_parents_follow_the_p1_alignment():
    from rdflib import OWL, RDF, RDFS
    g = _graph()
    close = _cat("closeMatchClass")
    for a in _rows(bo.ALIGNMENT):
        node = _cat(bo.pascal(a["concept"]))
        external = {str(p) for p in g.objects(node, RDFS.subClassOf) if not str(p).startswith(bo.BASE)}
        if a["match"] == "subclass":
            assert external == {a["target_iri"]}, a["concept"]
            assert (_u(a["target_iri"]), RDF.type, OWL.Class) in g, "an external parent must be declared"
            assert list(g.objects(node, close)) == [], a["concept"]
        elif a["match"] == "close":
            assert external == set(), f"{a['concept']}: a close match must not become a parent"
            assert [str(o) for o in g.objects(node, close)] == [a["target_iri"]], a["concept"]
        else:
            assert external == set() and list(g.objects(node, close)) == [], a["concept"]


def test_external_ontologies_are_named_but_not_imported():
    from rdflib import OWL
    g = _graph()
    assert [str(o) for o in g.objects(_u(bo.BASE), OWL.imports)] == [bo.TAXONOMY]
    assert not any("edmcouncil" in str(o) or "omg.org" in str(o) for o in g.objects(None, OWL.imports))


def test_every_business_column_becomes_exactly_one_thing():
    from rdflib import OWL, RDF, RDFS
    g = _graph()
    relationships = _rows(bo.RELATIONSHIPS)
    stated = {(r["source_entity"], r["source_attribute"]): r for r in relationships
              if ("column_comment" in r["evidence"] or "constraint_comment" in r["evidence"])
              and (r["source_resolves"], r["target_resolves"]) == ("yes", "yes")}
    counts = collections.Counter()
    for a in _rows(bo.ATTRIBUTES):
        node = _u(f"{bo.BASE}{bo.pascal(a['entity'])}.{bo.camel(a['attribute'])}")
        types = set(g.objects(node, RDF.type))
        key = (a["entity"], a["attribute"])
        if a["audit_column"] == "yes":
            assert not types, f"{key}: audit columns are left out"
            counts["audit"] += 1
        elif key in stated and stated[key]["cardinality"] == "1:1":
            assert not types, f"{key}: a subtype link is a subclass axiom, not a property"
            target = _cat(bo.pascal(stated[key]["target_entity"]))
            assert (_cat(bo.pascal(a["entity"])), RDFS.subClassOf, target) in g, key
            counts["subtype"] += 1
        elif key in stated:
            assert types == {OWL.ObjectProperty}, key
            assert list(g.objects(node, RDFS.range)) == [_cat(bo.pascal(stated[key]["target_entity"]))], key
            counts["object"] += 1
        else:
            assert types == {OWL.DatatypeProperty}, key
            counts["datatype"] += 1
        if types:
            assert list(g.objects(node, RDFS.domain)) == [_cat(bo.pascal(a["entity"]))], key
    # Every object property is a stated foreign key of an entity, a link's reference to a hub,
    # or a foreign key one hub declares to another.
    link_references = len(_rows(bo.HUB_LINK_REFERENCES))
    hub_references = len(_rows(bo.HUB_REFERENCES))
    assert counts["object"] + link_references + hub_references == len(set(g.subjects(RDF.type, OWL.ObjectProperty))), counts
    assert sum(counts.values()) == len(_rows(bo.ATTRIBUTES)), counts


def test_ranges_are_asserted_only_where_owl_has_the_datatype():
    from rdflib import RDFS
    g = _graph()
    expected = {"STRING": "string", "TIMESTAMP": "dateTime", "DECIMAL": "decimal", "INT": "integer",
                "BIGINT": "integer", "BOOLEAN": "boolean"}
    seen = collections.Counter()
    for p in _rows("ontology/core/properties.csv"):
        if p["kind"] != "datatype":
            continue
        base = bo.sql_base(p["sql_type"])
        ranges = [str(o) for o in g.objects(_u(p["iri"]), RDFS.range)]
        assert [str(o) for o in g.objects(_u(p["iri"]), _cat("sqlType"))] == [p["sql_type"]], p["property"]
        if base in expected:
            assert ranges == [XSD + expected[base]], p["property"]
        else:
            assert ranges == [], f"{p['property']}: {base} has no OWL 2 datatype"
        seen[base] += 1
    assert seen["DATE"] > 0 and XSD + "date" not in {str(o) for o in g.objects(None, RDFS.range)}


def test_shared_parents_take_only_columns_with_the_identical_comment():
    from rdflib import RDFS
    g = _graph()
    comments = {(a["entity"], a["attribute"]): a["comment"].strip() for a in _rows(bo.ATTRIBUTES)}
    attached = collections.Counter()
    for p in _rows("ontology/core/properties.csv"):
        if not p["shared_parent"]:
            continue
        parent = _cat(p["shared_parent"])
        assert (_u(p["iri"]), RDFS.subPropertyOf, parent) in g, p["property"]
        definition = str(next(g.objects(parent, _u(SKOS + "definition"))))
        column = next(a for a in bo.SHARED_NAMES if bo.camel(a) == p["shared_parent"])
        entity = next(e for (e, c) in comments if c == column and bo.pascal(e) == p["domain"])
        assert comments[(entity, column)] == definition, p["property"]
        attached[p["shared_parent"]] += 1
    assert set(attached) == {bo.camel(n) for n in bo.SHARED_NAMES}, attached
    # An effective_date that means something else is not attached to the SCD2 one.
    odd = [e for (e, c), text in comments.items() if c == "effective_date" and text != "SCD2 effective date"]
    assert odd, "expected at least one effective_date column with its own meaning"
    for entity in odd:
        node = _u(f"{bo.BASE}{bo.pascal(entity)}.effectiveDate")
        assert list(g.objects(node, RDFS.subPropertyOf)) == [], entity


def test_code_lists_are_named_only_with_recorded_evidence():
    import rdflib
    g = _graph()
    taxonomy = rdflib.Graph()
    taxonomy.parse(REPO / "ontology" / "ontology" / "cat-taxonomy.ttl", format="turtle")
    schemes = {s["reference_entity"]: s["iri"] for s in _rows(bo.SCHEMES) if s["reference_entity"]}
    coded = {r["property"]: r for r in _rows("ontology/core/code_columns.csv")}
    assert {r["evidence"] for r in coded.values()} == {"foreign_key", "check_constraint", "column_comment", "reference_comment"}
    for p in _rows("ontology/core/properties.csv"):
        listed = [str(o) for o in g.objects(_u(p["iri"]), _cat("codeList"))]
        if p["property"] in coded:
            row = coded[p["property"]]
            assert listed == [row["code_list"]], p["property"]
            assert (_u(listed[0]), rdflib.RDF.type, _u(SKOS + "ConceptScheme")) in taxonomy, p["property"]
            assert row["note"].startswith("[VERIFIED]"), p["property"]
            if row["evidence"] == "foreign_key":
                entity = next(e for e in schemes if bo.pascal(e) == p["range"])
                assert listed == [schemes[entity]], p["property"]
            if row["evidence"] in ("column_comment", "reference_comment"):
                assert "[INFERRED]" in row["note"], "a link read from a comment is a judgement and must say so"
        else:
            assert listed == [], f"{p['property']}: a code list with no recorded evidence"
    # Every reference entity's class names its scheme too.
    for entity, iri in schemes.items():
        assert [str(o) for o in g.objects(_cat(bo.pascal(entity)), _cat("codeList"))] == [iri], entity


def test_check_constrained_columns_name_the_values_they_allow():
    g = _graph()
    check = {(c["table"], c["column"]): c for c in _rows(bo.CHECK_COLUMNS)}
    found = 0
    for rows, owner in ((_rows(bo.HUB_ATTRIBUTES), "concept"), (_rows(bo.HUB_LINK_ATTRIBUTES), "link")):
        for h in rows:
            c = check.get((h["source_table"], h["attribute"]))
            if c is None or h["technical"] == "yes":
                continue
            node = _u(f"{bo.BASE}{bo.pascal(h[owner])}.{bo.camel(h['attribute'])}")
            assert [str(o) for o in g.objects(node, _cat("codeList"))] == [c["scheme_iri"]], h
            assert c["collection_iri"] in [str(o) for o in g.objects(node, _cat("allowedValues"))], h
            found += 1
    assert found >= 12, found


def test_hand_written_code_links_must_quote_the_ddl():
    real = bo.read_csv

    def problems_with(change):
        bo.read_csv = lambda rel: change(real(rel)) if rel == bo.CODE_LINKS else real(rel)
        try:
            return bo.build()[0]
        finally:
            bo.read_csv = real

    first = lambda rows, **kw: [dict(rows[0], **kw)] + rows[1:]  # noqa: E731
    assert any("the quote is not in the DDL comment" in p for p in problems_with(lambda r: first(r, quote="words the DDL never says")))
    assert any("is not a concept scheme" in p for p in problems_with(lambda r: first(r, scheme="made_up")))
    assert any("not a business column of the model" in p for p in problems_with(lambda r: first(r, attribute="no_such_column")))
    # A column whose comment names a standard cannot be skipped silently.
    assert any("has no decision for it" in p for p in problems_with(lambda r: [x for x in r if x["decision"] != "no_link"]))


def test_hub_concepts_get_business_attributes_only():
    from rdflib import OWL, RDF
    g = _graph()
    for h in _rows(bo.HUB_ATTRIBUTES):
        node = _u(f"{bo.BASE}{bo.pascal(h['concept'])}.{bo.camel(h['attribute'])}")
        if h["technical"] == "yes":
            assert (node, RDF.type, OWL.DatatypeProperty) not in g, f"{h['attribute']}: load metadata is left out"
        else:
            assert (node, RDF.type, OWL.DatatypeProperty) in g, h["attribute"]


def test_reference_table_comments_name_only_columns_that_exist():
    # Each reference table's comment says which columns it enforces. Ten of those statements once
    # named a column the model does not have; a new one must not slip in.
    left_out = bo.build()[5]
    assert left_out["dangling_reference_statements"] == [], left_out["dangling_reference_statements"]
    entities = {e["entity"]: e["description"] for e in _rows(bo.ENTITIES)}
    assert "enforces order_event.order_type" in entities["ref_order_type"]
    assert "requested_order_type" not in entities["ref_order_type"]


def test_a_foreign_key_one_hub_declares_to_another_is_an_object_property():
    from rdflib import OWL, RDF, RDFS
    g = _graph()
    references = _rows(bo.HUB_REFERENCES)
    assert references, "hub_multileg_leg declares a foreign key to hub_multileg_order"
    for r in references:
        node = _u(f"{bo.BASE}{bo.pascal(r['concept'])}.{bo.camel(r['column'])}")
        assert set(g.objects(node, RDF.type)) == {OWL.ObjectProperty}, r
        assert list(g.objects(node, RDFS.domain)) == [_cat(bo.pascal(r["concept"]))], r
        assert list(g.objects(node, RDFS.range)) == [_cat(bo.pascal(r["target_concept"]))], r
    leg_order = _u(bo.BASE + "MultilegLeg.multilegOrderHk")
    assert list(g.objects(leg_order, RDFS.range)) == [_cat("MultilegOrder")]


def test_shapes_and_fixtures_use_only_terms_the_ontology_declares():
    import rdflib
    from rdflib import RDF
    g = _graph()
    declared = {str(s) for s in g.subjects(RDF.type, None)}
    SH = "http://www.w3.org/ns/shacl#"
    used = set()
    for path in sorted((REPO / "ontology" / "shapes").glob("*.ttl")):
        s = rdflib.Graph()
        s.parse(path, format="turtle")
        used |= {str(o) for p in ("path", "targetClass") for o in s.objects(None, _u(SH + p))}
    for path in sorted((REPO / "ontology" / "validation" / "sample_data").glob("*.ttl")):
        d = rdflib.Graph()
        d.parse(path, format="turtle")
        used |= {str(p) for p in d.predicates() if p != RDF.type} | {str(o) for o in d.objects(None, RDF.type)}
    cat_terms = {u for u in used if u.startswith(bo.BASE) and not u.startswith(bo.BASE + "shapes/")}
    assert cat_terms, "the shapes and fixtures should use CAT terms"
    assert cat_terms <= declared, sorted(cat_terms - declared)


def test_columns_holding_several_codes_are_not_tied_to_a_code_list():
    g = _graph()
    rejected = [r for r in _rows(bo.CODE_LINKS) if r["decision"] == "no_link"]
    assert rejected and all(r["note"].strip() for r in rejected)
    for r in rejected:
        node = _u(f"{bo.BASE}{bo.pascal(r['entity'])}.{bo.camel(r['attribute'])}")
        assert list(g.objects(node, _cat("codeList"))) == [], f"{r['entity']}.{r['attribute']}"


if __name__ == "__main__":
    tests = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    failed = 0
    for t in tests:
        try:
            t()
            print(f"  PASS  {t.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"  FAIL  {t.__name__}: {e}")
    print()
    print(f"{len(tests) - failed}/{len(tests)} tests passed")
    sys.exit(1 if failed else 0)
