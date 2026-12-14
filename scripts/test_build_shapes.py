"""
Tests for scripts/build_shapes.py (the P4 shape generator).

They cover:
  - what a SQL type becomes in SHACL;
  - that every constraint restates the DDL: one property shape per property,
    "required" exactly where the column is NOT NULL, no count on a satellite
    column, CHECK values exactly as extracted, a key for each stated primary key;
  - that the hand-written evidence tables are checked against the DDL;
  - that the shapes have teeth. Each fixture must raise exactly the result it
    promises, and four bulk tests break every constraint of one kind at once
    and count the violations, so no shape can be silently ineffective.

Run: python3 scripts/test_build_shapes.py
"""
import contextlib
import csv
import io
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import build_shapes as bs  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
SH = "http://www.w3.org/ns/shacl#"
_cache = {}


def _rows(rel):
    with open(REPO / rel, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _model():
    if "model" not in _cache:
        problems, model = bs.build()
        assert problems == [], problems
        _cache["model"] = model
    return _cache["model"]


def _graphs():
    """(shapes graph, ontology graph), parsed once."""
    if "graphs" not in _cache:
        import rdflib
        shapes = rdflib.Graph()
        shapes.parse(REPO / bs.TTL, format="turtle")
        ontology = rdflib.Graph()
        ontology.parse(REPO / "ontology" / "ontology" / "cat-core.ttl", format="turtle")
        _cache["graphs"] = (shapes, ontology)
    return _cache["graphs"]


def _validate(data):
    """The top-level results of validating a data graph: [(severity, component, focus, path)]."""
    from pyshacl import validate
    from rdflib import URIRef
    shapes, ontology = _graphs()
    _, report, _ = validate(data, shacl_graph=shapes, ont_graph=ontology, inference="none", advanced=True, meta_shacl=False)
    found = []
    for result in set(report.objects(None, URIRef(SH + "result"))):
        def value(name):
            return str(report.value(result, URIRef(SH + name)) or "")
        found.append((value("resultSeverity").rsplit("#", 1)[-1], value("sourceConstraintComponent").rsplit("#", 1)[-1],
                      value("focusNode"), value("resultPath")))
    return found


def _fixture(name):
    import rdflib
    g = rdflib.Graph()
    g.parse(REPO / bs.FIXTURE_DIR / name, format="turtle")
    return g


def _quiet(fn, *args):
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        return fn(*args), err.getvalue()


# ---------------------------------------------------------------- SQL types

def test_sql_types_become_datatypes_and_bounds():
    assert bs.type_facts("STRING") == {"datatype": "xsd:string", "array": False, "bounds": None, "base": "STRING"}
    assert bs.type_facts("DATE")["datatype"] == "xsd:date", "DATE is xsd:date in SHACL, though OWL 2 DL has no such type"
    assert bs.type_facts("TIMESTAMP")["datatype"] == "xsd:dateTime"
    assert bs.type_facts("INT")["bounds"] == (-2147483648, 2147483647, True)
    assert bs.type_facts("BIGINT")["bounds"] == (-9223372036854775808, 9223372036854775807, True)
    # DECIMAL(18,4) has 14 digits before the point: the value lies strictly inside +/- 10^14.
    assert bs.type_facts("DECIMAL(18,4)")["bounds"] == (-10 ** 14, 10 ** 14, False)
    assert bs.type_facts("DECIMAL(5,2)")["bounds"] == (-1000, 1000, False)
    array = bs.type_facts("ARRAY<BIGINT>")
    assert array["array"] and array["datatype"] == "xsd:integer" and array["bounds"][1] == 2 ** 63 - 1
    try:
        bs.type_facts("GEOGRAPHY")
        raise AssertionError("an unknown SQL type was given a datatype")
    except ValueError:
        pass


# ---------------------------------------------------------------- the shapes restate the DDL

def test_one_property_shape_per_property_and_one_node_shape_per_class():
    model = _model()
    properties, classes = _rows(bs.PROPERTIES), _rows(bs.CLASSES)
    assert [s["name"] for s in model["properties"]] == [p["property"] for p in properties]
    from rdflib import RDF, URIRef
    shapes, _ = _graphs()
    targets = {str(o) for o in shapes.objects(None, URIRef(SH + "targetClass"))}
    assert targets == {c["iri"] for c in classes}
    paths = [str(o) for s in shapes.subjects(RDF.type, URIRef(SH + "PropertyShape")) for o in shapes.objects(s, URIRef(SH + "path"))]
    assert set(paths) == {p["iri"] for p in properties}
    # Every property shape belongs to a node shape; none is left unattached and unenforced.
    attached = set(shapes.objects(None, URIRef(SH + "property")))
    assert attached == set(shapes.subjects(RDF.type, URIRef(SH + "PropertyShape")))


def test_required_exactly_where_the_ddl_says_not_null():
    nullable = {(a["entity"], a["attribute"]): a["nullable"] for a in _rows(bs.ATTRIBUTES)}
    checked = 0
    for s in _model()["properties"]:
        if s["structure"] == "table":
            assert (s["min"] == 1) == (nullable[(s["table"], s["column"])] == "no"), s["name"]
            assert s["max"] == 1, s["name"]
            checked += 1
    assert checked > 1000


def test_a_satellite_column_has_a_type_but_no_count():
    vault = {(r["source_table"], r["attribute"]): r for r in _rows(bs.HUB_ATTRIBUTES) + _rows(bs.LINK_ATTRIBUTES)}
    satellite = [s for s in _model()["properties"] if s["structure"] == "satellite"]
    assert len(satellite) > 50
    for s in satellite:
        assert vault[(s["table"], s["column"])]["structure"] == "satellite", s["name"]
        assert s["min"] is None and s["max"] is None, f"{s['name']}: a hub may have no row of a satellite, or several"
        assert s["datatype"], s["name"]
    # A NOT NULL satellite column is exactly the case the rule exists for.
    assert any(s["nullable"] == "no" for s in satellite)
    hub = [s for s in _model()["properties"] if s["structure"] == "hub"]
    assert hub and all(s["max"] == 1 for s in hub if not s["array"])


def test_an_array_column_may_hold_several_values():
    arrays = [s for s in _model()["properties"] if s["array"]]
    assert {s["sql_type"] for s in arrays} == {"ARRAY<STRING>", "ARRAY<BIGINT>"}
    assert all(s["max"] is None for s in arrays)


def test_every_date_column_is_typed():
    untyped_in_owl = [p for p in _rows(bs.PROPERTIES) if p["kind"] == "datatype" and not p["range"]]
    shapes = {s["name"]: s for s in _model()["properties"]}
    assert untyped_in_owl, "P3 leaves DATE and ARRAY columns without an OWL range"
    assert all(shapes[p["property"]]["datatype"] for p in untyped_in_owl)
    assert all(shapes[p["property"]]["datatype"] == "xsd:date" for p in untyped_in_owl if p["sql_type"] == "DATE")


def test_check_values_are_the_extracted_ones_and_are_violations():
    enumerations = {}
    for e in _rows(bs.ENUMERATIONS):
        enumerations.setdefault((e["table"], e["column"]), set()).add(e["value"])
    model = _model()
    checked = [s for s in model["properties"] if s["list"] and s["list"]["severity"] == "Violation"]
    assert len(checked) == sum(1 for c in _rows(bs.CODE_COLUMNS) if c["evidence"] == "check_constraint")
    for s in checked:
        assert set(model["lists"][s["list"]["id"]]["values"]) == enumerations[(s["table"], s["column"])], s["name"]


def test_a_link_read_from_a_comment_is_only_a_warning():
    model = _model()
    evidence = {c["property"]: c["evidence"] for c in _rows(bs.CODE_COLUMNS)}
    for s in model["properties"]:
        if s["list"]:
            expected = "Violation" if evidence[s["name"]] == "check_constraint" else "Warning"
            assert s["list"]["severity"] == expected, s["name"]
    # The snapshot lists are read from the vendored files, not typed in.
    assert len(model["lists"]["codes.currency"]["values"]) == 163 and "USD" in model["lists"]["codes.currency"]["values"]
    assert "US" in model["lists"]["codes.country"]["values"] and "XNYS" in model["lists"]["codes.mic"]["values"]
    # A list with no values in the repository checks nothing.
    empty = [v for v in model["lists"].values() if not v["values"]]
    assert not any(s["list"] and s["list"]["id"] == v["id"] for v in empty for s in model["properties"])
    # A list read from DDL comments is checked, as a warning.
    by_name = {s["name"]: s for s in model["properties"]}
    assert by_name["RegulatoryHold.regulatorCode"]["list"]["id"] == "codes.regulator"
    assert by_name["SettlementInstruction.settlementVenue"]["list"]["id"] == "codes.settlement_venue"
    assert "DOJ" in model["lists"]["codes.regulator"]["values"] and len(model["lists"]["codes.settlement_venue"]["values"]) == 16


def test_keys_follow_the_stated_primary_keys():
    model = _model()
    keys = {k["class"]: k for k in model["keys"]}
    classes = {c["class"]: c for c in _rows(bs.CLASSES)}
    for e in _rows(bs.ENTITIES):
        key = keys[next(n for n, c in classes.items() if c["ddl_name"] == e["entity"] and c["kind"] == "transactional_entity")]
        stated = (e["primary_key_in_column_comments"] or e["primary_key_in_entity_catalog"]).split()
        if key["properties"]:
            assert [s["column"] for s in key["properties"]] == stated, e["entity"]
            assert key["severity"] == "Violation" and all(s["min"] == 1 for s in key["properties"]), e["entity"]
        else:
            assert key["reason"], e["entity"]
    # The entity catalog states this key; the DDL column comments do not.
    assert [s["column"] for s in keys["VenueAssetClass"]["properties"]] == ["venue_id", "asset_class", "effective_date"]
    assert bs.CATALOG in keys["VenueAssetClass"]["evidence"] and (REPO / bs.CATALOG).exists()
    assert not keys["LegalEntity"]["properties"] and "Party" in keys["LegalEntity"]["reason"]
    assert [s["column"] for s in keys["RefCurrency"]["properties"]] == ["currency_code", "effective_start_date"]
    # A hub's business key is read from a comment: a warning, and only where the comment states one.
    assert keys["CaisFdid"]["severity"] == "Warning" and len(keys["CaisFdid"]["properties"]) == 2
    assert [s["column"] for s in keys["CaisLargeTrader"]["properties"]] == ["large_trader_id"]
    assert [s["column"] for s in keys["CaisCustomer"]["properties"]] == \
        ["cais_customer_bk_recordid", "cais_customer_bk_catreportercrd"]
    # The leg's key is its parent order, which is a reference, and its sequence number.
    assert [(s["column"], s["kind"]) for s in keys["MultilegLeg"]["properties"]] == \
        [("multileg_order_hk", "object"), ("leg_seq", "datatype")]
    assert "hub_multileg_leg.multileg_leg_hk" in keys["MultilegLeg"]["evidence"]
    hubs = [k for k in model["keys"] if classes[k["class"]]["kind"] == "hub_concept"]
    assert len(hubs) == 7 and all(k["properties"] and k["severity"] == "Warning" for k in hubs), "every hub has a key"
    assert all(not k["properties"] for k in model["keys"] if classes[k["class"]]["kind"] == "hub_link")


def _with_table(rel, change):
    real = bs.read_csv
    bs.read_csv = lambda r: change(real(r)) if r == rel else real(r)
    try:
        return bs.build()[0]
    finally:
        bs.read_csv = real


def test_hand_written_tables_must_quote_the_ddl():
    def bad_quote(rows):
        return [dict(rows[0], quote="words that are not in the comment")] + rows[1:]
    assert any("quoted words are not in the DDL comment" in p for p in _with_table(bs.FORMATS, bad_quote))
    assert any("quoted words are not in the hub's DDL comment" in p for p in _with_table(bs.HUB_KEYS, bad_quote))
    problems = _with_table(bs.FORMATS, lambda rows: rows + [dict(rows[0], attribute="no_such_column")])
    assert any("not a column" in p for p in problems), problems
    problems = _with_table(bs.FORMATS, lambda rows: [dict(rows[0], min_length="", max_length="")] + rows[1:])
    assert any("neither a minimum nor a maximum" in p for p in problems), problems
    problems = _with_table(bs.HUB_KEYS, lambda rows: [dict(rows[0], key_columns="no_such_column")] + rows[1:])
    assert any("every key column must be a NOT NULL column of the hub table" in p for p in problems), problems
    # A key may quote the `--` comment that follows one column of the hub instead of the table comment.
    def bad_inline_quote(rows):
        return [dict(r, quote="words that are not there") if r["concept"] == "multileg_leg" else r for r in rows]
    problems = _with_table(bs.HUB_KEYS, bad_inline_quote)
    assert any("quoted words are not in the DDL comment on hub_multileg_leg.multileg_leg_hk" in p for p in problems), problems
    problems = _with_table(bs.HUB_KEYS, lambda rows: [dict(r, quote_column="no_such_column")
                                                      if r["concept"] == "multileg_leg" else r for r in rows])
    assert any("no_such_column is not a column of the hub table" in p for p in problems), problems
    problems = _with_table(bs.HUB_KEYS, lambda rows: rows + [dict(rows[0], concept="party")])
    assert any("party is not a hub concept" in p for p in problems), problems


# ---------------------------------------------------------------- the shapes have teeth

def test_each_fixture_raises_exactly_what_it_promises():
    for f in _rows(Path(bs.OUT_DIR) / "fixtures.csv"):
        results = _validate(_fixture(f["fixture"]))
        if f["kind"] == "valid":
            assert results == [], f"{f['fixture']}: {results[:3]}"
            continue
        wanted = (f["expected_severity"], f["expected_component"])
        assert results and all((r[0], r[1]) == wanted for r in results), f"{f['fixture']}: {results}"
        assert any(r[2] == f["focus_node"] for r in results), f"{f['fixture']}: {results}"
        if f["expected_component"] != "SPARQLConstraintComponent":
            assert len(results) == 1 and results[0][3] == f["property"], f"{f['fixture']}: {results}"
        else:
            assert len(results) == 2, "both records with the duplicate key are reported"


def test_fixtures_cover_every_kind_of_constraint():
    components = {f["expected_component"] for f in _rows(Path(bs.OUT_DIR) / "fixtures.csv")}
    assert components == {"", "MinCountConstraintComponent", "MaxCountConstraintComponent", "DatatypeConstraintComponent",
                          "MaxInclusiveConstraintComponent", "NodeConstraintComponent", "ClassConstraintComponent",
                          "SPARQLConstraintComponent", "MinLengthConstraintComponent"}


def _records(model):
    """[(subject IRI, shape)] for every property each example record must or may carry."""
    return [(bs.EXAMPLE + f"{name}-1", s) for name in model["classes"] for s in bs.shapes_of(model, name)]


def test_bulk_every_required_property_is_enforced():
    from rdflib import URIRef
    model, data = _model(), _fixture("valid_required_properties_only.ttl")
    required = [(subject, s) for subject, s in _records(model) if s["min"]]
    for subject, s in required:
        data.remove((URIRef(subject), URIRef(s["iri"]), None))
    results = _validate(data)
    missing = {(r[2], r[3]) for r in results if r[1] == "MinCountConstraintComponent"}
    assert missing == {(subject, s["iri"]) for subject, s in required}
    assert len(missing) > 700


def test_bulk_every_datatype_is_enforced():
    from rdflib import Literal, URIRef
    from rdflib.namespace import XSD
    model, data = _model(), _fixture("valid_every_property.ttl")
    typed = [(subject, s) for subject, s in _records(model) if s["kind"] == "datatype"]
    for subject, s in typed:
        data.remove((URIRef(subject), URIRef(s["iri"]), None))
        data.add((URIRef(subject), URIRef(s["iri"]), Literal("2026", datatype=XSD.gYear)))   # no column has this type
    wrong = {(r[2], r[3]) for r in _validate(data) if r[1] == "DatatypeConstraintComponent"}
    assert wrong == {(subject, s["iri"]) for subject, s in typed}
    assert len(wrong) > 1300


def test_bulk_every_single_valued_column_is_enforced():
    from rdflib import Literal, URIRef
    from rdflib.namespace import XSD
    model, data = _model(), _fixture("valid_every_property.ttl")
    single = [(subject, s) for subject, s in _records(model) if s["max"]]
    for subject, s in single:
        data.add((URIRef(subject), URIRef(s["iri"]), Literal("2026", datatype=XSD.gYear)))
    twice = {(r[2], r[3]) for r in _validate(data) if r[1] == "MaxCountConstraintComponent"}
    assert twice == {(subject, s["iri"]) for subject, s in single}
    multi = [(subject, s) for subject, s in _records(model) if not s["max"]]
    assert multi and not any((subject, s["iri"]) in twice for subject, s in multi)


def test_bulk_every_reference_is_checked_against_its_class():
    from rdflib import URIRef
    model, data = _model(), _fixture("valid_every_property.ttl")
    references = [(subject, s) for subject, s in _records(model) if s["kind"] == "object"]
    stranger = URIRef(bs.EXAMPLE + "not-a-record-of-any-class")
    for subject, s in references:
        data.remove((URIRef(subject), URIRef(s["iri"]), None))
        data.add((URIRef(subject), URIRef(s["iri"]), stranger))
    wrong = {(r[2], r[3]) for r in _validate(data) if r[1] == "ClassConstraintComponent"}
    assert wrong == {(subject, s["iri"]) for subject, s in references}
    assert len(wrong) > 180


def test_a_subclass_record_is_held_to_its_parent_shape():
    from rdflib import URIRef
    data = _fixture("valid_required_properties_only.ttl")
    legal_entity, party_id = URIRef(bs.EXAMPLE + "LegalEntity-1"), URIRef(bs.BASE + "Party.partyId")
    assert (legal_entity, party_id, None) in data, "the valid record of a subclass carries its parent's required columns"
    data.remove((legal_entity, party_id, None))
    results = _validate(data)
    assert ("Violation", "MinCountConstraintComponent", str(legal_entity), str(party_id)) in results


def test_a_composite_key_needs_every_part_to_match():
    from rdflib import Literal, URIRef
    from rdflib.namespace import RDF, XSD
    model = _model()
    key = next(k for k in model["keys"] if k["class"] == "RefCurrency")
    code, start = (URIRef(s["iri"]) for s in key["properties"])
    first, second = URIRef(bs.EXAMPLE + "RefCurrency-1"), URIRef(bs.EXAMPLE + "RefCurrency-2")

    def with_second(start_date):
        data = _fixture("valid_required_properties_only.ttl")
        for p, o in list(data.predicate_objects(first)):
            if p not in (code, start):
                data.add((second, p, o))
        data.add((second, RDF.type, URIRef(bs.BASE + "RefCurrency")))
        data.add((second, code, data.value(first, code)))
        data.add((second, start, start_date))
        return [r for r in _validate(data) if r[1] == "SPARQLConstraintComponent"]

    # The same code with a later start date is a new version of the row, not a duplicate.
    assert with_second(Literal("2027-06-30", datatype=XSD.date)) == []
    same = with_second(_fixture("valid_required_properties_only.ttl").value(first, start))
    assert {r[2] for r in same} == {str(first), str(second)} and all(r[0] == "Violation" for r in same)


def test_a_hub_business_key_read_from_a_comment_is_a_warning():
    from rdflib import URIRef
    from rdflib.namespace import RDF
    model = _model()
    key = next(k for k in model["keys"] if k["class"] == "CaisFdid")
    first, second = URIRef(bs.EXAMPLE + "CaisFdid-1"), URIRef(bs.EXAMPLE + "CaisFdid-2")
    data = _fixture("valid_required_properties_only.ttl")
    for p, o in list(data.predicate_objects(first)):
        data.add((second, p, o))
    assert (second, RDF.type, URIRef(bs.BASE + "CaisFdid")) in data
    results = [r for r in _validate(data) if r[1] == "SPARQLConstraintComponent"]
    assert {r[2] for r in results} == {str(first), str(second)} and all(r[0] == "Warning" for r in results), results
    assert key["severity"] == "Warning"


def test_two_legs_of_one_order_may_not_share_a_sequence_number():
    from rdflib import Literal, URIRef
    from rdflib.namespace import RDF, XSD
    model = _model()
    key = next(k for k in model["keys"] if k["class"] == "MultilegLeg")
    order, seq = (URIRef(s["iri"]) for s in key["properties"])
    first, second = URIRef(bs.EXAMPLE + "MultilegLeg-1"), URIRef(bs.EXAMPLE + "MultilegLeg-2")

    def with_second(sequence):
        data = _fixture("valid_required_properties_only.ttl")
        data.add((second, RDF.type, URIRef(bs.BASE + "MultilegLeg")))
        data.add((second, order, data.value(first, order)))
        data.add((second, seq, sequence))
        return _validate(data)

    assert with_second(Literal(2, datatype=XSD.integer)) == [], "a second leg of the same order"
    results = with_second(_fixture("valid_required_properties_only.ttl").value(first, seq))
    assert {r[2] for r in results} == {str(first), str(second)}, results
    assert all((r[0], r[1]) == ("Warning", "SPARQLConstraintComponent") for r in results), results


def test_a_venue_asset_class_row_is_unique_per_venue_class_and_date():
    from rdflib import Literal, URIRef
    from rdflib.namespace import RDF, XSD
    model = _model()
    key = next(k for k in model["keys"] if k["class"] == "VenueAssetClass")
    venue, asset_class, effective = (URIRef(s["iri"]) for s in key["properties"])
    first, second = URIRef(bs.EXAMPLE + "VenueAssetClass-1"), URIRef(bs.EXAMPLE + "VenueAssetClass-2")

    def with_second(date):
        data = _fixture("valid_required_properties_only.ttl")
        for p, o in list(data.predicate_objects(first)):
            if p != effective:
                data.add((second, p, o))
        data.add((second, effective, date))
        return [r for r in _validate(data) if r[1] == "SPARQLConstraintComponent"]

    assert with_second(Literal("2027-06-30", datatype=XSD.date)) == [], "a later version of the row"
    results = with_second(_fixture("valid_required_properties_only.ttl").value(first, effective))
    assert {r[2] for r in results} == {str(first), str(second)} and all(r[0] == "Violation" for r in results), results


def test_codes_are_case_sensitive():
    fixtures = {f["fixture"]: f for f in _rows(Path(bs.OUT_DIR) / "fixtures.csv")}
    text = (REPO / bs.FIXTURE_DIR / "invalid_value_outside_check_constraint.ttl").read_text(encoding="utf-8")
    model = _model()
    shape = next(s for s in model["properties"] if s["iri"] == fixtures["invalid_value_outside_check_constraint.ttl"]["property"])
    allowed = model["lists"][shape["list"]["id"]]["values"]
    used = re.search(rf'cat:{re.escape(shape["name"])} "([^"]+)"', text).group(1)
    assert used not in allowed and used.upper() in allowed, "the fixture differs from an allowed CAT event code only in case"


def test_committed_files_are_current():
    code, out = _quiet(bs.main, ["--check"])
    assert code == 0, out


if __name__ == "__main__":
    tests = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    failed = 0
    for t in tests:
        try:
            t()
            print(f"  PASS  {t.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"  FAIL  {t.__name__}: {str(e)[:600]}")
    print()
    print(f"{len(tests) - failed}/{len(tests)} tests passed")
    sys.exit(1 if failed else 0)
