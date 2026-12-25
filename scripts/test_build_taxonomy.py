"""
Tests for scripts/build_taxonomy.py (the P2 taxonomy generator).

They read the generated SKOS module back with rdflib and check it against the
sources it was built from: the pinned CAT and CAIS code lists, the CHECK
constraints in the extract, and the hand-written reference-scheme table.

Run: python3 scripts/test_build_taxonomy.py
"""
import collections
import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import build_taxonomy as bt  # noqa: E402
import vendor_imports  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
SKOS = "http://www.w3.org/2004/02/skos/core#"
_cache = {}


def _graph():
    if "g" not in _cache:
        import rdflib
        g = rdflib.Graph()
        g.parse(REPO / bt.TTL, format="turtle")
        _cache["g"] = g
    return _cache["g"]


def _skos(name):
    from rdflib import URIRef
    return URIRef(SKOS + name)


def _concepts_of(scheme_id):
    from rdflib import URIRef
    g, scheme = _graph(), URIRef(bt.CODE + scheme_id)
    return {str(next(g.objects(c, _skos("notation")))): c for c in g.subjects(_skos("inScheme"), scheme)}


def _rows(rel):
    return list(csv.DictReader(open(REPO / rel, encoding="utf-8", newline="")))


def test_committed_taxonomy_is_current():
    problems, rendered = bt.render()
    assert problems == [], problems
    for rel, content in rendered.items():
        path = REPO / rel
        assert path.exists(), f"{rel} is missing; run python3 scripts/build_taxonomy.py"
        assert path.read_text(encoding="utf-8") == content, f"{rel} is stale; run python3 scripts/build_taxonomy.py"


def test_module_header_imports_only_skos():
    from rdflib import OWL, RDF, URIRef
    g, module = _graph(), URIRef(bt.MODULE)
    assert (module, RDF.type, OWL.Ontology) in g
    assert [str(o) for o in g.objects(module, OWL.versionIRI)] == [bt.VERSION]
    assert [str(o) for o in g.objects(module, OWL.imports)] == [bt.SKOS_IRI]
    manifest = vendor_imports.load_manifest(str(REPO / "ontology" / "imports"))
    assert vendor_imports.norm(bt.SKOS_IRI) in vendor_imports.lookup_table(manifest), "SKOS must be vendored"


def test_cat_event_types_are_exactly_the_pinned_codes_in_their_own_case():
    events = _rows(bt.EVENTS)
    concepts = _concepts_of("cat_event_type")
    assert sorted(concepts) == sorted(e["message_type"] for e in events)
    pins = json.loads((REPO / bt.SPEC_PINS).read_text())
    # Every event of the list is a concept: those the pinned version defines, and those it retired.
    retired = [e for e in events if (e.get("retired_from") or "").strip()]
    assert len(concepts) == len(events) == pins["cat_im_spec"]["expected_event_count"] + len(retired)
    g = _graph()
    for e in events:
        node = concepts[e["message_type"]]
        # CAT event codes are case-sensitive: the IRI and the notation carry the code unchanged.
        assert str(node) == bt.CODE + "cat_event_type/" + e["message_type"], node
        assert str(next(g.objects(node, _skos("prefLabel")))) == e["event_name"]
        assert str(next(g.objects(node, _skos("definition")))) == e["description"]
    assert "MENO" in concepts and "meno" not in concepts


def test_cais_schemes_match_the_pinned_enumerations():
    by_field = collections.defaultdict(set)
    for row in _rows(bt.CAIS):
        by_field[row["enum_field"]].add(row["enum_value"])
    for field, values in by_field.items():
        assert set(_concepts_of("cais_" + field)) == values, field
    # A value with a slash keeps its notation and is escaped in the IRI.
    node = _concepts_of("cais_accountType")["DVP/RVP"]
    assert str(node) == bt.CODE + "cais_accountType/DVP%2FRVP", node


def test_entity_legal_forms_are_the_pinned_codes():
    codes = [r["elf_code"] for r in _rows("primary-sources/iso20275_elf_codes.csv")]
    concepts = _concepts_of("entity_legal_form")
    assert sorted(concepts) == sorted(codes) and len(codes) == len(set(codes)) > 3000
    assert all(len(c) == 4 for c in codes), "an ELF code is four characters"


def test_extracted_code_lists_match_their_pins():
    import hashlib
    import extract_code_lists as ecl
    pins = {k: v for k, v in ecl.load_pins().items() if isinstance(v, dict)}
    assert set(pins) == set(ecl.EXTRACTORS)
    for key, pin in pins.items():
        data = (REPO / pin["csv"]).read_bytes()
        assert hashlib.sha256(data).hexdigest() == pin["extract"]["sha256"], f"{pin['csv']} was edited after extraction"
        assert len(data.decode("utf-8").splitlines()) - 1 == pin["extract"]["rows"], pin["csv"]
        assert len(pin["source_sha256"]) == 64 and pin["source_url"].startswith("https://"), key
    # The FIX 4.2 and FIX Latest extracts also keep when the file says a code was added and deprecated.
    orchestra = (b'<r:repository xmlns:r="urn:x"><r:codeSets><r:codeSet name="OrdTypeCodeSet">'
                 b'<r:code name="Market" value="1" added="FIX.2.7"/>'
                 b'<r:code name="OnClose" value="A" added="FIX.2.7" deprecated="FIX.4.3"/>'
                 b'<r:code name="CounterOrderSelection" value="Q" added="FIX.4.4" addedEP="22"/></r:codeSet>'
                 b'<r:codeSet name="Other"/></r:codeSets><r:fields><r:field id="40" name="OrdType" type="OrdTypeCodeSet"/>'
                 b'<r:field id="21" name="HandlInst" type="Other"/><r:field id="59" name="TimeInForce" type="Other"/>'
                 b'</r:fields></r:repository>')
    assert ecl.extract_fix_history(orchestra).splitlines() == [
        "tag,field,value,name,added,added_ep,deprecated", "40,OrdType,1,Market,FIX.2.7,,",
        "40,OrdType,A,OnClose,FIX.2.7,,FIX.4.3", "40,OrdType,Q,CounterOrderSelection,FIX.4.4,22,"]
    # The extractors keep identifiers only where the publisher's terms are not established.
    assert ecl.extract_fpml(b"<CodeList><Row><Value><SimpleValue>ACT/360</SimpleValue></Value>"
                            b"<Value><SimpleValue>prose</SimpleValue></Value></Row></CodeList>") == "code\nACT/360\n"


def test_pipeline_seed_schemes_hold_the_rows_the_pipeline_loads():
    g = _graph()
    config = [r for r in _rows(bt.CONFIG) if r["values"] == "pipeline_seed"]
    assert {r["entity"] for r in config} == {"ref_day_count", "ref_handling_instruction", "ref_order_type",
                                             "ref_time_in_force", "ref_instrument_type", "ref_party_role"}
    for row in config:
        rel, variable = row["source"].split(":")
        rows, _ = bt.seed_rows(rel, variable)
        concepts = _concepts_of(row["entity"][len("ref_"):])
        assert sorted(concepts) == sorted(r[0] for r in rows), row["entity"]
        for r in rows:
            assert str(next(g.objects(concepts[r[0]], _skos("prefLabel")))) == r[1], r[0]


def test_standard_values_are_checked_against_the_pinned_standard():
    from rdflib import URIRef
    g = _graph()
    fix40 = {r["value"]: r["name"] for r in _rows(bt.FIX_CODES) if r["tag"] == "40"}
    standard_value, note = URIRef(bt.BASE + "standardValue"), _skos("editorialNote")
    concepts = _concepts_of("order_type")
    market, algo = concepts["MARKET"], concepts["ALGO"]
    assert str(next(g.objects(market, standard_value))) == "1" and fix40["1"] == "Market"
    assert str(next(g.objects(market, note))).startswith("[VERIFIED]") and "(Market)" in str(next(g.objects(market, note)))
    # A value FIX 4.4 dropped is looked up in the other pinned versions, and the note says which has it.
    on_close, counter = concepts["ON_CLOSE"], concepts["COUNTER_ORDER_SELECTION"]
    text = str(next(g.objects(on_close, note)))
    assert text.startswith("[VERIFIED]") and "pinned FIX 4.2 code set" in text and "deprecated since FIX.4.3" in text, text
    assert "It is not in the pinned FIX 4.4 code set" in text
    text = str(next(g.objects(counter, note)))
    assert text.startswith("[VERIFIED]") and "pinned FIX Latest code set" in text and "extension pack 22" in text, text
    # The version each pipeline row gives for its value must be the one the pinned files give.
    rows, _ = bt.seed_rows("ref-data-pipelines/ingestion/dlt_ref_fix_enums.py", "ORDER_TYPES")
    versions = collections.Counter(r[8] for r in rows)
    assert versions == {"FIX 4.4": 17, "FIX 4.2": 6, "FIX Latest": 1, None: 1}, versions
    real = bt.seed_rows

    def mislabelled(rel, variable):
        found, line = real(rel, variable)
        if variable == "ORDER_TYPES":
            found = [r[:8] + ("FIX 4.4",) if r[0] == "ON_CLOSE" else r for r in found]
        return found, line
    bt.seed_rows = mislabelled
    try:
        problems = bt.build()[0]
    finally:
        bt.seed_rows = real
    assert any("ON_CLOSE: the row gives the version of 'A' as FIX 4.4, but the pinned code sets say FIX 4.2" in p
               for p in problems), problems
    # The firm's own order type has no FIX value, and says so.
    assert list(g.objects(algo, standard_value)) == []
    assert "gives this code no value" in str(next(g.objects(algo, note)))
    assert "[VERIFIED]" not in str(next(g.objects(algo, note)))
    # A value the pipeline labels as FIX but that no pinned code set has is said so, not hidden.

    def invented(rel, variable):
        found, line = real(rel, variable)
        if variable == "ORDER_TYPES":
            found = [r[:4] + ("Z",) + r[5:] if r[0] == "ALGO" else r for r in found]
        return found, line
    bt.seed_rows = invented
    try:
        problems, schemes, _ = bt.build()
    finally:
        bt.seed_rows = real
    assert problems == [], problems
    made_up = next(c for s in schemes if s["id"] == "order_type" for c in s["concepts"] if c["notation"] == "ALGO")
    assert "nor in the pinned FIX 4.2 or FIX Latest code set" in made_up["note"] and "[VERIFIED]" not in made_up["note"]
    assert "Z" not in fix40
    # A row may say the standard has no equivalent: no value is written, and the note says so.
    day_counts = _concepts_of("day_count")
    assert str(next(g.objects(day_counts["ACT_365_L"], standard_value))) == "ACT/365L"
    assert str(next(g.objects(day_counts["ACT_365_L"], note))).startswith("[VERIFIED]")
    without = [code for code, c in day_counts.items() if not list(g.objects(c, standard_value))]
    assert sorted(without) == ["30U_360", "ACT_365_25", "NL_365", "SIMPLE"], without
    for code in without:
        text = str(next(g.objects(day_counts[code], note)))
        assert "gives this code no value" in text and "[VERIFIED]" not in text, text
    assert all("is not in" not in str(next(g.objects(c, note))) for c in day_counts.values()), \
        "every FpML code the day-count rows carry is in the pinned scheme"
    # Internal taxonomies have no outside standard and carry no standard value.
    assert list(g.objects(_concepts_of("party_role")["CUSTOMER"], standard_value)) == []


def test_every_concept_has_one_notation_label_and_scheme():
    from rdflib import RDF
    g = _graph()
    concepts = set(g.subjects(RDF.type, _skos("Concept")))
    assert concepts, "no concepts"
    seen = collections.Counter()
    for c in concepts:
        for prop in ("notation", "prefLabel", "inScheme", "topConceptOf"):
            assert len(list(g.objects(c, _skos(prop)))) == 1, (c, prop)
        scheme, notation = next(g.objects(c, _skos("inScheme"))), str(next(g.objects(c, _skos("notation"))))
        assert (scheme, RDF.type, _skos("ConceptScheme")) in g, c
        assert str(c) == str(scheme) + "/" + bt.local(notation), c
        seen[(scheme, notation)] += 1
    assert max(seen.values()) == 1, "a notation is repeated within a scheme"


def test_scheme_status_decides_whether_values_are_modelled():
    from rdflib import URIRef
    g = _graph()
    rows = _rows("ontology/taxonomy/schemes.csv")
    assert {r["values_status"] for r in rows} <= set(bt.STATUSES)
    manifest = vendor_imports.lookup_table(vendor_imports.load_manifest(str(REPO / "ontology" / "imports")))
    for r in rows:
        scheme = URIRef(r["iri"])
        count = len(set(g.subjects(_skos("inScheme"), scheme)))
        assert count == int(r["concepts"]), r["scheme"]
        if r["values_status"] in ("vendored_ontology", "not_pinned"):
            assert count == 0, f"{r['scheme']}: values without a pinned source must not be modelled"
        else:
            assert count > 0, r["scheme"]
        held = [str(o) for o in g.objects(scheme, URIRef(bt.BASE + "valuesHeldIn"))]
        if r["values_status"] == "vendored_ontology":
            assert held == [r["values_held_in"]] and vendor_imports.norm(held[0]) in manifest, r["scheme"]
            assert int(r["individuals_in_vendored_file"]) > 0 and (REPO / r["vendored_file"]).exists(), r
        else:
            assert held == [], r["scheme"]


def test_values_named_in_ddl_comments_are_quoted_word_for_word():
    from rdflib import URIRef
    g = _graph()
    quotes = _rows(bt.COMMENT_VALUES)
    by_entity = collections.defaultdict(list)
    for q in quotes:
        by_entity[q["entity"]].append(q)
    schemes = {r["reference_entity"]: r for r in _rows("ontology/taxonomy/schemes.csv")}
    for entity, rows in by_entity.items():
        assert schemes[entity]["values_status"] == "ddl_comment", entity
        named = {v.strip() for q in rows for v in q["quote"].split(",")}
        assert set(_concepts_of(entity[len("ref_"):])) == named, entity
        note = str(next(g.objects(URIRef(schemes[entity]["iri"]), _skos("editorialNote"))))
        assert "[INFERRED]" in note and "not complete" in note, note
    # The regulator list is the table's own comment plus the four issuers the hold column names.
    regulators = set(_concepts_of("regulator"))
    assert len(regulators) == 21 and {"SEC", "BaFin", "DOJ", "OFAC"} <= regulators
    assert len(_concepts_of("settlement_venue")) == 16

    real = bt.read_csv

    def with_quotes(change):
        bt.read_csv = lambda rel: change(real(rel)) if rel == bt.COMMENT_VALUES else real(rel)
        try:
            return bt.build()[0]
        finally:
            bt.read_csv = real

    problems = with_quotes(lambda rows: [dict(rows[0], quote="SEC, FINRA, MADE_UP")] + rows[1:])
    assert any("the quoted words are not in the DDL comment of table ref_regulator" in p for p in problems), problems
    problems = with_quotes(lambda rows: [dict(rows[0], column="no_such_column")] + rows[1:])
    assert any("ref_regulator.no_such_column is not in the extract" in p for p in problems), problems
    problems = with_quotes(lambda rows: [dict(rows[0], quote="Regulator reference - SEC")] + rows[1:])
    assert any("not a comma-separated list of codes" in p for p in problems), problems
    problems = with_quotes(lambda rows: rows + [dict(rows[0], entity="ref_currency")])
    assert any("ref_currency is not a list with values 'ddl_comment'" in p for p in problems), problems
    problems = with_quotes(lambda rows: [r for r in rows if r["entity"] != "ref_settlement_venue"])
    assert any("ref_settlement_venue: no quoted DDL comment" in p for p in problems), problems


def test_every_reference_entity_has_exactly_one_scheme():
    reference = sorted(e["entity"] for e in _rows(bt.ENTITIES) if e["entity"].startswith("ref_"))
    schemes = _rows("ontology/taxonomy/schemes.csv")
    assert sorted(r["reference_entity"] for r in schemes if r["reference_entity"]) == reference


def test_cat_events_are_grouped_once_by_category_and_once_by_phase():
    from rdflib import URIRef
    g = _graph()
    events = _rows(bt.EVENTS)
    for column, kind in (("category", "cat_event_category"), ("phase", "cat_event_phase")):
        membership = collections.Counter()
        for value in {e[column] for e in events}:
            collection = URIRef(f"{bt.COLLECTION}{kind}/{bt.local(value)}")
            members = {str(m).rsplit("/", 1)[-1] for m in g.objects(collection, _skos("member"))}
            assert members == {e["message_type"] for e in events if e[column] == value}, (column, value)
            membership.update(members)
        assert set(membership.values()) == {1} and len(membership) == len(events), column


def test_allowed_values_collections_match_the_check_constraints():
    from rdflib import RDF, URIRef
    g = _graph()
    allowed = collections.defaultdict(set)
    for row in _rows(bt.ENUMERATIONS):
        allowed[(row["table"], row["column"])].add(row["value"])
    collections_ = [c for c in g.subjects(RDF.type, _skos("Collection")) if "/allowed_values/" in str(c)]
    assert len(collections_) == len(allowed)
    for (table, column), values in allowed.items():
        collection = URIRef(f"{bt.COLLECTION}allowed_values/{bt.local(table + '.' + column)}")
        members = list(g.objects(collection, _skos("member")))
        assert {str(next(g.objects(m, _skos("notation")))) for m in members} == values, (table, column)
        assert len({next(g.objects(m, _skos("inScheme"))) for m in members}) == 1, "one column draws on one scheme"


def test_a_check_described_only_in_a_comment_gets_no_scheme():
    # risk_framework's list is written in a column comment, not declared as a constraint.
    assert "risk_framework" not in {r["scheme"] for r in _rows("ontology/taxonomy/schemes.csv")}


def test_escaping_helpers():
    assert bt.local("DVP/RVP") == "DVP%2FRVP" and bt.local("MENO") == "MENO" and bt.local("a.b_c-d") == "a.b_c-d"
    assert bt.lit('say "hi"\\now', "en") == '"say \\"hi\\"\\\\now"@en'
    assert bt.lit("line one\nline two") == '"line one\\nline two"'


def test_reference_scheme_table_is_checked():
    real = bt.read_csv

    def with_config(change):
        def fake(rel):
            rows = real(rel)
            return change(rows) if rel == bt.CONFIG else rows
        bt.read_csv = fake
        try:
            return bt.build()[0]
        finally:
            bt.read_csv = real

    problems = with_config(lambda rows: rows[1:])
    assert any("ref_cat_event_type is not listed" in p for p in problems), problems
    problems = with_config(lambda rows: rows + [dict(rows[-1], entity="ref_made_up")])
    assert any("ref_made_up is not a reference entity in the DDL" in p for p in problems), problems
    problems = with_config(lambda rows: [dict(r, values="guessed") if r["entity"] == "ref_regulator" else r for r in rows])
    assert any("ref_regulator: values 'guessed' is not one of" in p for p in problems), problems
    problems = with_config(lambda rows: [dict(r, values="not_pinned") if r["entity"] == "ref_regulator" else r for r in rows])
    assert any("ref_regulator is not a list with values 'ddl_comment'" in p for p in problems), problems
    problems = with_config(lambda rows: [dict(r, vendored_ontology="https://example.org/not-vendored/")
                                         if r["entity"] == "ref_country" else r for r in rows])
    assert any("ref_country" in p and "is not a vendored ontology" in p for p in problems), problems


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
