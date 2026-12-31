"""
Tests for scripts/build_mappings.py (the P5 physical mapping) and scripts/r2rml_lite.py.

They cover:
  - structure: every class has one typed triples map, every property is mapped
    exactly once, and every table and column the mapping names is in the DDL;
  - the round trip. The valid fixtures of P4 hold one record of every class.
    Each record is turned into the table rows that would store it, the rows are
    run through the R2RML mapping, and the triples that come out must be the
    fixture again. The rows are built from the property list and the keys, not
    from the mapping, so a column mapped to the wrong property, a wrong
    identifier or a reference that does not resolve would be found;
  - that what the mapping produces satisfies the SHACL shapes;
  - the rules: a NULL column gives no triple, a subtype row describes the same
    record as its parent's row, a code refers to every version of itself, an
    array gives one triple per element;
  - that the evidence the mapping rests on is checked;
  - the crosswalks: order types to CAT orderType (each quote of the pinned
    specification must be on the page it cites), CAT events per entity, and
    FIX tags per property.

Run: python3 scripts/test_build_mappings.py
"""
import contextlib
import csv
import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import build_mappings as bm  # noqa: E402
import build_shapes as bs  # noqa: E402
import r2rml_lite  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
DATA = "https://data.example.org/firm/"
_cache = {}


def _rows(rel):
    with open(REPO / rel, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _model():
    if "model" not in _cache:
        problems, model = bm.build()
        assert problems == [], problems
        _cache["model"] = model
    return _cache["model"]


def _shapes_model():
    if "shapes" not in _cache:
        problems, model = bs.build()
        assert problems == [], problems
        _cache["shapes"] = model
    return _cache["shapes"]


def _mapping():
    if "mapping" not in _cache:
        import rdflib
        g = rdflib.Graph()
        g.parse(REPO / bm.R2RML, format="turtle")
        _cache["mapping"] = g
    return _cache["mapping"]


def _fixture(name):
    import rdflib
    g = rdflib.Graph()
    g.parse(REPO / bs.FIXTURE_DIR / name, format="turtle")
    return g


def _quiet(fn, *args):
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        code = fn(*args)
    return code, err.getvalue()


# ---------------------------------------------------------------- rows for a fixture
#
# Built from the property list, the keys and the class list only. Nothing here reads the mapping.

class _Store:
    """Turns the records of a fixture graph into the table rows that would hold them."""

    def __init__(self, graph):
        from rdflib import RDF, URIRef
        self.g, self.model = graph, _shapes_model()
        self.classes = self.model["classes"]
        self.keys = {k["class"]: k["properties"] for k in self.model["keys"]}
        self.shape = {URIRef(s["iri"]): s for s in self.model["properties"]}
        self.class_of = {s: str(o)[len(bs.BASE):] for s, o in graph.subject_objects(RDF.type)}
        self.first = {}
        for a in _rows(bs.HUB_ATTRIBUTES) + _rows(bs.LINK_ATTRIBUTES):
            if a["ordinal"] == "1":
                self.first[a["source_table"]] = a.get("declared_name") or a["attribute"]
        self.declared = {(a["source_table"], a["attribute"]): a["declared_name"] for a in _rows(bs.HUB_ATTRIBUTES)}
        self.scope = {s["concept"]: s["source_table"] for s in _rows(bs.SCOPE)}
        self.link_reference = {(r["link"], r["column"]): r for r in _rows(bm.HUB_LINK_REFERENCES)}
        self.core_hubs = {h["hub"]: h for h in _rows(bm.CORE_HUBS)}
        self.subtype_column = {r["source_entity"]: r["source_attribute"] for r in _rows(bm.RELATIONSHIPS)
                               if r["cardinality"] == "1:1"}
        self.tables = {}

    def root(self, name):
        while self.classes[name]["cat_parents"]:
            name = self.classes[name]["cat_parents"]
        return name

    def main_table(self, name):
        cls = self.classes[name]
        return self.scope[cls["ddl_name"]] if cls["kind"] == "hub_concept" else cls["ddl_name"]

    def identifier(self, node):
        """The values that identify a record: its root class's key, or a hash key standing for it."""
        from rdflib import URIRef
        name = self.class_of[node]
        if self.classes[name]["kind"] != "transactional_entity":
            return ["hk-" + str(node).rsplit("/", 1)[-1]]
        values = []
        for s in self.keys[self.root(name)]:
            value = self.g.value(node, URIRef(s["iri"]))
            assert value is not None, f"{node} has no value for the key property {s['name']}"
            values += self.identifier(value) if s["kind"] == "object" else [str(value)]
        return values

    def path(self, node):
        return self.root(self.class_of[node]) + "/" + "/".join(r2rml_lite.iri_safe(v) for v in self.identifier(node))

    def row(self, node, table):
        """The row of `table` that belongs to the record `node`, with its identifying columns filled."""
        row = self.tables.setdefault(table, {}).get(node)
        if row is None:
            name = self.class_of[node]
            if self.classes[name]["kind"] != "transactional_entity":
                columns = [self.first[table]]                     # a hub, a link or one of their satellites
            else:
                owner = next(n for n in self._ancestors(name) if self.classes[n]["ddl_name"] == table)
                columns = ([self.subtype_column[table]] if self.classes[owner]["cat_parents"]
                           else [s["column"] for s in self.keys[owner]])
            row = self.tables[table][node] = dict(zip(columns, self.identifier(node)))
        return row

    def _ancestors(self, name):
        while name:
            yield name
            name = self.classes[name]["cat_parents"]

    def reference(self, shape, target):
        """What the column of an object property holds when it refers to `target`."""
        from rdflib import URIRef
        known = self.link_reference.get((shape["table"], shape["column"]))
        if known and known["target_kind"] == "transactional_entity":   # through a hub of the core Data Vault
            hub = self.core_hubs[known["references_hub"]]
            key = "hk-" + str(target).rsplit("/", 1)[-1]
            self.tables.setdefault(hub["hub"], {})[target] = {hub["hash_key"]: key,
                                                              hub["business_key_columns"]: self.identifier(target)[0]}
            return key
        name = self.class_of[target]
        key = self.keys.get(self.root(name)) or []
        if self.classes[name]["kind"] == "transactional_entity" and len(key) > 1:
            return str(self.g.value(target, URIRef(key[0]["iri"])))     # a reference table: the code
        return self.identifier(target)[0]

    def load(self):
        from rdflib import RDF
        for node, predicate, value in self.g:
            if predicate == RDF.type:
                self.row(node, self.main_table(self.class_of[node]))
                continue
            shape = self.shape[predicate]
            row = self.row(node, shape["table"])
            column = self.declared.get((shape["table"], shape["column"]), shape["column"])
            cell = self.reference(shape, value) if shape["kind"] == "object" else str(value)
            if shape["array"]:
                row.setdefault(column, []).append(cell)
            else:
                assert row.get(column, cell) == cell, f"{node}: two values for {shape['table']}.{column}"
                row[column] = cell
        return {table: list(rows.values()) for table, rows in self.tables.items()}

    def expected(self):
        """The fixture with every record renamed to the IRI its identifier gives it."""
        import rdflib
        from rdflib import URIRef
        rename = {node: URIRef(DATA + self.path(node)) for node in self.class_of}
        out = rdflib.Graph()
        for s, p, o in self.g:
            out.add((rename[s], p, rename.get(o, o)))
        return out


def _round_trip(name):
    if name not in _cache:
        store = _Store(_fixture(name))
        tables = store.load()
        _cache[name] = (store, tables, r2rml_lite.evaluate(_mapping(), tables, DATA))
    return _cache[name]


def _supertypes(store):
    """rdf:type triples a subtype record gets from its parent's row, which the fixture leaves to inference."""
    from rdflib import RDF, URIRef
    return {(URIRef(DATA + store.path(node)), RDF.type, URIRef(bs.BASE + ancestor))
            for node, name in store.class_of.items() for ancestor in list(store._ancestors(name))[1:]}


# ---------------------------------------------------------------- structure

def test_every_class_has_one_typed_map_and_every_property_is_mapped_once():
    import collections
    from rdflib import URIRef
    g, model, rr = _mapping(), _model(), r2rml_lite.RR
    typed = collections.Counter(str(c) for sm in g.objects(None, rr.subjectMap) for c in g.objects(sm, rr["class"]))
    assert typed == {bs.BASE + name: 1 for name in model["classes"]}, "one typed triples map per class"
    predicates = collections.Counter(str(p) for p in g.objects(None, rr.predicate))
    assert predicates == {s["iri"]: 1 for s in model["properties"]}, "every property mapped exactly once"
    assert len(model["rows"]) == len(model["properties"]) == len(_rows("ontology/core/properties.csv"))
    # A property is written on a map of its own class, whose subject is that class's identifier.
    for triples_map in g.subjects(rr.predicateObjectMap, None):
        subject = str(g.value(g.value(triples_map, rr.subjectMap), rr.template))
        for pom in g.objects(triples_map, rr.predicateObjectMap):
            shape = next(s for s in model["properties"] if URIRef(s["iri"]) == g.value(pom, rr.predicate))
            assert subject.split("/")[0] == model["identity"][shape["class"]]["root"], shape["name"]


def test_every_table_and_column_the_mapping_names_is_in_the_ddl():
    import re
    g, rr = _mapping(), r2rml_lite.RR
    columns = {}
    for a in _rows(bs.ATTRIBUTES):
        columns.setdefault(a["entity"], set()).add(a["attribute"])
    for a in _rows(bs.HUB_ATTRIBUTES):
        columns.setdefault(a["source_table"], set()).add(a["declared_name"])
    for a in _rows(bs.LINK_ATTRIBUTES):
        columns.setdefault(a["source_table"], set()).add(a["attribute"])
    for h in _rows(bm.CORE_HUBS):
        columns.setdefault(h["hub"], set()).update([h["hash_key"]] + h["business_key_columns"].split())
    checked = 0
    for triples_map in g.subjects(None, rr.TriplesMap):
        table = g.value(triples_map, rr.logicalTable)
        name = g.value(table, rr.tableName)
        if name is None:
            name = re.search(r" FROM (\w+)$", str(g.value(table, rr.sqlQuery))).group(1)
        assert str(name) in columns, f"{name} is not a table of the model"
        used = set(re.findall(r"\{(\w+)\}", str(g.value(g.value(triples_map, rr.subjectMap), rr.template))))
        for pom in g.objects(triples_map, rr.predicateObjectMap):
            object_map = g.value(pom, rr.objectMap)
            if g.value(object_map, rr.column) is not None:
                used.add(str(g.value(object_map, rr.column)))
            if g.value(object_map, rr.template) is not None:
                used |= set(re.findall(r"\{(\w+)\}", str(g.value(object_map, rr.template))))
            join = g.value(object_map, rr.joinCondition)
            if join is not None:
                used.add(str(g.value(join, rr.child)))
                parent = g.value(g.value(object_map, rr.parentTriplesMap), rr.logicalTable)
                assert str(g.value(join, rr.parent)) in columns[str(g.value(parent, rr.tableName))], triples_map
        assert used <= columns[str(name)], f"{name}: {sorted(used - columns[str(name)])} are not its columns"
        checked += len(used)
    assert checked > 1500
    # The eight hub columns the DDL writes in mixed case keep their case.
    assert (None, rr.column, __import__("rdflib").Literal("cais_customer_bk_recordID")) in g


def test_identifiers_come_from_the_keys_and_are_never_null():
    model, shapes = _model(), _shapes_model()
    keys = {k["class"]: k for k in shapes["keys"]}
    required = {(s["table"], s["column"]) for s in shapes["properties"] if s["min"] == 1}
    subtypes = 0
    for name, ident in model["identity"].items():
        cls = model["classes"][name]
        if cls["kind"] != "transactional_entity":
            assert ident["columns"][0].endswith("_hk") and len(ident["columns"]) == 1, name
        elif cls["cat_parents"]:
            subtypes += 1
            assert ident["root"] == cls["cat_parents"] and model["maps"][name]["subject"].startswith(ident["root"] + "/")
        else:
            assert ident["columns"] == [s["column"] for s in keys[name]["properties"]], name
            assert all((ident["table"], c) in required for c in ident["columns"]), f"{name}: a nullable identifier"
    # 106 since 2026-12-31: execution_side, order_aggregation and quote_route joined the transactional model.
    assert subtypes == 6 and len(model["identity"]) == len(model["classes"]) == 106


# ---------------------------------------------------------------- the round trip

def test_round_trip_reproduces_every_property_of_every_class():
    store, tables, produced = _round_trip("valid_every_property.ttl")
    expected, extra = store.expected(), _supertypes(store)
    missing = set(expected) - set(produced)
    unexpected = set(produced) - set(expected) - extra
    assert not missing, f"{len(missing)} triples lost, e.g. {sorted(missing)[:3]}"
    assert not unexpected, f"{len(unexpected)} triples invented, e.g. {sorted(unexpected)[:3]}"
    assert len(expected) > 1600 and len(tables) > 100
    # Every property of the ontology went through: the fixture has a record of every class with every column.
    used = {str(p) for _, p, _ in produced}
    assert {s["iri"] for s in store.model["properties"]} <= used


def test_the_round_trip_catches_a_wrong_mapping():
    """Break the mapping in four ways; each must show up as lost or invented triples."""
    import rdflib
    from rdflib import Literal
    store, tables, produced = _round_trip("valid_every_property.ttl")
    expected, rr = store.expected(), r2rml_lite.RR

    def differences(change):
        g = rdflib.Graph()
        for triple in _mapping():
            g.add(triple)
        change(g)
        out = r2rml_lite.evaluate(g, tables, DATA)
        return len(set(expected) - set(out)), len(set(out) - set(expected) - _supertypes(store))

    def swap(old, new, predicate):
        def change(g):
            hits = list(g.subjects(predicate, Literal(old)))
            assert hits, old
            for node in hits:
                g.remove((node, predicate, Literal(old)))
                g.add((node, predicate, Literal(new)))
        return change

    assert differences(lambda g: None) == (0, 0)
    # a property read from the wrong column
    lost, invented = differences(swap("account_number", "account_type", rr.column))
    assert lost == 1 and invented == 1, (lost, invented)
    # a record identified by the wrong column
    lost, invented = differences(swap("Account/{account_id}", "Account/{account_number}", rr.template))
    assert lost > 10 and invented > 10, (lost, invented)
    # a reference that points at the wrong class
    lost, invented = differences(swap("PartyRole/{account_holder_role_id}", "Party/{account_holder_role_id}", rr.template))
    assert lost == 1 and invented == 1, (lost, invented)
    # a join on the wrong column of the reference table
    lost, invented = differences(swap("mic_code", "mic_name", rr.parent))
    assert lost >= 2 and invented == 0, (lost, invented)


def test_round_trip_of_the_required_columns_leaves_the_rest_out():
    store, tables, produced = _round_trip("valid_required_properties_only.ttl")
    expected = store.expected()
    assert set(expected) <= set(produced) and set(produced) - set(expected) <= _supertypes(store)
    # A column that is NULL produces no triple: the optional properties are simply absent.
    optional = {s["iri"] for s in store.model["properties"] if not s["min"]}
    assert optional and not optional & {str(p) for _, p, _ in produced}


def test_what_the_mapping_produces_satisfies_the_shapes():
    import rdflib
    from pyshacl import validate
    shapes, ontology = rdflib.Graph(), rdflib.Graph()
    shapes.parse(REPO / bs.TTL, format="turtle")
    ontology.parse(REPO / "ontology" / "ontology" / "cat-core.ttl", format="turtle")
    for fixture in ("valid_required_properties_only.ttl", "valid_every_property.ttl"):
        produced = _round_trip(fixture)[2]
        conforms, report, _ = validate(produced, shacl_graph=shapes, ont_graph=ontology, inference="none")
        results = list(report.subjects(rdflib.RDF.type, rdflib.URIRef("http://www.w3.org/ns/shacl#ValidationResult")))
        assert conforms and not results, f"{fixture}: {len(results)} results from mapped data"


# ---------------------------------------------------------------- the rules

def test_a_subtype_row_describes_the_same_record_as_its_parent_row():
    from rdflib import RDF, URIRef
    store, tables, produced = _round_trip("valid_required_properties_only.ttl")
    node = next(n for n, c in store.class_of.items() if c == "LegalEntity")
    subject = URIRef(DATA + store.path(node))
    assert str(subject).startswith(DATA + "Party/")
    assert {str(o) for o in produced.objects(subject, RDF.type)} == {bs.BASE + "LegalEntity", bs.BASE + "Party"}
    # Its legal_entity row and its party row carry the same party_id.
    legal = next(r for r in tables["legal_entity"] if r["party_id"] == store.identifier(node)[0])
    assert any(r["party_id"] == legal["party_id"] for r in tables["party"])
    assert (subject, URIRef(bs.BASE + "LegalEntity.entityName"), None) in produced
    assert (subject, URIRef(bs.BASE + "Party.partyType"), None) in produced


def test_a_code_refers_to_every_version_of_itself():
    import copy
    from rdflib import URIRef
    store, tables, _ = _round_trip("valid_required_properties_only.ttl")
    tables = copy.deepcopy(tables)
    mic = tables["ref_mic"][0]
    tables["ref_mic"].append(dict(mic, effective_start_date="2027-06-30"))        # a later version of the same code
    produced = r2rml_lite.evaluate(_mapping(), tables, DATA)
    venue = next(URIRef(DATA + store.path(n)) for n, c in store.class_of.items() if c == "Venue")
    targets = sorted(str(o) for o in produced.objects(venue, URIRef(bs.BASE + "Venue.micCode")))
    assert len(targets) == 2 and all(t.startswith(DATA + "RefMic/") for t in targets), targets
    assert targets[1].endswith("/2027-06-30")
    # A code with no row in the reference table gives no reference at all.
    tables["ref_mic"] = []
    produced = r2rml_lite.evaluate(_mapping(), tables, DATA)
    assert list(produced.objects(venue, URIRef(bs.BASE + "Venue.micCode"))) == []


def test_an_array_column_gives_one_triple_per_element():
    from rdflib import URIRef
    store, tables, produced = _round_trip("valid_every_property.ttl")
    fdid = next(URIRef(DATA + store.path(n)) for n, c in store.class_of.items() if c == "CaisFdid")
    row = next(r for r in tables["sat_cais_fdid_state"] if isinstance(r.get("account_types_array"), list))
    assert len(row["account_types_array"]) == 2
    values = {str(o) for o in produced.objects(fdid, URIRef(bs.BASE + "CaisFdid.accountTypesArray"))}
    assert values == set(row["account_types_array"])
    arrays = [m for m in _model()["maps"].values() if m["explode"]]
    assert len(arrays) == sum(1 for s in store.model["properties"] if s["array"]) == 4


def test_a_link_reaches_an_entity_through_the_core_hub():
    from rdflib import URIRef
    store, tables, produced = _round_trip("valid_required_properties_only.ttl")
    link = next(n for n, c in store.class_of.items() if c == "LinkMultilegOrderLeg")
    instrument = next(n for n, c in store.class_of.items() if c == "Instrument")
    subject = URIRef(DATA + store.path(link))
    assert list(produced.objects(subject, URIRef(bs.BASE + "LinkMultilegOrderLeg.instrumentHk"))) == \
        [URIRef(DATA + store.path(instrument))]
    # The link row holds a hash key, not the instrument's key: the hub row is what ties the two.
    row = tables["link_multileg_order_leg"][0]
    assert row["instrument_hk"].startswith("hk-") and row["instrument_hk"] != store.identifier(instrument)[0]
    assert tables["hub_instrument"][0] == {"instrument_hk": row["instrument_hk"],
                                           "instrument_bk": store.identifier(instrument)[0]}
    model = _model()
    assert sorted(model["auxiliary"]) == ["hub_instrument", "hub_party", "hub_venue"]
    assert sum(1 for r in model["rows"] if r[6] == "core_hub") == 10


def test_the_evidence_the_mapping_rests_on_is_checked():
    real = bm.stated_hub_keys
    # The rule that a hub's business key is an entity's key comes from ddl/dv2/dv2_mapping.md, and is read from it.
    stated = real()
    assert stated["hub_instrument"][:2] == ("instrument", "instrument_id") and stated["hub_party"][:2] == ("party", "party_id")
    line = (REPO / bm.DV2_MAPPING).read_text(encoding="utf-8").splitlines()[stated["hub_venue"][2] - 1]
    assert "hub_venue" in line and "`venue_id`" in line
    try:
        bm.stated_hub_keys = lambda: dict(stated, hub_instrument=("instrument", "isin", 1))
        problems = bm.build()[0]
        assert any("keys hub_instrument on instrument.isin, which is not the key of Instrument" in p for p in problems), problems
        bm.stated_hub_keys = lambda: {k: v for k, v in stated.items() if k != "hub_party"}
        problems = bm.build()[0]
        assert any("no single business key to reach Party through hub_party" in p for p in problems), problems
    finally:
        bm.stated_hub_keys = real
    # The report shows where that rule and the hub's own DDL comment disagree, so it is not hidden.
    report = (REPO / bm.REPORT).read_text(encoding="utf-8")
    assert "ISIN > CUSIP > FIGI > internal" in report and "`instrument.instrument_id`" in report


def test_mapping_kinds_follow_the_keys():
    model = _model()
    kinds = {r[1]: r[6] for r in model["rows"]}
    assert kinds["Account.accountHolderRoleId"] == "template" and kinds["Account.accountId"] == "column"
    assert kinds["Venue.micCode"] == "join" and kinds["MultilegLeg.multilegOrderHk"] == "template"
    assert kinds["LinkOptionEvent.venueHk"] == "core_hub"
    # A foreign key into a subtype table points at the parent's identifier.
    joins = [r for r in model["rows"] if r[6] == "join"]
    assert len(joins) == 8 and all(model["identity"][r[7]]["table"].startswith("ref_") for r in joins)
    loose = [r for r in model["rows"] if "names the table" in r[10]]
    assert [r[1] for r in loose] == ["CollateralAgreement.haircutScheduleRef"]


# ---------------------------------------------------------------- the crosswalks

def _with_table(rel, change):
    real = bm.read_csv
    bm.read_csv = lambda r: change(real(r)) if r == rel else real(r)
    try:
        return bm.build()[0]
    finally:
        bm.read_csv = real


def test_order_types_translate_to_values_the_specification_allows():
    model = _model()
    rows = {r[0]: r for r in model["order_types"]}
    pipeline, _ = bm.bt.seed_rows(*bm.ORDER_TYPE_PIPELINE)
    assert list(rows) == [r[0] for r in pipeline] and len(rows) == 25, "one row per order type the pipeline loads"
    assert model["facts"]["cat_order_types"] == ["CAB", "LMT", "MKT"]
    assert {r[5] for r in rows.values()} <= {"LMT", "MKT"} and model["facts"]["cat_order_types_unused"] == ["CAB"]
    # What the specification states, word for word.
    assert rows["STOP"][5:8] == ["MKT", "STOP", "the specification states it"]
    assert rows["STOP_LIMIT"][5:8] == ["LMT", "STOP", "the specification states it"]
    assert "[VERIFIED] Section 3.5.1, Table 14" in rows["STOP"][9] and "(PDF page 80)" in rows["STOP"][9]
    # The price rule gives a value for every row from the pipeline's requires_price, and is only an inference.
    for r, p in zip(rows.values(), pipeline):
        assert r[4] == ("LMT" if p[5] else "MKT") and "[INFERRED] The pipeline row says" in r[9], r[0]
        assert r[5] == (r[3] or r[4]), r[0]
    assert rows["WITH_OR_WITHOUT"][7] == "price rule only" and "[VERIFIED]" not in rows["WITH_OR_WITHOUT"][9]
    # Where a passage and the rule differ, the passage wins and the difference is recorded.
    assert rows["MARKET_WITH_LEFTOVER_LIMIT"][3:6] == ["MKT", "LMT", "MKT"] and rows["MARKET_WITH_LEFTOVER_LIMIT"][8] == "no"
    assert [c for c, r in rows.items() if r[8] == "no"] == ["MARKET_WITH_LEFTOVER_LIMIT"]


def test_specification_quotes_are_checked_against_the_pinned_pdf():
    quotes = _rows(bm.SPEC_QUOTES)
    for q in quotes:
        assert q["quote"] in bm.spec_page(int(q["pdf_page"])), q["id"]
    problems = _with_table(bm.SPEC_QUOTES, lambda rows: [dict(rows[0], quote="Allowed Values LMT Limit MKT Market STP Stop")] + rows[1:])
    assert any("order_type_values: the quote is not on PDF page 430" in p for p in problems), problems
    problems = _with_table(bm.SPEC_QUOTES, lambda rows: [dict(r, pdf_page="81") if r["id"] == "stop" else r for r in rows])
    assert any("stop: the quote is not on PDF page 81" in p for p in problems), problems
    # A value the table says the specification states must be in the passage it cites.
    problems = _with_table(bm.ORDER_TYPE_EVIDENCE, lambda rows: [dict(r, cat_order_type="LMT") if r["order_type_code"] == "STOP"
                                                               else r for r in rows])
    assert any("STOP: LMT is not in the quoted passage 'stop'" in p for p in problems), problems
    problems = _with_table(bm.ORDER_TYPE_EVIDENCE, lambda rows: [dict(r, cat_order_type="STP", order_type_quote="stop")
                                                               if r["order_type_code"] == "PEGGED" else r for r in rows])
    assert any("PEGGED: STP is not an allowed value of orderType" in p for p in problems), problems
    problems = _with_table(bm.ORDER_TYPE_EVIDENCE, lambda rows: rows + [dict(rows[0], order_type_code="ICEBERG")])
    assert any("ICEBERG is not an order type the pipeline loads" in p for p in problems), problems
    problems = _with_table(bm.ORDER_TYPE_EVIDENCE, lambda rows: [dict(r, note="") if r["reading"] == "implies" else r for r in rows])
    assert any("a reading of the passage needs a note" in p for p in problems), problems


def test_cat_events_per_entity_are_checked_against_the_specification_list():
    model = _model()
    codes = {r["message_type"] for r in _rows(bm.EVENTS)}
    for r in model["events"]:
        assert (r[3] == "yes") == (r[2] in codes), r
        assert r[0] == next(n for n, c in model["classes"].items() if c["ddl_name"] == r[1])
    assert ("OrderRequest", "MEIR") in {(r[0], r[2]) for r in model["events"]}
    assert sorted({r[2] for r in model["events"] if r[3] == "no"}) == ["EOA", "EOC", "EOM"]
    # Codes are matched exactly: CAT event codes are case-sensitive.
    assert not any(r[2] != r[2].upper() for r in model["events"])


def test_fix_tags_are_checked_against_the_model_and_the_pinned_fix_files():
    import collections
    model = _model()
    rows = model["fix_tags"]
    assert len(rows) == len(_rows(bm.FIX_TAG_MAP))
    by_property = {s["name"]: s for s in model["properties"]}
    for r in rows:
        if r[7] == "mapped":
            assert (by_property[r[6]]["table"], by_property[r[6]]["column"]) == (r[4], r[5]), r
        else:
            assert r[6] == "", r
    status = collections.Counter(r[7] for r in rows)
    assert status["mapped"] == 45 and status["the column is not in the model"] == 25, status
    names = {r[0]: r[2] for r in rows}
    assert names["40"] == "the name of this tag in FIX Latest"
    assert names["22"].startswith("the name of this tag in FIX 4.2; FIX Latest calls it SecurityIDSource")
    assert names["728"].startswith("not the name of this tag: FIX Latest calls tag 728 PosReqResult")
    assert sum(1 for v in names.values() if v.startswith("not the name")) == 3


def test_the_report_says_why_cat_fields_are_not_mapped():
    facts = _model()["facts"]
    tables = {t["table"] for t in _rows(bm.TABLES)}
    assert facts["silver_missing"] and not set(facts["silver_missing"]) & tables
    for table, files in facts["silver_missing"].items():
        assert all(f"{{SILVER_DB}}.{table}" in (REPO / f).read_text(encoding="utf-8") for f in files), table
    assert facts["cat_field_rows"] == len(_rows(bm.CAT_FIELD_MAP))
    report = (REPO / bm.REPORT).read_text(encoding="utf-8")
    # Every table the report gives as its reason is one the model says is missing. (Until 2026-12-24 the example
    # checked here was sat_order_event_details, read by a notebook that was retired with the generic event facts.)
    assert "CAT fields are not tied to the ontology yet" in report
    assert all(f"`{table}`" in report for table in facts["silver_missing"])


# ---------------------------------------------------------------- the evaluator

def test_evaluator_encodes_template_values_and_skips_nulls():
    import rdflib
    from rdflib import Literal, URIRef
    from rdflib.namespace import XSD
    assert r2rml_lite.iri_safe("A B/c#d") == "A%20B%2Fc%23d" and r2rml_lite.iri_safe("ab-1._~") == "ab-1._~"
    assert r2rml_lite.expand("T/{a}/{b}", {"a": "x y", "b": 2}) == "T/x%20y/2"
    assert r2rml_lite.expand("T/{a}/{b}", {"a": "x", "b": None}) is None
    g = rdflib.Graph()
    g.parse(data="""
        @prefix rr: <http://www.w3.org/ns/r2rml#> . @prefix ex: <http://x/> . @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        ex:A a rr:TriplesMap ; rr:logicalTable [ rr:tableName "a" ] ;
            rr:subjectMap [ rr:template "A/{id}" ; rr:class ex:Thing ] ;
            rr:predicateObjectMap [ rr:predicate ex:n ; rr:objectMap [ rr:column "n" ; rr:datatype xsd:integer ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:b ; rr:objectMap [ rr:template "B/{b_id}" ; rr:termType rr:IRI ] ] .
    """, format="turtle")
    out = r2rml_lite.evaluate(g, {"a": [{"id": "1", "n": "7", "b_id": None}, {"id": None, "n": "8"}]}, "http://d/")
    assert set(out) == {(URIRef("http://d/A/1"), rdflib.RDF.type, URIRef("http://x/Thing")),
                        (URIRef("http://d/A/1"), URIRef("http://x/n"), Literal("7", datatype=XSD.integer))}
    g.parse(data='@prefix rr: <http://www.w3.org/ns/r2rml#> . <http://x/Q> a rr:TriplesMap ; '
                 'rr:logicalTable [ rr:sqlQuery "SELECT * FROM a JOIN b" ] ; rr:subjectMap [ rr:template "Q/{id}" ] .',
            format="turtle")
    try:
        r2rml_lite.evaluate(g, {}, "http://d/")
        raise AssertionError("an unknown query must be refused, not skipped")
    except ValueError:
        pass


def test_committed_files_are_current():
    code, out = _quiet(bm.main, ["--check"])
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
