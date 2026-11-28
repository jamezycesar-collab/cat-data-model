"""
Regression tests for scripts/validate_ontology.py (the push gate / CI validator).

Each test builds a throwaway ontology tree in a temp dir and runs the validator
against it with --root. They cover the failure modes that would otherwise only
show up once the real ontology exists:

  - owlready2 cannot read Turtle; the validator must convert via rdflib rather
    than crash on the first .ttl file.
  - A machine without Java must warn locally and fail under --strict, not
    block every push with a reasoner error.
  - owl:imports must resolve, transitively, to vendored and checksummed files;
    an import that is not vendored, or a vendored file that was edited, fails.
  - Malformed Turtle, an OWL 2 DL profile violation, unsatisfiable classes, an
    inconsistent ontology, malformed shapes, a non-conforming valid fixture and
    a conforming invalid fixture must each fail with a clear message.

Tests that need the OWL tools (Java plus the pinned ROBOT jar, see
scripts/fetch_tools.py) are skipped when either is missing, except in CI
(CI=true), where a missing tool is a test failure.

Run: python3 scripts/test_validate_ontology.py
"""
import contextlib
import io
import os
import sys
import tempfile
from pathlib import Path

# Make the sibling modules importable when run directly.
sys.path.insert(0, str(Path(__file__).parent))
import validate_ontology as vo  # noqa: E402
import vendor_imports  # noqa: E402

REPO = Path(__file__).resolve().parents[1]

PREFIXES = """\
@prefix owl:  <http://www.w3.org/2002/07/owl#> .
@prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix sh:   <http://www.w3.org/ns/shacl#> .
@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
@prefix ex:   <https://example.org/cat-test#> .
@prefix up:   <https://example.org/upper#> .
@prefix base: <https://example.org/base#> .
"""

VALID_ONTOLOGY = PREFIXES + """
<https://example.org/cat-test> a owl:Ontology .
ex:Party a owl:Class .
ex:LegalEntity a owl:Class ; rdfs:subClassOf ex:Party .
ex:Order a owl:Class ; owl:disjointWith ex:Party .
ex:MarketOrder a owl:Class ; rdfs:subClassOf ex:Order .
ex:orderId a owl:DatatypeProperty ; rdfs:domain ex:Order ; rdfs:range xsd:string .
"""

# ex:Impossible is a subclass of two disjoint classes -> unsatisfiable.
UNSATISFIABLE = VALID_ONTOLOGY + """
ex:Impossible a owl:Class ; rdfs:subClassOf ex:Order, ex:Party .
"""

# An individual typed with two disjoint classes -> the whole ontology is inconsistent.
INCONSISTENT = VALID_ONTOLOGY + """
ex:thing1 a owl:NamedIndividual, ex:Order, ex:Party .
"""

# One IRI used as both an object property and a datatype property is not OWL 2 DL.
NOT_OWL_DL = VALID_ONTOLOGY + """
ex:mixed a owl:ObjectProperty, owl:DatatypeProperty .
"""

# The pattern OMG Commons uses for its Text datatype. rdf:langString is RDF 1.1,
# newer than the OWL 2 datatype map; the validator must accept ontologies using it.
USES_LANG_STRING = VALID_ONTOLOGY + """
ex:Text a rdfs:Datatype ;
    owl:equivalentClass [ a rdfs:Datatype ; owl:unionOf ( rdf:langString xsd:string ) ] .
rdf:langString a rdfs:Datatype .
ex:note a owl:DatatypeProperty ; rdfs:range ex:Text .
"""

# Valid xsd:dateTime with microsecond precision (FIBO has one); older HermiT
# builds reject anything finer than milliseconds.
MICROSECONDS = VALID_ONTOLOGY + """
ex:placedAt a owl:DatatypeProperty ; rdfs:range xsd:dateTime .
ex:o1 a owl:NamedIndividual, ex:Order ;
    ex:placedAt "2027-01-16T12:17:04.161001"^^xsd:dateTime .
"""

# Unsatisfiable only through a universal restriction, which is outside what ELK
# reasons with: every ex:hasParty value must be an Order, one must be a Party,
# and Order and Party are disjoint. Only the complete reasoner finds it.
UNSAT_NEEDS_DL = VALID_ONTOLOGY + """
ex:hasParty a owl:ObjectProperty .
ex:OnlyOrders a owl:Class ;
    rdfs:subClassOf [ a owl:Restriction ; owl:onProperty ex:hasParty ; owl:allValuesFrom ex:Order ] ,
                    [ a owl:Restriction ; owl:onProperty ex:hasParty ; owl:someValuesFrom ex:Party ] .
"""

# A vendored file with a profile violation of its own: an annotation property
# that is used but never declared.
VENDORED_BASE_UNDECLARED = """\
@prefix owl:  <http://www.w3.org/2002/07/owl#> .
@prefix base: <https://example.org/base#> .
<https://example.org/base> a owl:Ontology .
base:Thing a owl:Class ; base:undeclaredNote "used but never declared" .
"""

MALFORMED = PREFIXES + """
ex:Party a owl:Class
ex:Broken a a a .
"""

# A two-level vendored chain: cat-test imports upper, upper imports base.
IMPORTS_UPPER = VALID_ONTOLOGY + """
<https://example.org/cat-test> owl:imports <https://example.org/upper> .
ex:Order rdfs:subClassOf up:Agreement .
"""
VENDORED_UPPER = PREFIXES + """
<https://example.org/upper> a owl:Ontology ;
    owl:versionIRI <https://example.org/2026/upper> ;
    owl:imports <https://example.org/base> .
up:Agreement a owl:Class ; rdfs:subClassOf base:Thing .
"""
VENDORED_BASE = PREFIXES + """
<https://example.org/base> a owl:Ontology .
base:Thing a owl:Class .
"""
# Disjointness declared two imports away makes ex:Party/ex:Order clash visible
# only if the transitive closure is actually reasoned over.
VENDORED_BASE_DISJOINT = VENDORED_BASE + """
base:Other a owl:Class ; owl:disjointWith base:Thing .
"""
UNSAT_VIA_IMPORT = IMPORTS_UPPER + """
ex:Clash a owl:Class ; rdfs:subClassOf ex:Order, base:Other .
"""

IMPORTS_REAL_FIBO = VALID_ONTOLOGY + """
<https://example.org/cat-test> owl:imports
    <https://spec.edmcouncil.org/fibo/ontology/FND/Relations/Relations/> .
"""

SHAPES = PREFIXES + """
ex:OrderShape a sh:NodeShape ;
    sh:targetClass ex:Order ;
    sh:property [ sh:path ex:orderId ; sh:minCount 1 ; sh:datatype xsd:string ] .
"""

# sh:minCount must be an integer; SHACL-SHACL rejects this shapes graph.
MALFORMED_SHAPES = PREFIXES + """
ex:OrderShape a sh:NodeShape ;
    sh:targetClass ex:Order ;
    sh:property [ sh:path ex:orderId ; sh:minCount "one" ] .
"""

CONFORMING_DATA = PREFIXES + """
ex:order1 a ex:Order ; ex:orderId "A-1" .
"""

NONCONFORMING_DATA = PREFIXES + """
ex:order2 a ex:Order .
"""

# Typed only as the subclass: it violates OrderShape only if the ontology's
# class hierarchy is taken into account.
NONCONFORMING_SUBCLASS_DATA = PREFIXES + """
ex:order3 a ex:MarketOrder .
"""


class Skip(Exception):
    """Raised by a test that cannot run in this environment."""


def _tree(tmp, ontology=None, shapes=None, fixtures=None, vendored=None):
    """Write an ontology/ tree under tmp.

    fixtures is {filename: turtle}; vendored is {relative path: turtle} under
    ontology/imports/, indexed into a manifest.
    """
    root = Path(tmp)
    if ontology is not None:
        d = root / "ontology" / "ontology"
        d.mkdir(parents=True)
        (d / "cat.ttl").write_text(ontology)
    if shapes is not None:
        d = root / "ontology" / "shapes"
        d.mkdir(parents=True)
        (d / "shapes.ttl").write_text(shapes)
    for name, text in (fixtures or {}).items():
        d = root / "ontology" / "validation" / "sample_data"
        d.mkdir(parents=True, exist_ok=True)
        (d / name).write_text(text)
    if vendored is not None:
        for rel, text in vendored.items():
            p = root / "ontology" / "imports" / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(text)
        with contextlib.redirect_stderr(io.StringIO()):
            assert vendor_imports.main(["index", "--root", str(root)]) == 0
    return str(root)


def _run(root, strict=False):
    """Run the validator; return (exit_code, stderr_text)."""
    argv = ["--root", root] + (["--strict"] if strict else [])
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        code = vo.main(argv)
    return code, err.getvalue()


@contextlib.contextmanager
def _no_java():
    """Pretend no Java runtime is installed."""
    real = vo.java_available
    vo.java_available = lambda: False
    try:
        yield
    finally:
        vo.java_available = real


@contextlib.contextmanager
def _no_robot():
    """Pretend the ROBOT jar has not been fetched."""
    real = vo.robot_jar
    vo.robot_jar = lambda: None
    try:
        yield
    finally:
        vo.robot_jar = real


def _need_owl_tools():
    missing = [name for name, ok in (("Java runtime", vo.java_available()),
                                     ("ROBOT jar", bool(vo.robot_jar()))) if not ok]
    if not missing:
        return
    if os.environ.get("CI"):
        raise AssertionError(f"no {' or '.join(missing)} in CI; the OWL tests cannot run")
    raise Skip(f"no {' or '.join(missing)}")


CHAIN = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE}


# --- syntax, tooling ---------------------------------------------------------

def test_no_ttl_is_a_noop():
    with tempfile.TemporaryDirectory() as tmp:
        for strict in (False, True):
            code, out = _run(tmp, strict=strict)
            assert code == 0, out
            assert "nothing to validate" in out, out


def test_turtle_ontology_loads_without_java():
    # The original validator crashed here: owlready2 cannot parse Turtle.
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        code, out = _run(_tree(tmp, ontology=VALID_ONTOLOGY))
        assert code == 0, out
        assert "Turtle parse error" not in out, out
        assert "no working Java runtime" in out, out
        assert "PASSED with warnings" in out, out


def test_missing_java_fails_strict():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        code, out = _run(_tree(tmp, ontology=VALID_ONTOLOGY), strict=True)
        assert code == 1, out
        assert "[FAIL] OWL profile + reasoner skipped: no working Java runtime" in out, out


def test_missing_robot_warns_locally_and_fails_strict():
    if not vo.java_available():
        raise Skip("no Java runtime")
    with tempfile.TemporaryDirectory() as tmp, _no_robot():
        root = _tree(tmp, ontology=VALID_ONTOLOGY)
        code, out = _run(root)
        assert code == 0, out
        assert "[warn] OWL profile + reasoner skipped: ROBOT not found" in out, out
        code, out = _run(root, strict=True)
        assert code == 1, out
        assert "[FAIL] OWL profile + reasoner skipped: ROBOT not found" in out, out


def test_malformed_turtle_fails_cleanly():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        code, out = _run(_tree(tmp, ontology=MALFORMED))
        assert code == 1, out
        assert "Turtle parse error in cat.ttl" in out, out
        assert "Traceback" not in out, out


# --- imports -----------------------------------------------------------------

def test_vendored_imports_resolve_transitively():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        code, out = _run(_tree(tmp, ontology=IMPORTS_UPPER, vendored=CHAIN))
        assert code == 0, out
        assert "2 vendored ontologies in the closure" in out, out


def test_import_by_version_iri_resolves():
    by_version = IMPORTS_UPPER.replace("owl:imports <https://example.org/upper>",
                                       "owl:imports <https://example.org/2026/upper>")
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        code, out = _run(_tree(tmp, ontology=by_version, vendored=CHAIN))
        assert code == 0, out
        assert "2 vendored ontologies in the closure" in out, out


def test_unvendored_import_fails_in_both_modes():
    for strict in (False, True):
        with tempfile.TemporaryDirectory() as tmp, _no_java():
            root = _tree(tmp, ontology=IMPORTS_UPPER,
                         vendored={"external/upper.ttl": VENDORED_UPPER})
            code, out = _run(root, strict=strict)
            assert code == 1, out
            assert "Imports: https://example.org/base is not vendored" in out, out


def test_import_without_manifest_fails():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        code, out = _run(_tree(tmp, ontology=IMPORTS_UPPER))
        assert code == 1, out
        assert "manifest.json is missing" in out, out


def test_edited_vendored_file_fails():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=IMPORTS_UPPER, vendored=CHAIN)
        path = Path(root) / "ontology" / "imports" / "external" / "base.ttl"
        path.write_text(path.read_text() + "\nbase:Sneaky a owl:Class .\n")
        code, out = _run(root)
        assert code == 1, out
        assert "external/base.ttl does not match its manifest checksum" in out, out


def test_real_vendored_fibo_module_resolves():
    # Resolution against the repository's real ontology/imports/ (no Java needed).
    if not (REPO / "ontology" / "imports" / "manifest.json").exists():
        raise Skip("no vendored imports in this checkout")
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=IMPORTS_REAL_FIBO)
        os.symlink(REPO / "ontology" / "imports", Path(root) / "ontology" / "imports")
        code, out = _run(root)
        assert code == 0, out
        assert "vendored ontologies in the closure, all checksums match" in out, out


# --- OWL 2 DL profile and reasoners (need Java + ROBOT) ----------------------

def test_reasoner_accepts_consistent_ontology():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=VALID_ONTOLOGY), strict=True)
        assert code == 0, out
        assert "OWL 2 DL profile: in profile" in out, out
        assert "reasoner (ELK): consistent, 0 unsatisfiable classes" in out, out
        assert "reasoner (HermiT, complete OWL 2 DL): consistent, 0 unsatisfiable classes" in out, out


def test_lang_string_datatype_is_accepted():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=USES_LANG_STRING), strict=True)
        assert code == 0, out
        assert "reasoner (HermiT, complete OWL 2 DL): consistent" in out, out


def test_datetime_with_microseconds_is_accepted():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=MICROSECONDS), strict=True)
        assert code == 0, out
        assert "reasoner (HermiT, complete OWL 2 DL): consistent" in out, out


def test_complete_reasoner_catches_what_elk_cannot():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=UNSAT_NEEDS_DL))
        assert code == 1, out
        assert "reasoner (ELK): consistent" in out, out
        assert "OWL (HermiT, complete OWL 2 DL): 1 unsatisfiable class(es)" in out, out
        assert "OnlyOrders" in out, out


def test_complete_reasoner_over_budget_warns_locally_and_fails_strict():
    # A budget no JVM can meet stands in for a closure too large to finish in time.
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, ontology=VALID_ONTOLOGY)
        for strict, expected in ((False, 0), (True, 1)):
            argv = ["--root", root, "--dl-budget", "0.01"] + (["--strict"] if strict else [])
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = vo.main(argv)
            out = err.getvalue()
            assert code == expected, out
            assert "reasoner (ELK): consistent" in out, out
            assert "did not finish within 0.01 s; ELK passed" in out, out


def test_profile_violation_inside_a_vendored_import_is_tolerated():
    _need_owl_tools()
    chain = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE_UNDECLARED}
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=IMPORTS_UPPER, vendored=chain), strict=True)
        assert code == 0, out
        assert "violation(s) already present in the vendored imports" in out, out
        assert "no violations from the CAT ontology" in out, out


def test_own_profile_violation_fails_even_when_imports_have_some():
    _need_owl_tools()
    chain = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE_UNDECLARED}
    own = IMPORTS_UPPER + "\nex:mixed a owl:ObjectProperty, owl:DatatypeProperty .\n"
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=own, vendored=chain))
        assert code == 1, out
        failed = [ln for ln in out.splitlines() if "[FAIL]" in ln]
        assert any("profile violation" in ln and "mixed" in ln for ln in failed), out
        assert not any("undeclaredNote" in ln for ln in failed), out


def test_profile_violation_fails():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=NOT_OWL_DL))
        assert code == 1, out
        assert "OWL 2 DL profile violation" in out, out


def test_reasoner_rejects_unsatisfiable_class():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=UNSATISFIABLE))
        assert code == 1, out
        assert "unsatisfiable class" in out and "Impossible" in out, out


def test_reasoner_rejects_inconsistent_ontology():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=INCONSISTENT))
        assert code == 1, out
        assert "ontology is inconsistent" in out, out


def test_reasoner_sees_axioms_from_transitive_imports():
    # ex:Clash is only unsatisfiable because of a disjointness two imports away.
    _need_owl_tools()
    chain = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE_DISJOINT}
    with tempfile.TemporaryDirectory() as tmp:
        code, out = _run(_tree(tmp, ontology=UNSAT_VIA_IMPORT, vendored=chain))
        assert code == 1, out
        assert "unsatisfiable class" in out and "Clash" in out, out


def test_real_vendored_fibo_module_validates():
    # Profile check, ELK and HermiT over real FIBO content and everything it imports.
    if not (REPO / "ontology" / "imports" / "manifest.json").exists():
        raise Skip("no vendored imports in this checkout")
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, ontology=IMPORTS_REAL_FIBO)
        os.symlink(REPO / "ontology" / "imports", Path(root) / "ontology" / "imports")
        code, out = _run(root, strict=True)
        assert code == 0, out
        assert "OWL 2 DL profile:" in out and "profile violation" not in out, out
        assert "reasoner (HermiT, complete OWL 2 DL): consistent, 0 unsatisfiable classes" in out, out


# --- SHACL -------------------------------------------------------------------

def test_shacl_valid_conforms_and_invalid_is_rejected():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES,
                     fixtures={"valid_orders.ttl": CONFORMING_DATA,
                               "invalid_orders.ttl": NONCONFORMING_DATA})
        code, out = _run(root)
        assert code == 0, out
        assert "1 valid fixture(s) conform, 1 invalid fixture(s) rejected" in out, out


def test_shacl_nonconforming_valid_fixture_fails():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES,
                     fixtures={"valid_orders.ttl": NONCONFORMING_DATA})
        code, out = _run(root)
        assert code == 1, out
        assert "valid fixture did not conform: valid_orders.ttl" in out, out


def test_shacl_conforming_invalid_fixture_fails():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES,
                     fixtures={"invalid_orders.ttl": CONFORMING_DATA})
        code, out = _run(root)
        assert code == 1, out
        assert "invalid fixture was not rejected: invalid_orders.ttl" in out, out


def test_shacl_uses_the_ontology_class_hierarchy():
    # ex:order3 is only an ex:Order through rdfs:subClassOf in the ontology.
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES,
                     fixtures={"invalid_subclass.ttl": NONCONFORMING_SUBCLASS_DATA})
        code, out = _run(root)
        assert code == 0, out
        assert "1 invalid fixture(s) rejected" in out, out


def test_malformed_shapes_fail():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=MALFORMED_SHAPES,
                     fixtures={"valid_orders.ttl": CONFORMING_DATA})
        code, out = _run(root)
        assert code == 1, out
        assert "shapes are not valid SHACL" in out, out


def test_missing_negative_fixtures_is_a_warning():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES,
                     fixtures={"valid_orders.ttl": CONFORMING_DATA})
        code, out = _run(root)
        assert code == 0, out
        assert "no invalid fixtures" in out, out


if __name__ == "__main__":
    tests = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    failed = skipped = 0
    for t in tests:
        try:
            t()
            print(f"  PASS  {t.__name__}")
        except Skip as e:
            skipped += 1
            print(f"  SKIP  {t.__name__}: {e}")
        except AssertionError as e:
            failed += 1
            print(f"  FAIL  {t.__name__}: {e}")
    print()
    print(f"{len(tests) - failed - skipped}/{len(tests)} tests passed, {skipped} skipped")
    sys.exit(1 if failed else 0)
