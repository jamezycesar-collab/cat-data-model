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
  - An unsatisfiable class that is a known defect of a vendored import is
    reported but does not fail; any other unsatisfiable class still does.
  - When the complete reasoner outruns its budget, the schema axioms are still
    checked with it, and Konclude (if installed) completes the check; without
    Konclude that is a warning locally and a failure under --strict.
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
# A vendored file with a defect of its own: base:Broken cannot have instances.
VENDORED_BASE_UNSAT = VENDORED_BASE_DISJOINT + """
base:Broken a owl:Class ; rdfs:subClassOf base:Thing, base:Other .
"""
BROKEN_IRI = "https://example.org/base#Broken"
# A CAT class placed under the upstream defect is a new unsatisfiable class.
UNDER_BROKEN = IMPORTS_UPPER + """
ex:Inherits a owl:Class ; rdfs:subClassOf base:Broken .
"""

# Stand-ins for the Konclude binary: same command line, same output conventions.
FAKE_KONCLUDE_OK = """#!/bin/sh
out=""
while [ $# -gt 0 ]; do [ "$1" = "-o" ] && out="$2"; shift; done
[ -n "$out" ] && echo '<Ontology></Ontology>' > "$out"
echo "{info} 00:00:00:000 >> Ontology 'x' is consistent."
"""
# What the real one does when it cannot read its input: an error line, then
# "consistent" and exit code 0.
FAKE_KONCLUDE_UNREADABLE = """#!/bin/sh
echo "{error} 00:00:00:000 >> All parsers failed for 'x'."
echo "{info} 00:00:00:000 >> Ontology 'x' is consistent."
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


@contextlib.contextmanager
def _konclude(script):
    """Use a stand-in Konclude with this shell script, or none at all if script is None."""
    real = vo.konclude_bin
    with tempfile.TemporaryDirectory() as tmp:
        path = None
        if script is not None:
            path = os.path.join(tmp, "Konclude")
            Path(path).write_text(script)
            os.chmod(path, 0o755)
        vo.konclude_bin = lambda: path
        try:
            yield
        finally:
            vo.konclude_bin = real


@contextlib.contextmanager
def _hermit_never_finishes_on_everything():
    """Make HermiT time out on the full closure only, as it does on all of FIBO."""
    real = vo.reason

    def fake(path, reasoner, timeout):
        if reasoner == "hermit" and path.endswith("full.nt"):
            return "timeout", []
        return real(path, reasoner, timeout)
    vo.reason = fake
    try:
        yield
    finally:
        vo.reason = real


def _known_issues(root, iris):
    """Write ontology/imports/known_issues.json listing these classes as unsatisfiable upstream."""
    import json
    path = Path(root) / "ontology" / "imports" / "known_issues.json"
    path.write_text(json.dumps({"unsatisfiable_classes": {iri: "test" for iri in iris}}))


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
    with tempfile.TemporaryDirectory() as tmp, _konclude(None):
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


def test_schema_axioms_are_checked_when_the_complete_reasoner_cannot_finish():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp, _konclude(None), _hermit_never_finishes_on_everything():
        root = _tree(tmp, ontology=VALID_ONTOLOGY)
        code, out = _run(root)
        assert code == 0, out
        assert "reasoner (HermiT, schema axioms only): consistent, 0 unsatisfiable classes" in out, out
        assert "[warn]" in out and "HermiT passed on the schema axioms" in out, out
        assert "Konclude is not installed" in out, out
        code, out = _run(root, strict=True)
        assert code == 1, out
        assert "Konclude is not installed" in out, out


def test_schema_only_run_still_catches_what_elk_cannot():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp, _konclude(None), _hermit_never_finishes_on_everything():
        code, out = _run(_tree(tmp, ontology=UNSAT_NEEDS_DL))
        assert code == 1, out
        assert "OWL (HermiT, schema axioms only): 1 unsatisfiable class(es)" in out and "OnlyOrders" in out, out


def test_konclude_completes_the_check_when_the_complete_reasoner_cannot_finish():
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp, _konclude(FAKE_KONCLUDE_OK), \
            _hermit_never_finishes_on_everything():
        code, out = _run(_tree(tmp, ontology=VALID_ONTOLOGY), strict=True)
        assert code == 0, out
        assert "reasoner (Konclude, consistency): consistent" in out, out
        assert "reasoner (Konclude, classification): consistent" in out, out
        assert "Konclude completed the check on everything instead" in out, out
        assert "[warn] OWL" not in out, out


def test_konclude_error_lines_are_not_a_pass():
    # Konclude prints "consistent" and exits 0 even when it read nothing.
    _need_owl_tools()
    with tempfile.TemporaryDirectory() as tmp, _konclude(FAKE_KONCLUDE_UNREADABLE), \
            _hermit_never_finishes_on_everything():
        code, out = _run(_tree(tmp, ontology=VALID_ONTOLOGY), strict=True)
        assert code == 1, out
        assert "Konclude could not take over" in out and "All parsers failed" in out, out


def test_real_konclude_agrees_when_installed():
    _need_owl_tools()
    if not vo.konclude_bin():
        if os.environ.get("CAT_REQUIRE_KONCLUDE"):
            raise AssertionError("Konclude is required here but is not installed")
        raise Skip("Konclude is not installed (Linux x86-64 only)")
    with tempfile.TemporaryDirectory() as tmp, _hermit_never_finishes_on_everything():
        code, out = _run(_tree(tmp, ontology=VALID_ONTOLOGY), strict=True)
        assert code == 0, out
        assert "Konclude completed the check on everything instead" in out, out
    with tempfile.TemporaryDirectory() as tmp, _hermit_never_finishes_on_everything():
        code, out = _run(_tree(tmp, ontology=UNSATISFIABLE), strict=True)
        assert code == 1, out
        assert "Impossible" in out, out


def test_konclude_input_is_prepared():
    with tempfile.TemporaryDirectory() as tmp:
        src, dst = os.path.join(tmp, "in.ofn"), os.path.join(tmp, "out.ofn")
        Path(src).write_text(
            "Declaration(AnnotationProperty(<https://example.org/note>))\n"
            "Declaration(Class(<https://example.org/A>))\n"
            "DataPropertyRange(<https://example.org/at> xsd:dateTimeStamp)\n")
        vo.prepare_for_konclude(src, dst)
        out = Path(dst).read_text()
        assert "AnnotationProperty" not in out and "dateTimeStamp" not in out, out
        assert "Declaration(Class(<https://example.org/A>))" in out, out
        assert "DataPropertyRange(<https://example.org/at> xsd:dateTime)" in out, out


def test_known_upstream_unsatisfiable_class_is_tolerated():
    _need_owl_tools()
    chain = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE_UNSAT}
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, ontology=IMPORTS_UPPER, vendored=chain)
        code, out = _run(root, strict=True)
        assert code == 1 and "Broken" in out, out          # not listed: it fails
        _known_issues(root, [BROKEN_IRI])
        code, out = _run(root, strict=True)
        assert code == 0, out
        assert "1 unsatisfiable class(es), all known defects of the vendored imports" in out, out


def test_new_unsatisfiable_class_fails_despite_known_ones():
    _need_owl_tools()
    chain = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE_UNSAT}
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, ontology=UNDER_BROKEN, vendored=chain)
        _known_issues(root, [BROKEN_IRI])
        code, out = _run(root)
        assert code == 1, out
        failed = [ln for ln in out.splitlines() if "[FAIL]" in ln]
        assert any("1 unsatisfiable class(es)" in ln and "Inherits" in ln and "1 known defect(s)" in ln
                   for ln in failed), out


def test_known_issue_that_no_longer_applies_is_flagged():
    _need_owl_tools()
    chain = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE}
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, ontology=IMPORTS_UPPER, vendored=chain)
        _known_issues(root, ["https://example.org/base#Thing", "https://example.org/base#NotInThisClosure"])
        code, out = _run(root)
        assert code == 0, out
        assert "base#Thing as unsatisfiable, but it is satisfiable now" in out, out
        assert "NotInThisClosure" not in out, out


def test_unreadable_known_issues_file_fails():
    _need_owl_tools()
    chain = {"external/upper.ttl": VENDORED_UPPER, "external/base.ttl": VENDORED_BASE}
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, ontology=IMPORTS_UPPER, vendored=chain)
        (Path(root) / "ontology" / "imports" / "known_issues.json").write_text("{ not json")
        code, out = _run(root)
        assert code == 1 and "known_issues.json is not readable" in out, out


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


# A violation where the order has no id, a warning where its venue is not one of the listed codes.
# The list is a node shape reached through sh:node, so a bad code produces a nested sh:detail result.
SHAPES_WITH_WARNING = PREFIXES + """
ex:VenueCode a sh:NodeShape ; sh:in ( "XNYS" "XNAS" ) .
ex:OrderShape a sh:NodeShape ;
    sh:targetClass ex:Order ;
    sh:property [ sh:path ex:orderId ; sh:minCount 1 ; sh:datatype xsd:string ] ;
    sh:property [ sh:path ex:venue ; sh:node ex:VenueCode ; sh:severity sh:Warning ] .
"""
WARNING_ONLY_DATA = PREFIXES + 'ex:order4 a ex:Order ; ex:orderId "A-4" ; ex:venue "XXXX" .\n'
WARNING_AND_VIOLATION_DATA = PREFIXES + 'ex:order5 a ex:Order ; ex:venue "XXXX" .\n'
CLEAN_DATA = PREFIXES + 'ex:order6 a ex:Order ; ex:orderId "A-6" ; ex:venue "XNYS" .\n'


def test_shacl_warning_fixture_must_warn_and_not_violate():
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES_WITH_WARNING,
                     fixtures={"valid_orders.ttl": CLEAN_DATA, "invalid_orders.ttl": WARNING_AND_VIOLATION_DATA,
                               "warning_venue.ttl": WARNING_ONLY_DATA})
        code, out = _run(root)
        assert code == 0, out
        assert "1 valid fixture(s) conform, 1 invalid fixture(s) rejected, 1 warning fixture(s) warn only" in out, out
    for data, why in ((WARNING_AND_VIOLATION_DATA, "1 violation(s), 1 warning(s)"), (CLEAN_DATA, "0 violation(s), 0 warning(s)")):
        with tempfile.TemporaryDirectory() as tmp, _no_java():
            root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES_WITH_WARNING,
                         fixtures={"valid_orders.ttl": CLEAN_DATA, "warning_venue.ttl": data})
            code, out = _run(root)
            assert code == 1, out
            assert "warning fixture must raise a warning and no violation: warning_venue.ttl" in out and why in out, out


def test_shacl_a_warning_is_not_enough_to_reject_and_too_much_to_conform():
    # A valid fixture must raise nothing at all, and an invalid one must raise a violation.
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES_WITH_WARNING,
                     fixtures={"valid_orders.ttl": WARNING_ONLY_DATA})
        code, out = _run(root)
        assert code == 1 and "valid fixture did not conform: valid_orders.ttl (1 warning(s))" in out, out
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=SHAPES_WITH_WARNING,
                     fixtures={"valid_orders.ttl": CLEAN_DATA, "invalid_orders.ttl": WARNING_ONLY_DATA})
        code, out = _run(root)
        assert code == 1 and "invalid fixture was not rejected: invalid_orders.ttl" in out, out


def test_shacl_a_range_in_the_ontology_does_not_excuse_a_wrong_reference():
    # ex:placedBy has range ex:Party. With RDFS inference whatever it points at would become a Party
    # and sh:class could never fail. The order below points at another order.
    ontology = VALID_ONTOLOGY + "ex:placedBy a owl:ObjectProperty ; rdfs:domain ex:Order ; rdfs:range ex:Party .\n"
    shapes = PREFIXES + """
ex:OrderShape a sh:NodeShape ;
    sh:targetClass ex:Order ;
    sh:property [ sh:path ex:placedBy ; sh:class ex:Party ] .
"""
    wrong = PREFIXES + "ex:order7 a ex:Order ; ex:placedBy ex:order8 .\nex:order8 a ex:Order .\n"
    right = PREFIXES + "ex:order9 a ex:Order ; ex:placedBy ex:firm1 .\nex:firm1 a ex:LegalEntity .\n"
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=ontology, shapes=shapes,
                     fixtures={"valid_reference.ttl": right, "invalid_reference.ttl": wrong})
        code, out = _run(root)
        assert code == 0, out
        assert "1 valid fixture(s) conform, 1 invalid fixture(s) rejected" in out, out


def test_shacl_a_long_value_list_is_checked_quickly_and_still_enforced():
    import time
    codes = " ".join(f'"C{i:05d}"' for i in range(4000))
    shapes = PREFIXES + f"""
ex:OrderShape a sh:NodeShape ;
    sh:targetClass ex:Order ;
    sh:property [ sh:path ex:orderId ; sh:in ( {codes} ) ] .
"""
    with tempfile.TemporaryDirectory() as tmp, _no_java():
        root = _tree(tmp, ontology=VALID_ONTOLOGY, shapes=shapes,
                     fixtures={"valid_orders.ttl": PREFIXES + 'ex:order10 a ex:Order ; ex:orderId "C03999" .\n',
                               "invalid_orders.ttl": PREFIXES + 'ex:order11 a ex:Order ; ex:orderId "C04000" .\n'})
        started = time.time()
        code, out = _run(root)
        assert code == 0, out
        assert "1 valid fixture(s) conform, 1 invalid fixture(s) rejected" in out, out
        assert time.time() - started < 60, "a long sh:in list must not make the well-formedness check quadratic"


def test_shacl_a_malformed_value_list_fails():
    import rdflib
    from rdflib import RDF, Literal, Namespace
    sh = Namespace("http://www.w3.org/ns/shacl#")
    g = rdflib.Graph()
    g.parse(data=SHAPES_WITH_WARNING, format="turtle")
    copy, problems = vo.shapes_for_wellformedness_check(g)
    assert problems == [] and len(copy) == len(g), "a short, well-formed list is passed through unchanged"
    head = next(g.objects(None, sh["in"]))
    g.add((head, RDF.first, Literal("a second first")))
    _, problems = vo.shapes_for_wellformedness_check(g)
    assert problems and "not a well-formed RDF list" in problems[0], problems
    # A long list is cut for the SHACL shapes for SHACL, and only in the copy.
    long_list = rdflib.Graph()
    long_list.parse(data=PREFIXES + "ex:S a sh:NodeShape ; sh:in ( " + " ".join(f'"{i}"' for i in range(500)) + " ) .", format="turtle")
    before = len(long_list)
    copy, problems = vo.shapes_for_wellformedness_check(long_list)
    assert problems == [] and len(long_list) == before
    assert len(list(copy.subjects(RDF.first, None))) == vo.LONG_LIST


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
