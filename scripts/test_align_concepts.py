"""
Tests for scripts/align_concepts.py (the P1 alignment checker).

They cover what the checker must catch in the hand-written table (a target
that is not in a vendored file, a concept missing from or foreign to the
scope, a match kind without the target it needs), that the committed files
are current, and that the reasoner probe has teeth: an alignment that puts a
role under a party must fail.

The probe test needs Java and the pinned ROBOT jar; it is skipped locally when
either is missing and fails in CI (CI=true) instead of skipping.

Run: python3 scripts/test_align_concepts.py
"""
import contextlib
import csv
import io
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import align_concepts as ac  # noqa: E402
import validate_ontology as vo  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
PARTY = "https://www.omg.org/spec/Commons/PartiesAndSituations/Party"
PARTY_ROLE = "https://www.omg.org/spec/Commons/PartiesAndSituations/PartyRole"
SCOPE = [{"concept": "a", "kind": "transactional_entity", "area": "party"},
         {"concept": "b", "kind": "transactional_entity", "area": "party"}]


class Skip(Exception):
    """Raised by a test that cannot run in this environment."""


def _row(concept, match, target="", rationale="because"):
    return {"concept": concept, "match": match, "target_iri": target, "rationale": rationale}


def _problems(rows, scope=SCOPE):
    return ac.check_table(rows, scope, ac.Vendored())[0]


def test_good_table_has_no_problems_and_is_resolved_from_the_vendored_file():
    problems, resolved = ac.check_table([_row("a", "subclass", PARTY), _row("b", "none")], SCOPE, ac.Vendored())
    assert problems == [], problems
    a = resolved[0]
    assert a["target_label"] == "party" and a["target_check"] == "[VERIFIED]", a
    assert a["target_definition"] and a["target_file"].endswith("PartiesAndSituations.rdf"), a
    assert a["target_version_iri"].startswith("https://www.omg.org/spec/Commons/"), a
    assert resolved[1]["target_check"] == "" and resolved[1]["match_basis"] == "[INFERRED]", resolved[1]


def test_target_outside_the_vendored_ontologies_is_rejected():
    problems = _problems([_row("a", "subclass", "https://example.org/onto/Thing"), _row("b", "none")])
    assert any("a:" in p and "not in a vendored ontology" in p for p in problems), problems


def test_target_that_is_not_a_class_defined_there_is_rejected():
    # The ontology is vendored, but it defines no class with this name.
    problems = _problems([_row("a", "close", PARTY + "Typo"), _row("b", "none")])
    assert any("a:" in p and "is not a class defined in" in p for p in problems), problems


def test_scope_must_be_covered_exactly_once():
    assert any("b: in scope but not in the alignment table" in p for p in _problems([_row("a", "none")]))
    problems = _problems([_row("a", "none"), _row("b", "none"), _row("c", "none")])
    assert any("c: in the alignment table but not in scope" in p for p in problems), problems
    problems = _problems([_row("a", "none"), _row("a", "none"), _row("b", "none")])
    assert any("a: listed 2 times" in p for p in problems), problems


def test_match_kind_and_target_must_agree():
    problems = _problems([_row("a", "none", PARTY), _row("b", "subclass")])
    assert any("a: match is 'none' but a target is given" in p for p in problems), problems
    assert any("b: match is 'subclass' but no target is given" in p for p in problems), problems
    problems = _problems([_row("a", "exact", PARTY), _row("b", "none", rationale="  ")])
    assert any("a: match 'exact' is not one of" in p for p in problems), problems
    assert any("b: no rationale" in p for p in problems), problems


def test_helpers():
    assert ac.ontology_of(PARTY) == "https://www.omg.org/spec/Commons/PartiesAndSituations/"
    assert ac.short(PARTY) == "cmns:PartiesAndSituations/Party"
    assert ac.short("https://example.org/x") == "https://example.org/x"


def test_committed_alignment_is_current_and_complete():
    problems, rendered, resolved, summary = ac.render()
    assert problems == [], problems
    for name, content in rendered.items():
        path = REPO / "ontology" / "alignment" / name
        assert path.exists(), f"{name} is missing; run python3 scripts/align_concepts.py"
        assert path.read_text(encoding="utf-8") == content, f"{name} is stale; run python3 scripts/align_concepts.py"
    scope = [r["concept"] for r in csv.DictReader(open(REPO / "ontology" / "extract" / "scope.csv", encoding="utf-8"))]
    assert [r["concept"] for r in resolved] == scope
    assert sum(summary["by_match"].values()) == len(scope)
    for r in resolved:
        if r["match"] == "none":
            assert not r["target_iri"], r
        else:
            assert r["target_check"] == "[VERIFIED]" and r["target_label"] and r["target_file"], r
            assert (REPO / r["target_file"]).exists(), r


def test_import_closure_matches_the_validator():
    # The report's count must be the closure the validator would actually load.
    import rdflib
    problems, _, resolved, summary = ac.render()
    assert problems == [], problems
    g = rdflib.Graph()
    g.parse(data=ac.probe_ontology(resolved, summary), format="turtle")
    failures = []
    closure = vo.resolve_imports(str(REPO / "ontology" / "imports"), g, failures)
    assert failures == [], failures
    assert len(closure) == summary["closure_size"], (len(closure), summary["closure_size"])


def test_probe_ontology_states_each_subclass_match_and_subtype_link():
    resolved = [dict(_row("a", "subclass", PARTY), target_ontology=ac.ontology_of(PARTY)),
                dict(_row("b", "close", PARTY_ROLE), target_ontology=ac.ontology_of(PARTY_ROLE))]
    summary = {"subclass_ontologies": [ac.ontology_of(PARTY)], "subtype_links": [("b", "a")], "closure_size": 0}
    text = ac.probe_ontology(resolved, summary)
    assert f"<{ac.PROBE_BASE}a> rdfs:subClassOf <{PARTY}> ." in text, text
    assert f"<{ac.PROBE_BASE}b> rdfs:subClassOf <{ac.PROBE_BASE}a> ." in text, text
    assert PARTY_ROLE not in text, "a close match must not become a subclass axiom"
    assert f"owl:imports <{ac.ontology_of(PARTY)}>" in text, text


def test_probe_rejects_an_alignment_that_puts_a_role_under_a_party():
    # Commons declares Party and Role disjoint. b is a PartyRole and, through the
    # subtype link, also a Party, so b can have no instances.
    if not vo.java_available() or not vo.robot_jar():
        if os.environ.get("CI"):
            raise AssertionError("no Java runtime or ROBOT jar in CI; the probe test cannot run")
        raise Skip("no Java runtime or ROBOT jar")
    resolved = [dict(_row("a", "subclass", PARTY), target_ontology=ac.ontology_of(PARTY)),
                dict(_row("b", "subclass", PARTY_ROLE), target_ontology=ac.ontology_of(PARTY_ROLE))]
    summary = {"subclass_ontologies": [ac.ontology_of(PARTY)], "closure_size": 0}
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        consistent = ac.probe(resolved, dict(summary, subtype_links=[]), strict=False, dl_budget=60)
        contradictory = ac.probe(resolved, dict(summary, subtype_links=[("b", "a")]), strict=False, dl_budget=60)
    out = err.getvalue()
    assert consistent == 0, out
    assert contradictory == 1, out
    assert "unsatisfiable class" in out and ac.PROBE_BASE + "b" in out, out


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
