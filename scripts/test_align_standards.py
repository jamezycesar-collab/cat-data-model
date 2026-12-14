"""
Tests for scripts/align_standards.py (the second alignment pass: FINOS CDM and
ISO 20022).

They cover what the checker must catch in the hand-written table (a target the
pinned release does not declare, a concept with a row missing, a match kind
without the target it needs, an obsolete ISO 20022 entry), that the indexes
are built correctly from the two source formats and refuse a file whose
checksum differs from its pin, and that the committed files are current.

Run: python3 scripts/test_align_standards.py
"""
import contextlib
import csv
import hashlib
import io
import json
import sys
import tempfile
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import align_standards as st  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
SCOPE = [{"concept": "a", "kind": "transactional_entity", "area": "party", "description": ""}]
SOURCES = {"cdm": {"version": "1", "index": "cdm.csv"}, "iso20022": {"version": "2", "index": "iso.csv"}}
INDEXES = {
    "cdm": {"Party": [{"namespace": "cdm.party", "name": "Party", "kind": "type", "extends": ""}],
            "Twice": [{"namespace": "x", "name": "Twice", "kind": "type", "extends": ""},
                      {"namespace": "y", "name": "Twice", "kind": "type", "extends": ""}]},
    "iso20022": {"Party": [{"kind": "BusinessComponent", "name": "Party", "supertype": "RolePlayer", "registration_status": "Registered"}],
                 "OldCode": [{"kind": "CodeSet", "name": "OldCode", "supertype": "", "registration_status": "Obsolete"}]},
}


def _rows(rel):
    with open(REPO / rel, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _row(standard, match, target="", rationale="because", concept="a"):
    return {"concept": concept, "standard": standard, "match": match, "target": target, "rationale": rationale}


def _check(rows):
    return st.check_table(rows, SCOPE, INDEXES, SOURCES)


def _quiet(fn, *args):
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        return fn(*args), err.getvalue()


def test_a_sound_table_resolves_each_target_from_the_index():
    resolved, problems = _check([_row("cdm", "close", "Party"), _row("iso20022", "broader", "Party")])
    assert problems == []
    cdm, iso = resolved
    assert cdm["target_qualified_name"] == "cdm.party.Party" and cdm["target_kind"] == "type"
    assert iso["target_kind"] == "BusinessComponent" and iso["target_supertype"] == "RolePlayer"
    assert cdm["target_check"] == iso["target_check"] == "[VERIFIED]"
    assert cdm["match_basis"] == "[INFERRED]", "the choice of target is a judgement and is labelled so"


def test_a_match_of_none_claims_nothing():
    resolved, problems = _check([_row("cdm", "none"), _row("iso20022", "none")])
    assert problems == []
    assert all(r["target_check"] == "" and r["match_basis"] == "" for r in resolved)


def test_a_target_the_release_does_not_declare_is_rejected():
    _, problems = _check([_row("cdm", "close", "Invented"), _row("iso20022", "none")])
    assert any("Invented is declared 0 times" in p for p in problems), problems


def test_an_ambiguous_target_is_rejected():
    _, problems = _check([_row("cdm", "close", "Twice"), _row("iso20022", "none")])
    assert any("Twice is declared 2 times" in p for p in problems), problems


def test_an_obsolete_iso_entry_is_rejected():
    _, problems = _check([_row("cdm", "none"), _row("iso20022", "close", "OldCode")])
    assert any("obsolete" in p for p in problems), problems


def test_every_concept_needs_one_row_per_standard():
    _, problems = _check([_row("cdm", "none")])
    assert any("a: no row for iso20022" in p for p in problems), problems
    _, problems = _check([_row("cdm", "none"), _row("cdm", "none"), _row("iso20022", "none")])
    assert any("2 rows for cdm" in p for p in problems), problems
    _, problems = _check([_row("cdm", "none"), _row("iso20022", "none"), _row("cdm", "none", concept="zzz")])
    assert any("zzz" in p and "not a concept" in p for p in problems), problems


def test_match_kind_and_target_must_agree():
    _, problems = _check([_row("cdm", "close"), _row("iso20022", "none", "Party")])
    assert sum("if and only if" in p for p in problems) == 2, problems
    _, problems = _check([_row("cdm", "exact", "Party"), _row("iso20022", "none")])
    assert any("match must be one of" in p for p in problems), problems
    _, problems = _check([_row("cdm", "close", "Party", rationale=" "), _row("iso20022", "none")])
    assert any("no rationale" in p for p in problems), problems


def test_cdm_declarations_are_indexed():
    text = ('namespace cdm.demo : <"x">\n\n'
            'type Party: <"A party.">\n    name string (1..1)\n\n'
            'type Trade extends TradableProduct: <"A trade.">\n\n'
            'choice Asset: <"An asset.">\n    Cash\n\n'
            'enum PeriodExtendedEnum /*extends PeriodEnum*/ : <"Periods.">\n    D\n\n'
            '    type notADeclaration string (0..1)\n')
    rows = st.index_cdm_text(text, "demo.rosetta")
    assert [(r[1], r[2], r[3]) for r in rows] == [("Party", "type", ""), ("Trade", "type", "TradableProduct"),
                                                  ("Asset", "choice", ""), ("PeriodExtendedEnum", "enum", "")]
    assert all(r[0] == "cdm.demo" and r[4] == "demo.rosetta" for r in rows)
    assert rows[1][5] == 6, "the line of the declaration is recorded"


def _iso_archive(folder):
    xml = ('<?xml version="1.0" encoding="utf-8"?>\n'
           '<iso20022:Repository xmlns:iso20022="urn:iso:std:iso:20022:2013:ecore" xmlns:xmi="http://www.omg.org/XMI" '
           'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><dataDictionary>'
           '<topLevelDictionaryEntry xsi:type="iso20022:BusinessComponent" xmi:id="_1" name="RolePlayer" registrationStatus="Registered"/>'
           '<topLevelDictionaryEntry xsi:type="iso20022:BusinessComponent" xmi:id="_2" name="Party" registrationStatus="Registered" superType="_1">'
           '<element xsi:type="iso20022:BusinessAttribute" xmi:id="_3" name="NotIndexed"/></topLevelDictionaryEntry>'
           '<topLevelDictionaryEntry xsi:type="iso20022:CodeSet" xmi:id="_4" name="PartyRoleCode" registrationStatus="Registered"/>'
           '<topLevelDictionaryEntry xsi:type="iso20022:CodeSet" xmi:id="_5" name="PartyRole1Code" registrationStatus="Registered" trace="_4"/>'
           '<topLevelDictionaryEntry xsi:type="iso20022:IdentifierSet" xmi:id="_6" name="MICIdentifier" registrationStatus="Registered"/>'
           '<topLevelDictionaryEntry xsi:type="iso20022:MessageComponent" xmi:id="_7" name="Party1" registrationStatus="Registered"/>'
           '</dataDictionary></iso20022:Repository>')
    path = Path(folder) / "repo.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("repo.iso20022", xml)
    return path


def test_iso_index_keeps_components_and_base_code_sets():
    with tempfile.TemporaryDirectory() as folder:
        archive = _iso_archive(folder)
        pin = {"source_sha256": hashlib.sha256(archive.read_bytes()).hexdigest(), "version": "test"}
        rows = list(csv.DictReader(io.StringIO(st.index_iso(str(archive), pin))))
    assert [(r["kind"], r["name"]) for r in rows] == [
        ("BusinessComponent", "Party"), ("BusinessComponent", "RolePlayer"),
        ("CodeSet", "PartyRoleCode"), ("IdentifierSet", "MICIdentifier")]
    assert rows[0]["supertype"] == "RolePlayer", "a supertype is resolved to its name"
    # A derived code set (one with a trace), a message component and an attribute are not indexed.
    assert not any(r["name"] in ("PartyRole1Code", "Party1", "NotIndexed") for r in rows)


def test_a_source_whose_checksum_differs_from_its_pin_is_refused():
    with tempfile.TemporaryDirectory() as folder:
        archive = _iso_archive(folder)
        try:
            st.index_iso(str(archive), {"source_sha256": "0" * 64, "version": "test"})
            raise AssertionError("an archive with the wrong checksum was accepted")
        except ValueError as e:
            assert "checksum differs" in str(e)
        (Path(folder) / "a.rosetta").write_text("namespace cdm.a\ntype A:\n", encoding="utf-8")
        pin = {"files": {"a.rosetta": "0" * 64}, "version": "test", "base_url": "https://example.invalid/"}
        try:
            st.index_cdm(folder, pin)
            raise AssertionError("a Rosetta file with the wrong checksum was accepted")
        except ValueError as e:
            assert "checksum differs" in str(e)
        try:
            st.index_cdm(folder, {"files": {"missing.rosetta": "0" * 64}, "version": "test", "base_url": "https://example.invalid/"})
            raise AssertionError("a missing Rosetta file was accepted")
        except ValueError as e:
            assert "is not in" in str(e)


def test_ddl_claims_are_looked_up_in_the_dictionary():
    scope = [{"concept": "party", "description": "Enterprise party supertype (ISO 20022 Party)"},
             {"concept": "legal_entity", "description": "Legal entity subtype (ISO 20022 LegalEntity)"},
             {"concept": "desk", "description": "No standard named"}]
    claims = st.ddl_claims(scope, INDEXES)
    assert claims == [{"concept": "party", "named": "Party", "found_as": "BusinessComponent"},
                      {"concept": "legal_entity", "named": "LegalEntity", "found_as": ""}]


def test_committed_table_covers_the_scope_and_resolves():
    (files, problems, summary), _ = _quiet(st.render)
    assert problems == [], problems
    scope = {r["concept"] for r in _rows(st.SCOPE)}
    resolved = _rows(st.RESOLVED)
    assert {r["concept"] for r in resolved} == scope and len(resolved) == 2 * len(scope)
    for r in resolved:
        assert (r["match"] == "none") == (r["target_check"] == ""), r["concept"]
    counts = summary["counts"]
    assert sum(counts["cdm"].values()) == sum(counts["iso20022"].values()) == len(scope)
    # What the report says about the DDL's own claims comes from the index, not from the table.
    claims = {c["named"]: c["found_as"] for c in summary["claims"]}
    assert claims["Party"] == "BusinessComponent" and claims["Security"] == "BusinessComponent"
    # The DDL named LegalEntity and PartyRole, which the dictionary does not have, until it was corrected.
    assert claims["Organisation"] == "BusinessComponent" and claims["Role"] == "BusinessComponent"
    assert all(claims.values()), "every ISO 20022 component the DDL names is in the dictionary"


def test_committed_indexes_match_their_recorded_extraction():
    sources = json.loads((REPO / st.SOURCES).read_text(encoding="utf-8"))
    assert st.check_indexes(sources) == []
    for key in st.STANDARDS:
        pin = sources[key]
        data = (REPO / pin["index"]).read_bytes()
        assert len(data.decode("utf-8").splitlines()) - 1 == pin["extract"]["rows"], key
    assert all(len(v) == 64 for v in sources["cdm"]["files"].values()) and len(sources["cdm"]["commit"]) == 40
    assert len(sources["iso20022"]["source_sha256"]) == 64 and sources["iso20022"]["source_url"].startswith("https://")
    # The indexes hold names and structure only: no definitions are copied from either standard.
    assert list(_rows(st.CDM_INDEX)[0]) == ["namespace", "name", "kind", "extends", "file", "line"]
    assert list(_rows(st.ISO_INDEX)[0]) == ["kind", "name", "supertype", "registration_status"]
    # An edited index is caught.
    tampered = json.loads(json.dumps(sources))
    tampered["cdm"]["extract"]["sha256"] = "0" * 64
    assert any("must not be edited by hand" in p for p in st.check_indexes(tampered))


def test_committed_files_are_current():
    code, out = _quiet(st.main, ["--check"])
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
            print(f"  FAIL  {t.__name__}: {e}")
    print()
    print(f"{len(tests) - failed}/{len(tests)} tests passed")
    sys.exit(1 if failed else 0)
