"""
Regression tests for scripts/vendor_imports.py (the vendored-ontology manifest).

Each test builds a throwaway ontology/imports/ tree in a temp dir. They cover
what `check` exists to catch: a vendored file edited by hand, a file added or
removed without re-indexing, an import with no vendored target, and two files
claiming the same ontology IRI. The network command (fetch-missing) is only
tested for refusing hosts that are not on the allowlist.

Run: python3 scripts/test_vendor_imports.py
"""
import contextlib
import io
import json
import sys
import tempfile
from pathlib import Path

# Make the sibling module importable when run directly.
sys.path.insert(0, str(Path(__file__).parent))
import vendor_imports as vi  # noqa: E402

REPO = Path(__file__).resolve().parents[1]

PREFIXES = """\
@prefix owl:  <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
"""
UPPER = PREFIXES + """
<https://example.org/upper> a owl:Ontology ;
    owl:versionIRI <https://example.org/2026/upper> ;
    owl:imports <https://example.org/base/> .
<https://example.org/upper#Agreement> a owl:Class .
"""
BASE = PREFIXES + """
<https://example.org/base/> a owl:Ontology .
<https://example.org/base/Thing> a owl:Class .
"""
BASE_RDFXML = """<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
         xmlns:owl="http://www.w3.org/2002/07/owl#">
  <owl:Ontology rdf:about="https://example.org/base/"/>
  <owl:Class rdf:about="https://example.org/base/Thing"/>
</rdf:RDF>
"""


def _tree(tmp, files):
    for rel, text in files.items():
        p = Path(tmp) / "ontology" / "imports" / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    return tmp


def _run(command, root):
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        code = vi.main([command, "--root", root])
    return code, err.getvalue()


def _manifest(root):
    return json.loads((Path(root) / "ontology" / "imports" / "manifest.json").read_text())["ontologies"]


def test_no_imports_dir_is_a_noop():
    with tempfile.TemporaryDirectory() as tmp:
        for command in ("index", "check"):
            code, out = _run(command, tmp)
            assert code == 0, out
            assert "nothing vendored" in out, out


def test_index_then_check_passes():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"a/upper.ttl": UPPER, "b/base.ttl": BASE})
        code, out = _run("index", root)
        assert code == 0, out
        entries = {e["path"]: e for e in _manifest(root)}
        assert entries["a/upper.ttl"]["iri"] == "https://example.org/upper", entries
        assert entries["a/upper.ttl"]["version_iri"] == "https://example.org/2026/upper", entries
        assert entries["a/upper.ttl"]["imports"] == ["https://example.org/base/"], entries
        assert len(entries["b/base.ttl"]["sha256"]) == 64, entries
        code, out = _run("check", root)
        assert code == 0, out
        assert "2 vendored ontologies match the manifest" in out, out


def test_rdfxml_files_are_indexed():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"a/upper.ttl": UPPER, "b/base.rdf": BASE_RDFXML,
                           "b/catalog-v001.xml": "<catalog/>"})
        assert _run("index", root)[0] == 0
        assert [e["path"] for e in _manifest(root)] == ["a/upper.ttl", "b/base.rdf"]
        assert _run("check", root)[0] == 0


def test_check_detects_an_edited_file():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"a/upper.ttl": UPPER, "b/base.ttl": BASE})
        assert _run("index", root)[0] == 0
        p = Path(root) / "ontology" / "imports" / "b" / "base.ttl"
        p.write_text(p.read_text() + "\n<https://example.org/base/Extra> a owl:Class .\n")
        code, out = _run("check", root)
        assert code == 1, out
        assert "b/base.ttl: checksum differs from the manifest" in out, out


def test_check_detects_added_and_removed_files():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"a/upper.ttl": UPPER, "b/base.ttl": BASE})
        assert _run("index", root)[0] == 0
        imports = Path(root) / "ontology" / "imports"
        (imports / "b" / "base.ttl").rename(imports / "b" / "moved.ttl")
        code, out = _run("check", root)
        assert code == 1, out
        assert "b/base.ttl: listed in the manifest but missing on disk" in out, out
        assert "b/moved.ttl: on disk but not in the manifest" in out, out


def test_check_detects_an_unresolved_import():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"a/upper.ttl": UPPER})
        code, out = _run("index", root)
        assert code == 0, out
        assert "import not vendored: https://example.org/base/" in out, out
        code, out = _run("check", root)
        assert code == 1, out
        assert "import not vendored: https://example.org/base/" in out, out


def test_check_requires_a_manifest_when_files_exist():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"b/base.ttl": BASE})
        code, out = _run("check", root)
        assert code == 1, out
        assert "manifest.json is missing" in out, out


def test_duplicate_ontology_iri_is_rejected():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"b/base.ttl": BASE, "c/base_copy.ttl": BASE})
        code, out = _run("index", root)
        assert code == 1, out
        assert "declared by both" in out, out


def test_file_without_an_ontology_header_is_rejected():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"b/loose.ttl": PREFIXES + "<https://example.org/x> a owl:Class .\n"})
        code, out = _run("index", root)
        assert code == 1, out
        assert "expected exactly one owl:Ontology, found 0" in out, out


def test_fetch_refuses_hosts_off_the_allowlist():
    with tempfile.TemporaryDirectory() as tmp:
        root = _tree(tmp, {"a/upper.ttl": UPPER})
        code, out = _run("fetch-missing", root)
        assert code == 1, out
        assert "host not on the fetch allowlist (example.org)" in out, out
        assert not (Path(root) / "ontology" / "imports" / "external").exists()


def test_repository_vendored_set_is_closed_and_unmodified():
    if not (REPO / "ontology" / "imports").is_dir():
        return
    code, out = _run("check", str(REPO))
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
