#!/usr/bin/env python3
"""Validate the CAT ontology: syntax, imports, OWL 2 DL profile, consistency, SHACL.

Exit 0 = pass, or nothing to validate yet.
Exit 1 = a real validation failure (push gate blocks / CI fails).

Used by:
  - the Claude Code PreToolUse push gate (.claude/hooks/gate_push.py)   [non-strict]
  - CI (.github/workflows/ontology-ci.yml)                              [--strict]

What is checked, in order:
  1. Every ontology/ontology/*.ttl parses as Turtle.
  2. Every owl:imports resolves, transitively, to a local ontology file or to a
     vendored ontology listed in ontology/imports/manifest.json, and each
     vendored file used still matches its recorded checksum. Nothing is fetched
     from the network; an import that is not vendored is a failure.
  3. The ontology plus its full import closure is in the OWL 2 DL profile.
  4. The ontology plus its full import closure is consistent and has no
     unsatisfiable classes (HermiT).
  5. The SHACL shapes are themselves well-formed, every valid fixture conforms,
     and every invalid fixture is rejected. Fixtures are validated together with
     the ontology and its imports so class hierarchies are taken into account.

Failure semantics:
  - Anything in 1-5 that is checked and wrong             -> FAIL (both modes)
  - Missing tooling (rdflib / owlready2 / pyshacl / Java) -> FAIL if --strict, else WARN
  - Missing shapes or fixtures (build not that far yet)   -> WARN (never fail)
  - No ontology TTL at all (build not started)            -> exit 0 (nothing to validate)

Fixture naming, under ontology/validation/sample_data/: a file whose name
contains "invalid" must fail SHACL validation; any other file whose name
contains "valid" must conform.

owlready2 cannot read Turtle, so steps 3 and 4 run on one merged N-Triples copy
of the ontology and its import closure, with the per-file ontology headers
replaced by a single synthetic one.
"""
import argparse
import glob
import io
import os
import re
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import vendor_imports  # noqa: E402

MERGED_IRI = "http://cat/_validate_merge"
PROFILE_CHECK_SOURCE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                    "OwlProfileCheck.java")
MAX_LISTED = 10
# Seconds fraction of 3 digits followed only by zeros: keep the 3 digits.
_SUBMILLI_ZEROS = re.compile(r"(T\d\d:\d\d:\d\d\.\d{3})0+(?=$|[Zz+-])")
_GENID = re.compile(r"_:genid\d+")


def log(msg):
    print(msg, file=sys.stderr)


def first_line(exc):
    return (str(exc).strip().splitlines() or [type(exc).__name__])[0]


def have(module):
    try:
        __import__(module)
        return True
    except ImportError:
        return False


def java_exe():
    try:
        import owlready2
        return owlready2.JAVA_EXE
    except ImportError:
        return "java"


def java_available():
    """True if a working Java runtime is on PATH.

    Runs `java -version` rather than checking PATH: macOS ships a /usr/bin/java
    stub that exists but exits non-zero when no runtime is installed.
    """
    try:
        return subprocess.run([java_exe(), "-version"], capture_output=True,
                              timeout=30).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def parse_local(ttl_files, failures):
    """Parse each local Turtle file with rdflib and return the merged graph."""
    import rdflib
    merged = rdflib.Graph()
    for f in ttl_files:
        try:
            merged.parse(f, format="turtle")
        except Exception as e:
            failures.append(f"Turtle parse error in {os.path.basename(f)}: {first_line(e)}")
    return merged


def resolve_imports(imports_dir, local, failures):
    """Return the manifest entries in the transitive import closure of `local`.

    Appends a failure for each import that is neither a local ontology nor a
    vendored one.
    """
    from rdflib.namespace import OWL, RDF

    local_iris = {vendor_imports.norm(s) for s in local.subjects(RDF.type, OWL.Ontology)}
    local_iris |= {vendor_imports.norm(o) for o in local.objects(None, OWL.versionIRI)}
    wanted = sorted({str(o) for o in local.objects(None, OWL.imports)
                     if vendor_imports.norm(o) not in local_iris})
    if not wanted:
        return []

    manifest = vendor_imports.load_manifest(imports_dir)
    if manifest is None:
        failures.append("Imports: ontology/imports/manifest.json is missing but the ontology "
                        "imports " + ", ".join(wanted))
        return []
    table = vendor_imports.lookup_table(manifest)

    closure, queue, missing = {}, list(wanted), set()
    while queue:
        iri = queue.pop()
        entry = table.get(vendor_imports.norm(iri))
        if entry is None:
            missing.add(iri)
        elif entry["path"] not in closure:
            closure[entry["path"]] = entry
            queue.extend(entry["imports"])
    for iri in sorted(missing):
        failures.append(f"Imports: {iri} is not vendored under ontology/imports/ "
                        "(run scripts/vendor_imports.py fetch-missing, review, commit)")
    return [closure[p] for p in sorted(closure)]


def load_closure(imports_dir, entries, failures):
    """Verify and parse the vendored files in the closure; return their merged graph."""
    import rdflib
    graph = rdflib.Graph()
    for e in entries:
        path = os.path.join(imports_dir, e["path"])
        if not os.path.exists(path):
            failures.append(f"Imports: {e['path']} is in the manifest but missing on disk")
            continue
        if vendor_imports.sha256_file(path) != e["sha256"]:
            failures.append(f"Imports: {e['path']} does not match its manifest checksum "
                            "(vendored files must not be edited)")
            continue
        try:
            ext = os.path.splitext(e["path"])[1].lower()
            graph.parse(path, format=vendor_imports.FORMATS[ext])
        except Exception as ex:
            failures.append(f"Imports: {e['path']} does not parse: {first_line(ex)}")
    return graph


def single_ontology_copy(graph, quiet=False):
    """Copy of `graph` with every ontology header replaced by one synthetic header.

    The merged graph holds one owl:Ontology per source file. Header-only
    vocabulary (imports, version IRIs) is dropped and a single ontology is
    declared, so OWL tools read the whole closure as one ontology. `quiet`
    suppresses the notes about datatype adjustments.
    """
    import rdflib
    from rdflib.namespace import OWL, RDF, XSD

    out = rdflib.Graph()
    for t in graph:
        out.add(t)
    header_only = (OWL.imports, OWL.versionIRI, OWL.priorVersion,
                   OWL.backwardCompatibleWith, OWL.incompatibleWith)
    for p in header_only:
        out.remove((None, p, None))
    out.remove((None, RDF.type, OWL.Ontology))
    out.add((rdflib.URIRef(MERGED_IRI), RDF.type, OWL.Ontology))

    # rdf:langString (RDF 1.1) is not in the OWL 2 datatype map, and the HermiT /
    # OWL API bundled with owlready2 reject it. OMG Commons, which FIBO imports,
    # defines its Text datatype as the union of rdf:langString and xsd:string.
    # OWL 2's own datatype for language-tagged text is rdf:PlainLiteral, whose
    # value space is exactly that union, so the OWL tools read rdf:langString as
    # rdf:PlainLiteral. Used on its own this is slightly wider (it also admits
    # untagged strings), so it can never introduce an inconsistency.
    lang_string, plain_literal = RDF.langString, RDF.PlainLiteral
    out.remove((lang_string, RDF.type, None))
    swapped = 0
    for s, p, o in list(out.triples((None, None, lang_string))):
        out.remove((s, p, o))
        out.add((s, p, plain_literal))
        swapped += 1
    if swapped and not quiet:
        log(f"[validate] note: rdf:langString read as rdf:PlainLiteral for the OWL checks "
            f"({swapped} use(s)).")

    # The bundled HermiT accepts at most millisecond precision in xsd:dateTime.
    # Trailing zeros beyond that are dropped (the value is unchanged). A literal
    # with real sub-millisecond precision is left alone and HermiT will name it.
    trimmed = 0
    for s, p, o in list(out):
        if isinstance(o, rdflib.Literal) and o.datatype == XSD.dateTime:
            lexical = str(o)
            shorter = _SUBMILLI_ZEROS.sub(r"\1", lexical)
            if shorter != lexical:
                out.remove((s, p, o))
                out.add((s, p, rdflib.Literal(shorter, datatype=XSD.dateTime, normalize=False)))
                trimmed += 1
    if trimmed and not quiet:
        log(f"[validate] note: trailing zeros beyond milliseconds dropped from "
            f"{trimmed} xsd:dateTime literal(s) for the OWL checks.")
    return out


def profile_violations(nt_bytes):
    """OWL 2 DL profile violations of one N-Triples document, as a list of strings.

    Uses the OWL API bundled with owlready2's HermiT. Raises RuntimeError if the
    checker itself cannot run (for example a JRE with no compiler).
    """
    from owlready2.reasoning import _HERMIT_CLASSPATH

    with tempfile.NamedTemporaryFile("wb", suffix=".nt", delete=False) as tmp:
        tmp.write(nt_bytes)
    try:
        proc = subprocess.run(
            [java_exe(), "-cp", _HERMIT_CLASSPATH, PROFILE_CHECK_SOURCE, tmp.name],
            capture_output=True, text=True, timeout=900)
    except (OSError, subprocess.SubprocessError) as e:
        raise RuntimeError(first_line(e))
    finally:
        os.unlink(tmp.name)
    if proc.returncode == 0:
        return []
    if proc.returncode == 2:
        # Anonymous-node ids differ from run to run; mask them so texts compare.
        return [_GENID.sub("_:genid", ln.split("\t", 1)[1])
                for ln in proc.stdout.splitlines() if ln.startswith("VIOLATION\t")] \
            or ["not in profile (no detail reported)"]
    detail = (proc.stderr or proc.stdout or "").strip().splitlines()
    raise RuntimeError(detail[-1] if detail else f"exit code {proc.returncode}")


def check_profile(full_nt, imported_nt, failures, tooling):
    """The ontology plus its imports must be in OWL 2 DL.

    Vendored ontologies are third-party files that must not be edited, and some
    carry profile violations of their own. Those are counted and reported but do
    not fail the check; any violation that is not already present in the imports
    on their own is attributed to the CAT ontology and fails.
    """
    try:
        found = profile_violations(full_nt)
        upstream = set(profile_violations(imported_nt)) if found and imported_nt else set()
    except RuntimeError as e:
        tooling.append(f"OWL 2 DL profile check could not run: {e}")
        return
    own = [v for v in found if v not in upstream]
    inherited = len(found) - len(own)
    if inherited:
        log(f"[validate] OWL 2 DL profile: {inherited} violation(s) already present in the "
            "vendored imports (not caused by the CAT ontology) — tolerated.")
    for v in own[:MAX_LISTED]:
        failures.append("OWL 2 DL profile violation: " + v)
    if len(own) > MAX_LISTED:
        failures.append(f"OWL 2 DL profile: {len(own) - MAX_LISTED} more violation(s) not listed")
    if not own:
        log("[validate] OWL 2 DL profile: in profile." if not inherited else
            "[validate] OWL 2 DL profile: no violations from the CAT ontology.")


def check_consistency(nt_bytes, failures):
    """Run HermiT over the merged closure."""
    from owlready2 import World, sync_reasoner
    from owlready2.base import OwlReadyInconsistentOntologyError

    world = World()
    try:
        world.get_ontology(MERGED_IRI + "#").load(fileobj=io.BytesIO(nt_bytes), format="ntriples")
    except Exception as e:
        failures.append(f"OWL: could not load the ontology into the reasoner: {first_line(e)}")
        return
    try:
        with world.get_ontology("http://cat/_validate_inferences#"):
            sync_reasoner(world, infer_property_values=False, debug=0)
    except OwlReadyInconsistentOntologyError:
        failures.append("OWL: ontology is inconsistent.")
        return
    except Exception as e:
        # Keep the Java message, drop the stack trace.
        lines = [ln.strip() for ln in str(e).splitlines()
                 if ln.strip() and not ln.strip().startswith("at ")]
        failures.append("OWL reasoner error: " + " ".join(lines[:6]))
        return

    unsat = sorted(str(c) for c in world.inconsistent_classes())
    if unsat:
        listed = ", ".join(unsat[:MAX_LISTED])
        more = f" and {len(unsat) - MAX_LISTED} more" if len(unsat) > MAX_LISTED else ""
        failures.append(f"OWL: {len(unsat)} unsatisfiable class(es): {listed}{more}")
    else:
        log("[validate] OWL reasoner: consistent, 0 unsatisfiable classes.")


def check_shacl(shapes, valid, invalid, ontology_graph, failures):
    """Shapes must be well-formed; valid fixtures conform; invalid fixtures are rejected."""
    import rdflib
    from pyshacl import validate as shacl_validate

    shapes_g = rdflib.Graph()
    for s in shapes:
        try:
            shapes_g.parse(s, format="turtle")
        except Exception as e:
            failures.append(f"SHACL: shapes file {os.path.basename(s)} does not parse: {first_line(e)}")
            return

    before = len(failures)
    for fixture, must_conform in [(f, True) for f in valid] + [(f, False) for f in invalid]:
        name = os.path.basename(fixture)
        data_g = rdflib.Graph()
        try:
            data_g.parse(fixture, format="turtle")
        except Exception as e:
            failures.append(f"SHACL: fixture {name} does not parse: {first_line(e)}")
            continue
        try:
            conforms, _, _ = shacl_validate(
                data_g, shacl_graph=shapes_g, ont_graph=ontology_graph,
                inference="rdfs", advanced=True, meta_shacl=True)
        except Exception as e:
            # Raised when the shapes graph itself is malformed; every fixture would hit it.
            failures.append(f"SHACL: shapes are not valid SHACL: {first_line(e)}")
            return
        if must_conform and not conforms:
            failures.append(f"SHACL: valid fixture did not conform: {name}")
        elif not must_conform and conforms:
            failures.append(f"SHACL: invalid fixture was not rejected: {name}")
    if len(failures) == before:
        log(f"[validate] SHACL: {len(valid)} valid fixture(s) conform, "
            f"{len(invalid)} invalid fixture(s) rejected.")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=None)
    ap.add_argument("--strict", action="store_true",
                    help="Treat missing tooling as failure (use in CI).")
    args = ap.parse_args(argv)

    root = args.root or os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()
    onto_dir = os.path.join(root, "ontology", "ontology")
    imports_dir = os.path.join(root, "ontology", "imports")
    shapes_dir = os.path.join(root, "ontology", "shapes")
    fixtures_dir = os.path.join(root, "ontology", "validation", "sample_data")

    ttl = sorted(glob.glob(os.path.join(onto_dir, "*.ttl")))
    if not ttl:
        log("[validate] no ontology TTL under ontology/ontology/ — nothing to validate.")
        return 0

    failures, warnings = [], []
    # Missing tooling fails CI but only warns locally.
    tooling = failures if args.strict else warnings

    if not have("rdflib"):
        tooling.append("rdflib not installed (pip install rdflib) — nothing was checked.")
        return report(failures, warnings)

    # --- 1. Turtle syntax ---
    local = parse_local(ttl, failures)

    # --- 2. Imports resolve to vendored, checksummed files ---
    closure = resolve_imports(imports_dir, local, failures)
    imported = load_closure(imports_dir, closure, failures)
    if closure and not failures:
        log(f"[validate] imports: {len(closure)} vendored ontologies in the closure, "
            "all checksums match.")
    full = local + imported

    # --- 3 + 4. OWL 2 DL profile and consistency over the whole closure ---
    if failures:
        log("[validate] OWL checks skipped: fix the syntax/import failures first.")
    elif not have("owlready2"):
        tooling.append("OWL profile + reasoner skipped: owlready2 not installed (pip install owlready2).")
    elif not java_available():
        tooling.append("OWL profile + reasoner skipped: no working Java runtime (HermiT needs Java).")
    else:
        nt_bytes = single_ontology_copy(full).serialize(format="nt", encoding="utf-8")
        imported_nt = (single_ontology_copy(imported, quiet=True)
                       .serialize(format="nt", encoding="utf-8") if closure else None)
        check_profile(nt_bytes, imported_nt, failures, tooling)
        check_consistency(nt_bytes, failures)

    # --- 5. SHACL ---
    shapes = sorted(glob.glob(os.path.join(shapes_dir, "*.ttl")))
    fixtures = sorted(glob.glob(os.path.join(fixtures_dir, "*valid*.ttl")))
    invalid = [f for f in fixtures if "invalid" in os.path.basename(f).lower()]
    valid = [f for f in fixtures if f not in invalid]
    if not shapes or not fixtures:
        warnings.append("SHACL skipped: shapes or fixtures not present yet.")
    elif not have("pyshacl"):
        tooling.append("SHACL skipped: pyshacl not installed (pip install pyshacl).")
    else:
        if not valid:
            warnings.append("SHACL: no valid fixtures — nothing proves the shapes accept good data.")
        if not invalid:
            warnings.append("SHACL: no invalid fixtures — nothing proves the shapes reject bad data.")
        check_shacl(shapes, valid, invalid, full, failures)

    return report(failures, warnings)


def report(failures, warnings):
    for w in warnings:
        log("[validate][warn] " + w)
    if failures:
        for fl in failures:
            log("[validate][FAIL] " + fl)
        log(f"[validate] FAILED with {len(failures)} issue(s).")
        return 1
    log("[validate] PASSED." if not warnings else
        "[validate] PASSED with warnings — some checks did not run.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
