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
     Violations already present in the vendored (third-party, read-only)
     imports are counted and reported; only violations the CAT ontology adds fail.
  4. The ontology plus its full import closure is consistent and has no
     unsatisfiable classes. The reasoners, in order:
       - ELK, always. It classifies the whole of FIBO in seconds, and catches
         inconsistencies and unsatisfiable classes that follow from the class
         hierarchy, existential restrictions and disjointness.
       - HermiT, complete for OWL 2 DL, within a time budget (--dl-budget).
       - Only if HermiT does not finish in time (it does not on all of FIBO):
         HermiT again on the schema axioms alone (no individuals), which is
         complete for the classes and finishes in under a minute on all of
         FIBO; and Konclude, a parallel OWL 2 DL reasoner, on everything, when
         it is installed (scripts/fetch_tools.py --with-konclude, Linux x86-64;
         or point $KONCLUDE at a binary or wrapper). CI installs Konclude.
         Under --strict the check then passes only if Konclude finished clean;
         locally a missing Konclude is a warning, because CI repeats the check.
     Unsatisfiable classes that are defects of the vendored third-party files
     are listed in ontology/imports/known_issues.json and do not fail; any
     other unsatisfiable class does.
  5. The SHACL shapes are themselves well-formed, every valid fixture raises
     nothing, every invalid fixture raises a violation, and every warning
     fixture raises a warning and no violation. Fixtures are validated together
     with the ontology and its imports so class hierarchies are taken into
     account. No RDFS inference is applied (see check_shacl).

Failure semantics:
  - Anything in 1-5 that is checked and wrong             -> FAIL (both modes)
  - Missing tooling (rdflib / pyshacl / Java / ROBOT)     -> FAIL if --strict, else WARN
  - Missing shapes or fixtures (build not that far yet)   -> WARN (never fail)
  - No ontology TTL at all (build not started)            -> exit 0 (nothing to validate)

Fixture naming, under ontology/validation/sample_data/: a file whose name
contains "invalid" must raise a SHACL violation; any other file whose name
contains "valid" must raise nothing at all; a file whose name starts with
"warning" must raise a warning and no violation.

Steps 3 and 4 run ROBOT (scripts/fetch_tools.py downloads the pinned jar) on one
merged N-Triples copy of the ontology and its import closure, with the per-file
ontology headers replaced by a single synthetic one.
"""
import argparse
import glob
import json
import os
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fetch_tools  # noqa: E402
import vendor_imports  # noqa: E402

MERGED_IRI = "http://cat/_validate_merge"
MAX_LISTED = 10
KNOWN_ISSUES_NAME = "known_issues.json"
# Budget for one complete OWL 2 DL reasoning run, in seconds. When HermiT
# outruns it, the schema-only run gets the same budget again, and the push hook
# allows the whole validator 280 s, so the local default leaves room for both.
# HermiT did not finish all of FIBO in 3 hours, so a larger CI budget buys
# nothing; Konclude takes over there.
DL_BUDGET_LOCAL = 100
DL_BUDGET_STRICT = 30 * 60
OWL_NOTHING = "http://www.w3.org/2002/07/owl#Nothing"
_GENID = re.compile(r"_:genid\d+")
_UNSAT = re.compile(r"unsatisfiable:\s+(\S+)")
_EQUIVALENT = re.compile(r"<EquivalentClasses>(.*?)</EquivalentClasses>", re.S)
_IRI = re.compile(r'IRI="([^"]+)"')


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


def java_available():
    """True if a working Java runtime is on PATH.

    Runs `java -version` rather than checking PATH: macOS ships a /usr/bin/java
    stub that exists but exits non-zero when no runtime is installed.
    """
    try:
        return subprocess.run(["java", "-version"], capture_output=True,
                              timeout=30).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def robot_jar():
    """Path of the ROBOT jar: $ROBOT_JAR if set, else the pinned copy in .tools/. None if absent."""
    path = os.environ.get("ROBOT_JAR") or fetch_tools.tool_path("robot.jar")
    return path if os.path.exists(path) else None


def run_robot(args, timeout):
    """Run one ROBOT command. Raises subprocess.TimeoutExpired past `timeout` seconds."""
    heap = os.environ.get("CAT_JAVA_XMX", "4G")
    return subprocess.run(["java", f"-Xmx{heap}", "-jar", robot_jar(), *args],
                          capture_output=True, text=True, timeout=timeout)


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


def single_ontology_nt(graph, path):
    """Write `graph` to `path` as N-Triples with one synthetic ontology header.

    The merged graph holds one owl:Ontology per source file. Header-only
    vocabulary (imports, version IRIs) is dropped and a single ontology is
    declared, so OWL tools read the whole closure as one ontology and never
    try to fetch an import.
    """
    import rdflib
    from rdflib.namespace import OWL, RDF

    out = rdflib.Graph()
    for t in graph:
        out.add(t)
    header_only = (OWL.imports, OWL.versionIRI, OWL.priorVersion,
                   OWL.backwardCompatibleWith, OWL.incompatibleWith)
    for p in header_only:
        out.remove((None, p, None))
    out.remove((None, RDF.type, OWL.Ontology))
    out.add((rdflib.URIRef(MERGED_IRI), RDF.type, OWL.Ontology))
    out.serialize(path, format="nt", encoding="utf-8")


def profile_violations(nt_path):
    """OWL 2 DL profile violations of one N-Triples document, as a list of strings.

    Raises RuntimeError if the check itself cannot run.
    """
    report = nt_path + ".profile.txt"
    try:
        proc = run_robot(["validate-profile", "--profile", "DL",
                          "--input", nt_path, "--output", report], timeout=900)
        if proc.returncode == 0:
            return []
        if not os.path.exists(report):
            detail = [ln for ln in (proc.stdout + proc.stderr).splitlines() if ln.strip()]
            raise RuntimeError(detail[0] if detail else f"exit code {proc.returncode}")
        with open(report, encoding="utf-8") as fh:
            lines = [ln.strip() for ln in fh if ln.strip()]
    except subprocess.TimeoutExpired:
        raise RuntimeError("timed out after 900 s")
    finally:
        if os.path.exists(report):
            os.unlink(report)
    # First line is the report heading. Anonymous-node ids differ from run to
    # run; mask them so the same violation compares equal across two runs.
    return [_GENID.sub("_:genid", ln) for ln in lines[1:]] or ["not in profile (no detail reported)"]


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


def reason(nt_path, reasoner, timeout):
    """Run one reasoner over the merged closure.

    Returns (status, detail): status is "ok", "unsatisfiable" (detail = class
    IRIs), "inconsistent", "timeout", or "error" (detail = message lines).
    """
    try:
        proc = run_robot(["reason", "--reasoner", reasoner, "--input", nt_path], timeout=timeout)
    except subprocess.TimeoutExpired:
        return "timeout", []
    if proc.returncode == 0:
        return "ok", []
    output = proc.stdout + proc.stderr
    unsat = sorted(set(_UNSAT.findall(output)))
    if unsat:
        return "unsatisfiable", unsat
    if "ontology is inconsistent" in output.lower():
        return "inconsistent", []
    lines = [ln.strip() for ln in output.splitlines()
             if ln.strip() and not ln.strip().startswith(("at ", "Use the ", "For details"))]
    return "error", lines[:4] or [f"exit code {proc.returncode}"]


def konclude_bin():
    """Path of a usable Konclude: $KONCLUDE if set, else the pinned copy in .tools/. None if absent."""
    path = os.environ.get("KONCLUDE") or fetch_tools.konclude_path()
    return path if path and os.path.exists(path) else None


def prepare_for_konclude(source_ofn, target_ofn):
    """Rewrite an annotation-free functional-syntax file into one Konclude 0.7.0 reads.

    Drops declarations of annotation properties (Konclude reports each as an
    error) and replaces xsd:dateTimeStamp with xsd:dateTime, its supertype
    (Konclude crashes on a cardinality restriction over xsd:dateTimeStamp). The
    replacement loosens those restrictions, so Konclude cannot see a conflict
    that depends on a time zone being required.
    """
    with open(source_ofn, encoding="utf-8") as src, open(target_ofn, "w", encoding="utf-8") as dst:
        for line in src:
            if line.startswith("Declaration(AnnotationProperty("):
                continue
            dst.write(line.replace("xsd:dateTimeStamp", "xsd:dateTime")
                      .replace("<http://www.w3.org/2001/XMLSchema#dateTimeStamp>", "xsd:dateTime"))


def konclude(binary, command, ofn, timeout, output=None):
    """Run one Konclude command ("consistency" or "classification").

    Returns (status, detail) like reason(). Konclude prints "consistent" and
    exits 0 even when it could not read its input, so any error line it prints
    makes the run an error, whatever the exit code.
    """
    args = [binary, command, "-w", "AUTO", "-i", ofn] + (["-o", output] if output else [])
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return "timeout", []
    except OSError as exc:
        return "error", [first_line(exc)]
    text = proc.stdout + proc.stderr
    errors = [ln.split(">> ", 1)[-1].strip() for ln in text.splitlines() if "{error}" in ln]
    if proc.returncode != 0 or errors:
        tail = [ln.strip() for ln in text.splitlines() if ln.strip()][-2:]
        return "error", [f"exit code {proc.returncode}"] + (errors[:3] or tail)
    if command == "classification":
        if not output or not os.path.exists(output):
            return "error", ["no class hierarchy was written"]
        with open(output, encoding="utf-8") as fh:
            hierarchy = fh.read()
        unsat = sorted({iri for block in _EQUIVALENT.findall(hierarchy) if OWL_NOTHING in block
                        for iri in _IRI.findall(block)} - {OWL_NOTHING})
        return ("unsatisfiable", unsat) if unsat else ("ok", [])
    if "is inconsistent" in text:
        return "inconsistent", []
    if "is consistent" in text:
        return "ok", []
    return "error", ["no verdict in the output"]


def load_known_unsatisfiable(imports_dir, failures):
    """IRIs listed in ontology/imports/known_issues.json as unsatisfiable upstream."""
    path = os.path.join(imports_dir, KNOWN_ISSUES_NAME)
    if not os.path.exists(path):
        return frozenset()
    try:
        with open(path, encoding="utf-8") as fh:
            listed = json.load(fh).get("unsatisfiable_classes", {})
        if not isinstance(listed, dict):
            raise ValueError('"unsatisfiable_classes" must map each class IRI to a note')
        return frozenset(listed)
    except (OSError, ValueError, AttributeError) as e:
        failures.append(f"{KNOWN_ISSUES_NAME} is not readable: {first_line(e)}")
        return frozenset()


def check_consistency(nt_path, dl_budget, strict, failures, warnings, known=frozenset(), present=None):
    """ELK, then HermiT; if HermiT outruns its budget, HermiT on the schema axioms and Konclude.

    `known` holds the IRIs of classes that are unsatisfiable in the vendored
    imports themselves; they are reported but do not fail. `present` holds the
    known IRIs that occur in this closure, to flag entries that no longer apply.
    """
    seen = set()

    def run(label, call):
        """Run one reasoner. Returns "ok", "failed", "timeout" or ("error", detail)."""
        started = time.time()
        status, detail = call()
        elapsed = time.time() - started
        if status == "unsatisfiable":
            seen.update(detail)
            new = [c for c in detail if c not in known]
            if new:
                listed = ", ".join(new[:MAX_LISTED])
                more = f" and {len(new) - MAX_LISTED} more" if len(new) > MAX_LISTED else ""
                tolerated = (f" ({len(detail) - len(new)} known defect(s) of the vendored imports not counted)"
                             if len(new) < len(detail) else "")
                failures.append(f"OWL ({label}): {len(new)} unsatisfiable class(es): {listed}{more}{tolerated}")
                return "failed"
            log(f"[validate] reasoner ({label}): consistent, {len(detail)} unsatisfiable class(es), all known "
                f"defects of the vendored imports listed in {KNOWN_ISSUES_NAME} ({elapsed:.0f} s).")
            return "ok"
        if status == "ok":
            log(f"[validate] reasoner ({label}): consistent, 0 unsatisfiable classes ({elapsed:.0f} s).")
            return "ok"
        if status == "inconsistent":
            failures.append(f"OWL ({label}): ontology is inconsistent.")
            return "failed"
        return "timeout" if status == "timeout" else ("error", detail)

    def flag_stale():
        """After a complete class-level check: known entries that are satisfiable here."""
        for iri in sorted((present or set()) - seen):
            warnings.append(f"{KNOWN_ISSUES_NAME} lists {iri} as unsatisfiable, but it is satisfiable now; "
                            "remove the entry.")

    outcome = run("ELK", lambda: reason(nt_path, "ELK", 900))
    if outcome != "ok":
        if outcome != "failed":
            failures.append("OWL reasoner error (ELK): " +
                            ("timed out" if outcome == "timeout" else " ".join(outcome[1])))
        return

    outcome = run("HermiT, complete OWL 2 DL", lambda: reason(nt_path, "hermit", dl_budget))
    if outcome == "ok":
        flag_stale()
    if outcome in ("ok", "failed"):
        return
    if outcome != "timeout":
        failures.append("OWL reasoner error (HermiT, complete OWL 2 DL): " + " ".join(outcome[1]))
        return

    # HermiT did not finish on everything. Its cost is in the individuals, so
    # check the schema axioms with it, and everything with Konclude.
    message = f"complete OWL 2 DL reasoning (HermiT) did not finish within {dl_budget:g} s; ELK passed."
    notes = []
    work = os.path.dirname(nt_path)

    schema = os.path.join(work, "schema.ofn")
    schema_ok = False
    try:
        prepared = run_robot(["remove", "--input", nt_path, "--axioms", "abox", "--output", schema],
                             timeout=900).returncode == 0
    except subprocess.TimeoutExpired:
        prepared = False
    if prepared:
        outcome = run("HermiT, schema axioms only", lambda: reason(schema, "hermit", dl_budget))
        if outcome == "failed":
            return
        schema_ok = outcome == "ok"
    notes.append("HermiT passed on the schema axioms (no individuals)." if schema_ok else
                 "HermiT did not finish on the schema axioms either.")

    binary = konclude_bin()
    konclude_ok = False
    if not binary:
        notes.append("Konclude is not installed to take over (python3 scripts/fetch_tools.py "
                     "--with-konclude on Linux x86-64, or set $KONCLUDE).")
    else:
        logical, ofn = os.path.join(work, "logical.ofn"), os.path.join(work, "konclude.ofn")
        try:
            prepared = run_robot(["remove", "--input", nt_path, "--axioms", "annotation", "--output", logical],
                                 timeout=900).returncode == 0
        except subprocess.TimeoutExpired:
            prepared = False
        outcomes = []
        if prepared:
            prepare_for_konclude(logical, ofn)
            for label, command, output in (("Konclude, consistency", "consistency", None),
                                           ("Konclude, classification", "classification",
                                            os.path.join(work, "konclude-classes.owx"))):
                outcome = run(label, lambda: konclude(binary, command, ofn, dl_budget, output))
                if outcome == "failed":
                    return
                outcomes.append(outcome)
        konclude_ok = outcomes == ["ok", "ok"]
        if not konclude_ok:
            problem = next((o for o in outcomes if o != "ok"), None)
            notes.append("Konclude could not take over: " +
                         ("its input could not be prepared." if not prepared else
                          f"it did not finish within {dl_budget:g} s." if problem == "timeout" else
                          " ".join(problem[1])))

    if schema_ok or konclude_ok:
        flag_stale()
    if konclude_ok:
        log(f"[validate] {message} Konclude completed the check on everything instead.")
    elif strict:
        failures.append("OWL: " + message + " " + " ".join(notes) + " Or raise --dl-budget.")
    else:
        warnings.append("OWL: " + message + " " + " ".join(notes) + " CI repeats the check with Konclude.")


SHACL_SEVERITIES = ("Violation", "Warning", "Info")


def shacl_results(report_graph):
    """{severity: number of validation results} of a SHACL validation report.

    Only the results the report itself lists are counted. A result nested under another as its
    sh:detail (what a value failed inside sh:node) is part of that result, not one of its own.
    """
    from rdflib import Namespace
    sh = Namespace("http://www.w3.org/ns/shacl#")
    counts = dict.fromkeys(SHACL_SEVERITIES, 0)
    for result in set(report_graph.objects(None, sh.result)):
        severity = str(report_graph.value(result, sh.resultSeverity)).rsplit("#", 1)[-1]
        counts[severity] = counts.get(severity, 0) + 1
    return counts


LONG_LIST = 20


def shapes_for_wellformedness_check(shapes_g):
    """(copy of the shapes with every long sh:in list shortened, problems found in the lists).

    The SHACL shapes for SHACL walk an RDF list from each of its nodes, so their cost grows with the
    square of its length, and a list of a few thousand codes takes many minutes. Each sh:in list is
    therefore checked here in one pass (every node has one rdf:first and one rdf:rest, and the list
    ends in rdf:nil without looping), and the copy handed to the SHACL shapes for SHACL keeps only
    the first LONG_LIST members of a long list. Everything else in the shapes is checked as usual.
    """
    import rdflib
    from rdflib import RDF, Namespace
    sh = Namespace("http://www.w3.org/ns/shacl#")
    copy = rdflib.Graph()
    for triple in shapes_g:
        copy.add(triple)
    problems = []
    for shape, head in shapes_g.subject_objects(sh["in"]):
        node, seen, nodes = head, set(), []
        while node != RDF.nil:
            firsts, rests = list(shapes_g.objects(node, RDF.first)), list(shapes_g.objects(node, RDF.rest))
            if node in seen or len(firsts) != 1 or len(rests) != 1:
                problems.append(f"the sh:in list of {shape} is not a well-formed RDF list")
                break
            seen.add(node)
            nodes.append(node)
            node = rests[0]
        else:
            if len(nodes) > LONG_LIST:
                copy.set((nodes[LONG_LIST - 1], RDF.rest, RDF.nil))
                for extra in nodes[LONG_LIST:]:
                    copy.remove((extra, None, None))
    return copy, problems


def check_shacl(shapes, valid, invalid, warning, ontology_graph, failures):
    """Shapes must be well-formed, and each fixture must get the result its name promises.

    valid     no result of any severity
    invalid   at least one violation
    warning   at least one warning and no violation

    No RDFS inference is applied. SHACL itself treats an instance of a subclass as an instance of the
    class, and that is all the shapes need. With RDFS inference an rdfs:range would make whatever a
    property points at a member of the expected class, and no reference to the wrong class could fail.
    """
    import rdflib
    from pyshacl import validate as shacl_validate

    shapes_g = rdflib.Graph()
    for s in shapes:
        try:
            shapes_g.parse(s, format="turtle")
        except Exception as e:
            failures.append(f"SHACL: shapes file {os.path.basename(s)} does not parse: {first_line(e)}")
            return

    # The shapes are checked against the SHACL shapes for SHACL once; they are the same for every fixture.
    checkable, problems = shapes_for_wellformedness_check(shapes_g)
    if problems:
        failures.append(f"SHACL: shapes are not valid SHACL: {problems[0]}")
        return
    try:
        shacl_validate(rdflib.Graph(), shacl_graph=checkable, inference="none", advanced=True, meta_shacl=True)
    except Exception as e:
        failures.append(f"SHACL: shapes are not valid SHACL: {first_line(e)}")
        return

    before = len(failures)
    cases = [(f, "valid") for f in valid] + [(f, "invalid") for f in invalid] + [(f, "warning") for f in warning]
    for fixture, kind in cases:
        name = os.path.basename(fixture)
        data_g = rdflib.Graph()
        try:
            data_g.parse(fixture, format="turtle")
        except Exception as e:
            failures.append(f"SHACL: fixture {name} does not parse: {first_line(e)}")
            continue
        try:
            _, report, _ = shacl_validate(
                data_g, shacl_graph=shapes_g, ont_graph=ontology_graph,
                inference="none", advanced=True, meta_shacl=False)
        except Exception as e:
            failures.append(f"SHACL: fixture {name} could not be validated: {first_line(e)}")
            continue
        found = shacl_results(report)
        if kind == "valid" and any(found.values()):
            raised = ", ".join(f"{n} {k.lower()}(s)" for k, n in found.items() if n)
            failures.append(f"SHACL: valid fixture did not conform: {name} ({raised})")
        elif kind == "invalid" and not found["Violation"]:
            failures.append(f"SHACL: invalid fixture was not rejected: {name}")
        elif kind == "warning" and (found["Violation"] or not found["Warning"]):
            failures.append(f"SHACL: warning fixture must raise a warning and no violation: {name} "
                            f"({found['Violation']} violation(s), {found['Warning']} warning(s))")
    if len(failures) == before:
        log(f"[validate] SHACL: {len(valid)} valid fixture(s) conform, "
            f"{len(invalid)} invalid fixture(s) rejected, {len(warning)} warning fixture(s) warn only.")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=None)
    ap.add_argument("--strict", action="store_true",
                    help="Treat missing tooling as failure (use in CI).")
    ap.add_argument("--dl-budget", type=float, default=None, metavar="SECONDS",
                    help="Time allowed for complete OWL 2 DL reasoning "
                         f"(default {DL_BUDGET_LOCAL}, or {DL_BUDGET_STRICT} with --strict).")
    args = ap.parse_args(argv)

    root = args.root or os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()
    onto_dir = os.path.join(root, "ontology", "ontology")
    imports_dir = os.path.join(root, "ontology", "imports")
    shapes_dir = os.path.join(root, "ontology", "shapes")
    fixtures_dir = os.path.join(root, "ontology", "validation", "sample_data")
    dl_budget = args.dl_budget if args.dl_budget is not None else (
        DL_BUDGET_STRICT if args.strict else DL_BUDGET_LOCAL)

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
    elif not java_available():
        tooling.append("OWL profile + reasoner skipped: no working Java runtime "
                       "(ROBOT needs Java 11 or later).")
    elif not robot_jar():
        tooling.append("OWL profile + reasoner skipped: ROBOT not found "
                       "(run python3 scripts/fetch_tools.py).")
    else:
        with tempfile.TemporaryDirectory() as tmp:
            full_nt = os.path.join(tmp, "full.nt")
            single_ontology_nt(full, full_nt)
            imported_nt = None
            if closure:
                imported_nt = os.path.join(tmp, "imported.nt")
                single_ontology_nt(imported, imported_nt)
            check_profile(full_nt, imported_nt, failures, tooling)
            from rdflib import URIRef
            known = load_known_unsatisfiable(imports_dir, failures)
            present = {iri for iri in known if (URIRef(iri), None, None) in full}
            check_consistency(full_nt, dl_budget, args.strict, failures, warnings, known, present)

    # --- 5. SHACL ---
    shapes = sorted(glob.glob(os.path.join(shapes_dir, "*.ttl")))
    fixtures = sorted(glob.glob(os.path.join(fixtures_dir, "*valid*.ttl")))
    invalid = [f for f in fixtures if "invalid" in os.path.basename(f).lower()]
    valid = [f for f in fixtures if f not in invalid]
    warning = sorted(glob.glob(os.path.join(fixtures_dir, "warning*.ttl")))
    if not shapes or not fixtures:
        warnings.append("SHACL skipped: shapes or fixtures not present yet.")
    elif not have("pyshacl"):
        tooling.append("SHACL skipped: pyshacl not installed (pip install pyshacl).")
    else:
        if not valid:
            warnings.append("SHACL: no valid fixtures — nothing proves the shapes accept good data.")
        if not invalid:
            warnings.append("SHACL: no invalid fixtures — nothing proves the shapes reject bad data.")
        check_shacl(shapes, valid, invalid, warning, full, failures)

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
