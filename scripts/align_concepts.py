#!/usr/bin/env python3
"""P1 Align: check the concept alignment against the vendored ontologies.

ontology/alignment/concept_alignment.csv is written by hand. It gives, for
each concept in ontology/extract/scope.csv, the FIBO or OMG Commons class it
is aligned to, the kind of match, and the reason:

  subclass   every instance of the concept is an instance of the target class
  close      the target is the nearest class, but the two are not the same kind
             of thing, or the target covers only some of the rows
  none       no suitable class was found in the vendored ontologies

The choice of target and of match kind is a judgement and is labelled
[INFERRED]. What this script establishes is labelled [VERIFIED]: that each
target IRI is a class defined in a vendored file, with the label and
definition copied from that file.

It writes, under ontology/alignment/:

  alignment_resolved.csv   the table with each target's label, definition,
                           ontology, version and file, read from the vendored copy
  P1_ALIGN_REPORT.md       counts, the table by subject area, and what the
                           subclass targets would import

Usage:
  python3 scripts/align_concepts.py            check the table and write the files
  python3 scripts/align_concepts.py --check    fail if the committed files are stale
  python3 scripts/align_concepts.py --probe [--strict] [--dl-budget SECONDS]
        build a throwaway ontology that asserts every subclass match at once,
        with the subtype links the DDL states, and run the ontology validator
        on it: the matches must be consistent together and leave no class
        unsatisfiable. The targets import about half of FIBO, on which HermiT
        does not finish, so --dl-budget (default 120) caps the time it is given
        before the validator falls back to HermiT on the schema axioms and to
        Konclude.
"""
import argparse
import collections
import csv
import io
import os
import sys
import tempfile

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import vendor_imports  # noqa: E402

ALIGN_DIR = os.path.join("ontology", "alignment")
TABLE = os.path.join(ALIGN_DIR, "concept_alignment.csv")
SCOPE = os.path.join("ontology", "extract", "scope.csv")
RELATIONSHIPS = os.path.join("ontology", "extract", "relationships.csv")
ENTITIES = os.path.join("ontology", "extract", "entities.csv")
IMPORTS = os.path.join("ontology", "imports")
KNOWN_ISSUES = os.path.join(IMPORTS, "known_issues.json")
MATCHES = ("subclass", "close", "none")
PROBE_BASE = "https://w3id.org/cat-tlc/probe/"
PREFIXES = {"https://spec.edmcouncil.org/fibo/ontology/": "fibo:", "https://www.omg.org/spec/Commons/": "cmns:",
            "https://www.omg.org/spec/LCC/": "lcc:"}


def log(msg):
    print(msg, file=sys.stderr)


def read_csv(rel):
    with open(os.path.join(REPO, rel), encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def short(iri):
    for long, prefix in PREFIXES.items():
        if iri.startswith(long):
            return prefix + iri[len(long):]
    return iri


def ontology_of(iri):
    """The ontology IRI a class IRI belongs to: FIBO and Commons classes are <ontology IRI><local name>."""
    return iri[:iri.rfind("/") + 1]


class Vendored:
    """Looks classes up in the vendored files, parsing each file only when it is first needed."""

    def __init__(self):
        self.entries = vendor_imports.load_manifest(os.path.join(REPO, IMPORTS)) or []
        # ontology IRI and version IRI both lead to the entry, as in the validator
        self.by_iri = vendor_imports.lookup_table(self.entries)
        self.graphs = {}

    def entry(self, ontology_iri):
        return self.by_iri.get(vendor_imports.norm(ontology_iri))

    def graph(self, entry):
        if entry["path"] not in self.graphs:
            import rdflib
            path = os.path.join(REPO, IMPORTS, entry["path"])
            g = rdflib.Graph()
            g.parse(path, format=vendor_imports.FORMATS[os.path.splitext(path)[1]])
            self.graphs[entry["path"]] = g
        return self.graphs[entry["path"]]

    def describe(self, iri):
        """(entry, label, definition) for a class IRI, or (entry or None, None, None) if it is not defined there."""
        from rdflib import OWL, RDF, RDFS, URIRef
        from rdflib.namespace import SKOS
        entry = self.entry(ontology_of(iri))
        if not entry:
            return None, None, None
        g, node = self.graph(entry), URIRef(iri)
        label = next(g.objects(node, RDFS.label), None)
        if (node, RDF.type, OWL.Class) not in g or label is None:
            return entry, None, None
        return entry, str(label), " ".join(str(next(g.objects(node, SKOS.definition), "")).split())

    def closure(self, ontology_iris):
        """Every vendored ontology reachable through owl:imports from the given ontologies."""
        seen, todo = {}, [vendor_imports.norm(i) for i in ontology_iris]
        while todo:
            iri = todo.pop()
            entry = self.by_iri.get(iri)
            if entry is None or entry["path"] in seen:
                continue
            seen[entry["path"]] = entry
            todo += [vendor_imports.norm(i) for i in entry.get("imports", [])]
        return list(seen.values())


def check_table(rows, scope, vendored):
    """Problems with the hand-written table, and the resolved rows."""
    problems, resolved = [], []
    concepts = [r["concept"] for r in rows]
    in_scope = {s["concept"]: s for s in scope}
    for name, count in collections.Counter(concepts).items():
        if count > 1:
            problems.append(f"{name}: listed {count} times")
    for name in sorted(set(in_scope) - set(concepts)):
        problems.append(f"{name}: in scope but not in the alignment table")
    for name in sorted(set(concepts) - set(in_scope)):
        problems.append(f"{name}: in the alignment table but not in scope")
    for r in rows:
        name, match, iri = r["concept"], r["match"], r["target_iri"].strip()
        if match not in MATCHES:
            problems.append(f"{name}: match '{match}' is not one of {', '.join(MATCHES)}")
            continue
        if not r["rationale"].strip():
            problems.append(f"{name}: no rationale")
        entry = label = definition = None
        if match == "none":
            if iri:
                problems.append(f"{name}: match is 'none' but a target is given")
        elif not iri:
            problems.append(f"{name}: match is '{match}' but no target is given")
        else:
            entry, label, definition = vendored.describe(iri)
            if entry is None:
                problems.append(f"{name}: {iri} is not in a vendored ontology")
            elif label is None:
                problems.append(f"{name}: {iri} is not a class defined in {entry['path']}")
        s = in_scope.get(name, {})
        resolved.append({
            "concept": name, "kind": s.get("kind", ""), "area": s.get("area", ""), "match": match,
            "target_iri": iri, "target_label": label or "",
            "target_check": "" if match == "none" else "[VERIFIED]" if label else "NOT FOUND",
            "target_ontology": entry["iri"] if entry and label else "",
            "target_version_iri": (entry.get("version_iri") or "") if entry and label else "",
            "target_file": os.path.join(IMPORTS, entry["path"]).replace(os.sep, "/") if entry and label else "",
            "match_basis": "[INFERRED]",
            "rationale": " ".join(r["rationale"].split()),
            "target_definition": definition or "",
        })
    return problems, resolved


def subtype_links(resolved):
    """(subtype, supertype) pairs the DDL states: a foreign key that is the entity's whole primary key."""
    in_table = {r["concept"] for r in resolved}
    links = []
    for r in read_csv(RELATIONSHIPS):
        if (r["cardinality"] == "1:1" and "column_comment" in r["evidence"]
                and (r["source_resolves"], r["target_resolves"]) == ("yes", "yes")
                and r["source_entity"] in in_table and r["target_entity"] in in_table):
            links.append((r["source_entity"], r["target_entity"]))
    return sorted(set(links))


def summarise(resolved, vendored):
    import json
    subclass_ontologies = sorted({r["target_ontology"] for r in resolved if r["match"] == "subclass"})
    closure = vendored.closure(subclass_ontologies)
    with open(os.path.join(REPO, KNOWN_ISSUES), encoding="utf-8") as fh:
        known = sorted(json.load(fh).get("unsatisfiable_classes", {}))
    closure_iris = {vendor_imports.norm(e["iri"]) for e in closure}
    return {
        "by_match": dict(collections.Counter(r["match"] for r in resolved)),
        "by_match_and_kind": {k: dict(collections.Counter(r["match"] for r in resolved if r["kind"] == k))
                              for k in sorted({r["kind"] for r in resolved})},
        "targets": len({r["target_iri"] for r in resolved if r["target_iri"]}),
        "target_ontologies": dict(sorted(collections.Counter(
            short(r["target_ontology"]) for r in resolved if r["target_ontology"]).items())),
        "subclass_ontologies": subclass_ontologies,
        "closure_size": len(closure),
        "vendored_total": len(vendored.entries),
        "known_issue_classes_in_closure": [k for k in known if vendor_imports.norm(ontology_of(k)) in closure_iris],
        "subtype_links": subtype_links(resolved),
    }


def to_csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def report(resolved, s):
    by = s["by_match"]
    lines = [
        "# P1 Align report",
        "",
        "Generated by `scripts/align_concepts.py` from `ontology/alignment/concept_alignment.csv` and the vendored",
        "ontologies. Do not edit by hand; edit the table and re-run the script.",
        "",
        "## What is verified and what is judgement",
        "",
        "- **[VERIFIED]** Each target IRI is a class defined in a vendored file under `ontology/imports/`. Its label and",
        "  definition in `alignment_resolved.csv` are copied from that file, and the file and its version IRI are recorded.",
        "- **[INFERRED]** The choice of target and of match kind is a judgement, made by comparing the DDL's description",
        "  of the entity with the target's definition. The rationale column gives the reason for each.",
        "- The subclass matches have been tested together with the reasoner (`--probe`); see the last section.",
        "",
        "## Summary",
        "",
        f"{len(resolved)} concepts: **{by.get('subclass', 0)} subclass**, **{by.get('close', 0)} close match**, "
        f"**{by.get('none', 0)} no match**. They use {s['targets']} distinct target classes.",
        "",
        "| Concept kind | Subclass | Close match | No match |",
        "|---|---:|---:|---:|",
    ]
    lines += [f"| {k} | {m.get('subclass', 0)} | {m.get('close', 0)} | {m.get('none', 0)} |"
              for k, m in s["by_match_and_kind"].items()]
    lines += ["", "| Match kind | Meaning |", "|---|---|",
              "| subclass | every instance of the concept is an instance of the target class |",
              "| close | the target is the nearest class, but the two are not the same kind of thing, or the target covers only some rows |",
              "| none | no suitable class was found in the vendored ontologies |"]
    areas = []
    for r in resolved:
        if r["area"] not in areas:
            areas.append(r["area"])
    lines += ["", "## Alignment by subject area"]
    for area in areas:
        lines += ["", f"### {area}", "", "| Concept | Match | Target | Target label | Reason |", "|---|---|---|---|---|"]
        for r in resolved:
            if r["area"] == area:
                target = f"`{short(r['target_iri'])}`" if r["target_iri"] else "-"
                lines.append(f"| `{r['concept']}` | {r['match']} | {target} | {r['target_label'] or '-'} | {r['rationale']} |")
    lines += ["", "## Concepts with no match", "",
              "These need a class of their own in P3, with no parent from FIBO or Commons:", ""]
    lines += [f"- `{r['concept']}`" for r in resolved if r["match"] == "none"]
    lines += ["", "## Where the targets come from", "", "| Ontology | Concepts aligned to it |", "|---|---:|"]
    lines += [f"| `{k}` | {v} |" for k, v in s["target_ontologies"].items()]
    lines += [
        "", "## What the subclass matches would import", "",
        f"The {by.get('subclass', 0)} subclass matches point into {len(s['subclass_ontologies'])} ontologies. Importing those brings in "
        f"**{s['closure_size']} of the {s['vendored_total']} vendored ontologies** through `owl:imports`.",
        "",
        "Classes listed in `ontology/imports/known_issues.json` that this import closure contains:",
    ]
    lines += [f"- `{short(k)}`" for k in s["known_issue_classes_in_closure"]] or ["- none"]
    lines += [
        "", "## Reasoner probe", "",
        "`python3 scripts/align_concepts.py --probe` builds a throwaway ontology with one class per subclass match,",
        "each declared a subclass of its target, plus the subtype links below, and runs the ontology validator on it.",
        "CI runs it in strict mode. It must find the result consistent, with no unsatisfiable class other than the",
        "known defects of the vendored files.",
        "",
        "Subtype links taken from the DDL (a foreign key that is the entity's whole primary key):", "",
    ]
    lines += [f"- `{a}` is a subtype of `{b}`" for a, b in s["subtype_links"]] or ["- none"]
    return "\n".join(lines) + "\n"


def render():
    """(problems, {file name: content}, resolved rows, summary)."""
    vendored = Vendored()
    rows, scope = read_csv(TABLE), read_csv(SCOPE)
    problems, resolved = check_table(rows, scope, vendored)
    order = {s["concept"]: i for i, s in enumerate(scope)}
    resolved.sort(key=lambda r: order.get(r["concept"], len(order)))
    if problems:
        return problems, {}, resolved, {}
    summary = summarise(resolved, vendored)
    return [], {"alignment_resolved.csv": to_csv(resolved), "P1_ALIGN_REPORT.md": report(resolved, summary)}, resolved, summary


def probe_ontology(resolved, summary):
    """Turtle for a throwaway ontology asserting every subclass match and the DDL's subtype links."""
    lines = ["@prefix owl: <http://www.w3.org/2002/07/owl#> .",
             "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .", "",
             f"<{PROBE_BASE}> a owl:Ontology ;"]
    lines.append("    owl:imports " + " ,\n        ".join(f"<{i}>" for i in summary["subclass_ontologies"]) + " .")
    subclass = {r["concept"]: r["target_iri"] for r in resolved if r["match"] == "subclass"}
    declared = set(subclass) | {c for link in summary["subtype_links"] for c in link}
    for name in sorted(declared):
        lines.append(f"<{PROBE_BASE}{name}> a owl:Class .")
    for name, target in sorted(subclass.items()):
        lines.append(f"<{PROBE_BASE}{name}> rdfs:subClassOf <{target}> .")
    for sub, sup in summary["subtype_links"]:
        lines.append(f"<{PROBE_BASE}{sub}> rdfs:subClassOf <{PROBE_BASE}{sup}> .")
    return "\n".join(lines) + "\n"


def probe(resolved, summary, strict, dl_budget):
    """Run the ontology validator on the probe ontology. Returns its exit code."""
    import validate_ontology
    with tempfile.TemporaryDirectory() as tmp:
        onto = os.path.join(tmp, "ontology", "ontology")
        os.makedirs(onto)
        with open(os.path.join(onto, "alignment-probe.ttl"), "w", encoding="utf-8") as fh:
            fh.write(probe_ontology(resolved, summary))
        os.symlink(os.path.join(REPO, IMPORTS), os.path.join(tmp, "ontology", "imports"))
        log(f"[align] probe: {sum(r['match'] == 'subclass' for r in resolved)} subclass matches, "
            f"{len(summary['subtype_links'])} subtype links, {summary['closure_size']} ontologies imported.")
        return validate_ontology.main(["--root", tmp, "--dl-budget", str(dl_budget)]
                                      + (["--strict"] if strict else []))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="Fail if the committed files are stale; write nothing.")
    ap.add_argument("--probe", action="store_true", help="Test the subclass matches together with the reasoner.")
    ap.add_argument("--strict", action="store_true", help="With --probe: run the validator in strict mode, as CI does.")
    ap.add_argument("--dl-budget", type=float, default=120, metavar="SECONDS",
                    help="With --probe: time allowed for HermiT on everything before the fallbacks run (default 120).")
    args = ap.parse_args(argv)

    problems, rendered, resolved, summary = render()
    if problems:
        for p in problems:
            log("[align][FAIL] " + p)
        log(f"[align] FAILED with {len(problems)} problem(s) in {TABLE}.")
        return 1
    if args.probe:
        return probe(resolved, summary, args.strict, args.dl_budget)
    target = os.path.join(REPO, ALIGN_DIR)
    if args.check:
        stale = [name for name, content in rendered.items()
                 if not os.path.exists(os.path.join(target, name))
                 or open(os.path.join(target, name), encoding="utf-8").read() != content]
        if stale:
            log("[align][FAIL] stale or missing under ontology/alignment/: " + ", ".join(sorted(stale))
                + ". Run python3 scripts/align_concepts.py and commit the result.")
            return 1
        log("[align] ontology/alignment/ is up to date.")
        return 0
    for name, content in rendered.items():
        with open(os.path.join(target, name), "w", encoding="utf-8", newline="") as fh:
            fh.write(content)
    by = summary["by_match"]
    log(f"[align] {len(resolved)} concepts: {by.get('subclass', 0)} subclass, {by.get('close', 0)} close, "
        f"{by.get('none', 0)} none; every target verified -> {ALIGN_DIR}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
