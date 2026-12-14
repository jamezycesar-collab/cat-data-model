#!/usr/bin/env python3
"""Index and verify the vendored ontologies under ontology/imports/.

The CAT ontology never fetches an owl:imports target from the network. Every
ontology it can import (the FIBO release and everything FIBO itself imports) is
vendored under ontology/imports/ and described by ontology/imports/manifest.json.
scripts/validate_ontology.py resolves imports through that manifest, so the
reasoner sees exactly the pinned, checksummed copies.

Commands:
  index   Rebuild manifest.json from the files on disk. Run after adding or
          refreshing vendored files, then commit the result.
  fetch-missing
          The only command that uses the network. Downloads every import that
          no vendored file satisfies from its own IRI into external/, repeating
          until the set is closed, then rebuilds the manifest. Only hosts in
          FETCH_HOSTS are contacted.
  check   Verify the committed manifest still matches the files (same set, same
          checksums, same ontology IRIs and imports) and that the vendored set
          is closed: every owl:imports of every vendored ontology resolves to
          another vendored ontology. Exit 1 on any difference. CI runs this.

Vendored files are never edited by hand. Provenance (source URL, release,
archive checksum, licence) is recorded in ontology/imports/README.md.

Usage:
  python3 scripts/vendor_imports.py index
  python3 scripts/vendor_imports.py fetch-missing
  python3 scripts/vendor_imports.py check
"""
import argparse
import hashlib
import json
import os
import sys

MANIFEST_NAME = "manifest.json"
# Hosts `fetch-missing` may download from. An import on any other host is
# reported and left for a person to review and vendor by hand.
FETCH_HOSTS = {"www.omg.org", "spec.edmcouncil.org", "www.w3.org"}
# RDF serialisations we index, by file extension. XML catalogs are not ontologies.
FORMATS = {".ttl": "turtle", ".rdf": "xml", ".owl": "xml", ".nt": "nt"}


def log(msg):
    print(msg, file=sys.stderr)


def norm(iri):
    """Comparison key for an ontology IRI: ignore a trailing '/' or '#'."""
    return str(iri).rstrip("/#")


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def ontology_files(imports_dir):
    """Relative POSIX paths of every indexable RDF file under imports_dir, sorted."""
    out = []
    for base, _dirs, files in os.walk(imports_dir):
        for name in files:
            if os.path.splitext(name)[1].lower() in FORMATS:
                rel = os.path.relpath(os.path.join(base, name), imports_dir)
                out.append(rel.replace(os.sep, "/"))
    return sorted(out)


def describe(imports_dir, rel):
    """Parse one vendored file and return its manifest entry.

    Raises ValueError if the file does not declare exactly one owl:Ontology.
    """
    import rdflib
    from rdflib.namespace import OWL, RDF

    path = os.path.join(imports_dir, rel)
    g = rdflib.Graph()
    g.parse(path, format=FORMATS[os.path.splitext(rel)[1].lower()])
    ontologies = sorted({str(s) for s in g.subjects(RDF.type, OWL.Ontology)})
    if len(ontologies) != 1:
        raise ValueError(f"{rel}: expected exactly one owl:Ontology, found {len(ontologies)}")
    iri = ontologies[0]
    subject = rdflib.URIRef(iri)
    versions = sorted(str(o) for o in g.objects(subject, OWL.versionIRI))
    return {
        "iri": iri,
        "version_iri": versions[0] if versions else None,
        "path": rel,
        "sha256": sha256_file(path),
        "triples": len(g),
        "imports": sorted(str(o) for o in g.objects(subject, OWL.imports)),
    }


def build(imports_dir):
    """Return (entries, problems) for everything on disk."""
    entries, problems = [], []
    for rel in ontology_files(imports_dir):
        try:
            entries.append(describe(imports_dir, rel))
        except Exception as e:
            first_line = (str(e).strip().splitlines() or [type(e).__name__])[0]
            problems.append(f"{rel}: {first_line}")
    return entries, problems


def lookup_table(entries):
    """Map normalised IRI (ontology IRI and version IRI) -> manifest entry."""
    table = {}
    for e in entries:
        table[norm(e["iri"])] = e
        if e.get("version_iri"):
            table[norm(e["version_iri"])] = e
    return table


def duplicate_iris(entries):
    """Ontology IRIs declared by more than one vendored file."""
    seen, dupes = {}, []
    for e in entries:
        key = norm(e["iri"])
        if key in seen:
            dupes.append(f"{e['iri']} declared by both {seen[key]} and {e['path']}")
        else:
            seen[key] = e["path"]
    return dupes


def unresolved_imports(entries):
    """{import IRI: [paths that import it]} for imports with no vendored target."""
    table = lookup_table(entries)
    missing = {}
    for e in entries:
        for imp in e["imports"]:
            if norm(imp) not in table:
                missing.setdefault(imp, []).append(e["path"])
    return missing


def load_manifest(imports_dir):
    """Return the manifest's ontology entries, or None if there is no manifest."""
    path = os.path.join(imports_dir, MANIFEST_NAME)
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)["ontologies"]


def write_manifest(imports_dir, entries):
    doc = {
        "_comment": "Generated by scripts/vendor_imports.py index. Do not edit by hand.",
        "ontologies": entries,
    }
    with open(os.path.join(imports_dir, MANIFEST_NAME), "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=2, sort_keys=True)
        fh.write("\n")


def cmd_index(imports_dir):
    entries, problems = build(imports_dir)
    problems += duplicate_iris(entries)
    if problems:
        for p in problems:
            log("[vendor][FAIL] " + p)
        return 1
    write_manifest(imports_dir, entries)
    log(f"[vendor] indexed {len(entries)} ontologies "
        f"({sum(e['triples'] for e in entries)} triples) into {MANIFEST_NAME}.")
    missing = unresolved_imports(entries)
    for imp in sorted(missing):
        log(f"[vendor][warn] import not vendored: {imp} (imported by {len(missing[imp])} file(s))")
    if missing:
        log(f"[vendor] {len(missing)} import(s) are not vendored yet; `check` will fail until they are.")
    return 0


def cmd_check(imports_dir):
    committed = load_manifest(imports_dir)
    if committed is None:
        if ontology_files(imports_dir):
            log(f"[vendor][FAIL] vendored files exist but {MANIFEST_NAME} is missing; run `index`.")
            return 1
        log("[vendor] nothing vendored — nothing to check.")
        return 0

    entries, problems = build(imports_dir)
    problems += duplicate_iris(entries)

    old = {e["path"]: e for e in committed}
    new = {e["path"]: e for e in entries}
    for path in sorted(set(old) - set(new)):
        problems.append(f"{path}: listed in the manifest but missing on disk")
    for path in sorted(set(new) - set(old)):
        problems.append(f"{path}: on disk but not in the manifest (run `index`)")
    for path in sorted(set(old) & set(new)):
        if old[path]["sha256"] != new[path]["sha256"]:
            problems.append(f"{path}: checksum differs from the manifest (vendored files must not be edited)")
        elif old[path] != new[path]:
            problems.append(f"{path}: manifest entry is stale (run `index`)")

    missing = unresolved_imports(entries)
    for imp in sorted(missing):
        problems.append(f"import not vendored: {imp} (imported by {', '.join(missing[imp][:3])}"
                        + (f" and {len(missing[imp]) - 3} more" if len(missing[imp]) > 3 else "") + ")")

    if problems:
        for p in problems:
            log("[vendor][FAIL] " + p)
        log(f"[vendor] FAILED with {len(problems)} issue(s).")
        return 1
    log(f"[vendor] PASSED — {len(entries)} vendored ontologies match the manifest "
        "and every import resolves locally.")
    return 0


def external_path(iri, content_type):
    """Where a fetched ontology is stored: external/<host>/<path>.<ext>."""
    from urllib.parse import urlparse
    u = urlparse(iri)
    ext = ".ttl" if "turtle" in content_type else ".rdf"
    return "external/" + u.netloc + "/" + u.path.strip("/") + ext


def fetch_one(imports_dir, iri):
    """Download one ontology from its IRI into external/. Returns the relative path.

    The download is kept only if it parses and declares the ontology that was
    asked for; otherwise ValueError is raised and nothing is left on disk.
    """
    import urllib.request
    from urllib.parse import urlparse

    u = urlparse(iri)
    if u.scheme != "https" or u.netloc not in FETCH_HOSTS:
        raise ValueError(f"host not on the fetch allowlist ({u.netloc or iri}); "
                         "vendor it by hand after reviewing the source")
    req = urllib.request.Request(iri, headers={
        "Accept": "text/turtle, application/rdf+xml;q=0.9",
        "User-Agent": "cat-data-model-vendoring",
    })
    with urllib.request.urlopen(req, timeout=60) as resp:
        final = urlparse(resp.geturl())
        if final.scheme != "https" or final.netloc not in FETCH_HOSTS:
            raise ValueError(f"redirected off the allowlist to {resp.geturl()}")
        content_type = resp.headers.get("Content-Type", "")
        body = resp.read()

    rel = external_path(iri, content_type)
    path = os.path.join(imports_dir, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(body)
    try:
        entry = describe(imports_dir, rel)
        if norm(iri) not in (norm(entry["iri"]), norm(entry["version_iri"] or "")):
            raise ValueError(f"served ontology {entry['iri']} is not the one requested")
    except Exception:
        os.remove(path)
        raise
    return rel


def cmd_fetch_missing(imports_dir):
    """Download unresolved imports from their IRIs until the vendored set is closed."""
    failed = {}
    for _round in range(20):
        entries, problems = build(imports_dir)
        if problems:
            for p in problems:
                log("[vendor][FAIL] " + p)
            return 1
        todo = sorted(set(unresolved_imports(entries)) - set(failed))
        if not todo:
            break
        for iri in todo:
            try:
                log(f"[vendor] fetched {iri} -> {fetch_one(imports_dir, iri)}")
            except Exception as e:
                failed[iri] = (str(e).strip().splitlines() or [type(e).__name__])[0]
    for iri in sorted(failed):
        log(f"[vendor][FAIL] could not fetch {iri}: {failed[iri]}")
    return max(cmd_index(imports_dir), 1 if failed else 0)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("command", choices=["index", "check", "fetch-missing"])
    ap.add_argument("--root", default=None, help="Repository root (default: cwd).")
    args = ap.parse_args(argv)

    root = args.root or os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()
    imports_dir = os.path.join(root, "ontology", "imports")
    if not os.path.isdir(imports_dir):
        log("[vendor] no ontology/imports/ directory — nothing vendored.")
        return 0
    commands = {"index": cmd_index, "check": cmd_check, "fetch-missing": cmd_fetch_missing}
    return commands[args.command](imports_dir)


if __name__ == "__main__":
    sys.exit(main())
