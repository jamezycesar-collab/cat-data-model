#!/usr/bin/env python3
"""Validate the CAT ontology: OWL consistency (reasoner) + SHACL conformance.

Exit 0 = pass, or nothing to validate yet.
Exit 1 = a real validation failure (push gate blocks / CI fails).

Used by:
  - the Claude Code PreToolUse push gate (.claude/hooks/gate_push.py)   [non-strict]
  - CI (.github/workflows/ontology-ci.yml)                              [--strict]

Failure semantics:
  - Reasoner inconsistency / unsatisfiable classes       -> FAIL (both modes)
  - A "valid" SHACL fixture that does not conform         -> FAIL (both modes)
  - Missing tooling (owlready2 / pyshacl / Java)          -> FAIL if --strict, else WARN
  - Missing shapes or fixtures (build not that far yet)   -> WARN (never fail)
  - No ontology TTL at all (build not started)            -> exit 0 (nothing to validate)
"""
import argparse
import glob
import os
import sys


def log(msg):
    print(msg, file=sys.stderr)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=None)
    ap.add_argument("--strict", action="store_true",
                    help="Treat missing tooling as failure (use in CI).")
    args = ap.parse_args()

    root = args.root or os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()
    onto_dir = os.path.join(root, "ontology", "ontology")
    shapes_dir = os.path.join(root, "ontology", "shapes")
    fixtures_dir = os.path.join(root, "ontology", "validation", "sample_data")

    ttl = sorted(glob.glob(os.path.join(onto_dir, "*.ttl")))
    if not ttl:
        log("[validate] no ontology TTL under ontology/ontology/ — nothing to validate.")
        return 0

    failures, warnings = [], []

    # --- OWL consistency via owlready2 + HermiT (needs Java) ---
    try:
        from owlready2 import sync_reasoner, World
        world = World()
        for f in ttl:
            world.get_ontology("file://" + os.path.abspath(f)).load()
        try:
            with world.get_ontology("http://cat/_validate_merge"):
                sync_reasoner(world, infer_property_values=False)
            unsat = list(world.inconsistent_classes())
            if unsat:
                failures.append("OWL: unsatisfiable classes: "
                                + ", ".join(str(c) for c in unsat))
            else:
                log("[validate] OWL reasoner: consistent, 0 unsatisfiable classes.")
        except Exception as e:
            failures.append(f"OWL reasoner error: {e}")
    except ImportError:
        (failures if args.strict else warnings).append(
            "owlready2 not installed (pip install owlready2; HermiT needs Java).")

    # --- SHACL conformance via pyshacl ---
    shapes = sorted(glob.glob(os.path.join(shapes_dir, "*.ttl")))
    valid_fixtures = sorted(glob.glob(os.path.join(fixtures_dir, "*valid*.ttl")))
    if shapes and valid_fixtures:
        try:
            from pyshacl import validate as shacl_validate
            import rdflib
            shapes_g = rdflib.Graph()
            for s in shapes:
                shapes_g.parse(s, format="turtle")
            for fx in valid_fixtures:
                data_g = rdflib.Graph()
                data_g.parse(fx, format="turtle")
                conforms, _, _ = shacl_validate(
                    data_g, shacl_graph=shapes_g, inference="rdfs", advanced=True)
                if not conforms:
                    failures.append(
                        f"SHACL: valid fixture did not conform: {os.path.basename(fx)}")
            if not any(f.startswith("SHACL") for f in failures):
                log("[validate] SHACL: all valid fixtures conform.")
        except ImportError:
            (failures if args.strict else warnings).append(
                "pyshacl/rdflib not installed (pip install pyshacl rdflib).")
    else:
        warnings.append("SHACL skipped: shapes or valid fixtures not present yet.")

    for w in warnings:
        log("[validate][warn] " + w)
    if failures:
        for fl in failures:
            log("[validate][FAIL] " + fl)
        log(f"[validate] FAILED with {len(failures)} issue(s).")
        return 1
    log("[validate] PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
