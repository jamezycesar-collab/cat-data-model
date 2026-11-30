#!/usr/bin/env python3
"""Time the OWL reasoners on the largest closure this repository can produce.

The input is the CAT ontology plus every vendored ontology (all of FIBO and
the OMG ontologies it imports), merged exactly as scripts/validate_ontology.py
merges an import closure. Run it when choosing or re-checking the reasoners the
validator uses; .github/workflows/reasoner-benchmark.yml runs it on a Linux
runner.

Rows timed:
  ELK, everything            via ROBOT; fast, covers the OWL 2 EL fragment
  Konclude, everything       optional (--konclude PATH); OWL 2 DL, parallel
  HermiT, schema axioms      via ROBOT; complete OWL 2 DL without the individuals
  HermiT, everything         via ROBOT; complete OWL 2 DL (skip: --hermit-timeout 0)

Each row reports the reasoner's verdict, not its exit code. Konclude prints
"consistent" and exits 0 even when it could not read its input, so any error
line it prints makes that row a failure. The script exits non-zero when a
reasoner could not be run at all; a timeout is a measurement, not a failure.

Konclude 0.7.0 needs its input prepared (prepare_for_konclude): it rejects
declarations of annotation properties, and it crashes on xsd:dateTimeStamp.

Usage:
  python3 scripts/benchmark_reasoners.py [--timeout SECONDS]
      [--hermit-timeout SECONDS] [--konclude PATH]
"""
import argparse
import glob
import os
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import validate_ontology as vo  # noqa: E402
import vendor_imports  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OWL_NOTHING = "http://www.w3.org/2002/07/owl#Nothing"
_EQUIVALENT = re.compile(r"<EquivalentClasses>(.*?)</EquivalentClasses>", re.S)
_IRI = re.compile(r'IRI="([^"]+)"')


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
    """Run one Konclude command. Returns (status, detail) like validate_ontology.reason()."""
    args = [binary, command, "-w", "AUTO", "-i", ofn] + (["-o", output] if output else [])
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return "timeout", []
    except OSError as exc:
        return "error", [str(exc)]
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


def describe(status, detail, timeout):
    """One-line outcome for a (status, detail) pair."""
    if status == "ok":
        return "consistent, 0 unsatisfiable classes"
    if status == "prepared":
        return "done"
    if status == "unsatisfiable":
        return f"{len(detail)} unsatisfiable class(es): " + ", ".join(d.rsplit("/", 1)[-1] for d in detail[:6])
    if status == "inconsistent":
        return "inconsistent"
    if status == "timeout":
        return f"did not finish within {timeout:g} s"
    return "FAILED TO RUN: " + " | ".join(d[:300] for d in detail)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--timeout", type=float, default=600, metavar="SECONDS",
                    help="Time allowed per reasoner run (default 600).")
    ap.add_argument("--hermit-timeout", type=float, default=None, metavar="SECONDS",
                    help="Time allowed for HermiT on everything (default: --timeout; 0 skips that row).")
    ap.add_argument("--konclude", default=None, metavar="PATH",
                    help="Konclude binary to include in the benchmark.")
    args = ap.parse_args(argv)
    hermit_timeout = args.timeout if args.hermit_timeout is None else args.hermit_timeout

    if not vo.java_available() or not vo.robot_jar():
        print("Java and the ROBOT jar are required (python3 scripts/fetch_tools.py).", file=sys.stderr)
        return 1
    os.environ.setdefault("CAT_JAVA_XMX", "8G")

    imports_dir = os.path.join(REPO, "ontology", "imports")
    failures = []
    local = vo.parse_local(sorted(glob.glob(os.path.join(REPO, "ontology", "ontology", "*.ttl"))), failures)
    everything = vendor_imports.load_manifest(imports_dir) or []
    full = local + vo.load_closure(imports_dir, everything, failures)
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(f"Input: CAT ontology + {len(everything)} vendored ontologies, {len(full)} triples.\n", flush=True)

    rows = []

    def timed(label, timeout, run):
        """Time run() -> (status, detail); record and print a row. Returns the status."""
        started = time.time()
        status, detail = run()
        rows.append((label, describe(status, detail, timeout), time.time() - started, status))
        print(f"{label:<36} {rows[-1][2]:>8.1f} s   {rows[-1][1]}", flush=True)
        return status

    def robot(*robot_args):
        """Run a ROBOT preparation step as a row; returns its status."""
        def run():
            try:
                proc = vo.run_robot(list(robot_args), timeout=900)
            except subprocess.TimeoutExpired:
                return "timeout", []
            if proc.returncode == 0:
                return "prepared", []
            return "error", [ln.strip() for ln in (proc.stdout + proc.stderr).splitlines() if ln.strip()][-3:]
        return run

    with tempfile.TemporaryDirectory() as tmp:
        nt = os.path.join(tmp, "all.nt")
        vo.single_ontology_nt(full, nt)
        timed("ELK, everything", 900, lambda: vo.reason(nt, "ELK", 900))

        if args.konclude:
            logical, prepared = os.path.join(tmp, "logical.ofn"), os.path.join(tmp, "konclude.ofn")
            if timed("  prepare Konclude input", 900,
                     robot("remove", "--input", nt, "--axioms", "annotation", "--output", logical)) == "prepared":
                prepare_for_konclude(logical, prepared)
                timed("Konclude consistency, everything", args.timeout,
                      lambda: konclude(args.konclude, "consistency", prepared, args.timeout))
                timed("Konclude classification, everything", args.timeout,
                      lambda: konclude(args.konclude, "classification", prepared, args.timeout,
                                       os.path.join(tmp, "classes.owx")))

        schema = os.path.join(tmp, "schema.ofn")
        if timed("  prepare schema axioms", 900,
                 robot("remove", "--input", nt, "--axioms", "abox", "--output", schema)) == "prepared":
            timed("HermiT, schema axioms", args.timeout, lambda: vo.reason(schema, "hermit", args.timeout))
        # HermiT on everything last: it is the one most likely to use its whole time allowance.
        if hermit_timeout > 0:
            timed("HermiT, everything", hermit_timeout, lambda: vo.reason(nt, "hermit", hermit_timeout))

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(f"### Reasoner benchmark: {len(everything)} vendored ontologies, {len(full)} triples\n\n")
            fh.write("| Run | Seconds | Outcome |\n|---|---:|---|\n")
            for label, outcome, seconds, _ in rows:
                fh.write(f"| {label.strip()} | {seconds:.1f} | {outcome} |\n")

    broken = [label.strip() for label, _, _, status in rows if status == "error"]
    if broken:
        print("\nCould not run: " + "; ".join(broken), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
