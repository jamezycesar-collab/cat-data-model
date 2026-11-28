#!/usr/bin/env python3
"""Time the OWL reasoners on the largest closure this repository can produce.

The input is the CAT ontology plus every vendored ontology (all of FIBO and
the OMG ontologies it imports), merged exactly as scripts/validate_ontology.py
merges an import closure. Run it when choosing or re-checking the reasoners the
validator uses; .github/workflows/reasoner-benchmark.yml runs it on a Linux
runner with a long time allowance.

Reasoners timed:
  ELK       via ROBOT; fast, covers the OWL 2 EL fragment
  HermiT    via ROBOT; complete for OWL 2 DL
  Konclude  optional (--konclude PATH); complete for OWL 2 DL, parallel

Usage:
  python3 scripts/benchmark_reasoners.py [--timeout SECONDS] [--konclude PATH]
"""
import argparse
import glob
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import validate_ontology as vo  # noqa: E402
import vendor_imports  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def timed(label, command, timeout):
    """Run one command; return a result row (label, outcome, seconds)."""
    started = time.time()
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
        outcome = "ok" if proc.returncode == 0 else f"exit {proc.returncode}"
        if proc.returncode:
            tail = [ln for ln in (proc.stdout + proc.stderr).splitlines() if ln.strip()][-3:]
            outcome += ": " + " | ".join(ln.strip()[:160] for ln in tail)
    except subprocess.TimeoutExpired:
        outcome = f"did not finish within {timeout:g} s"
    row = (label, outcome, time.time() - started)
    print(f"{row[0]:<28} {row[2]:>8.1f} s   {row[1]}", flush=True)
    return row


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--timeout", type=float, default=600, metavar="SECONDS",
                    help="Time allowed per complete reasoner (default 600).")
    ap.add_argument("--konclude", default=None, metavar="PATH",
                    help="Konclude binary to include in the benchmark.")
    args = ap.parse_args(argv)

    if not vo.java_available() or not vo.robot_jar():
        print("Java and the ROBOT jar are required (python3 scripts/fetch_tools.py).", file=sys.stderr)
        return 1

    imports_dir = os.path.join(REPO, "ontology", "imports")
    failures = []
    local = vo.parse_local(sorted(glob.glob(os.path.join(REPO, "ontology", "ontology", "*.ttl"))), failures)
    everything = vendor_imports.load_manifest(imports_dir) or []
    full = local + vo.load_closure(imports_dir, everything, failures)
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(f"Input: CAT ontology + {len(everything)} vendored ontologies, {len(full)} triples.\n", flush=True)

    heap = os.environ.get("CAT_JAVA_XMX", "8G")
    robot = ["java", f"-Xmx{heap}", "-jar", vo.robot_jar()]
    with tempfile.TemporaryDirectory() as tmp:
        nt = os.path.join(tmp, "all.nt")
        vo.single_ontology_nt(full, nt)
        rows = [timed("ELK (ROBOT)", robot + ["reason", "--reasoner", "ELK", "--input", nt], 900)]
        if args.konclude:
            ofn = os.path.join(tmp, "all.ofn")
            rows.append(timed("convert to OWL functional", robot + ["convert", "--input", nt, "--output", ofn], 900))
            rows.append(timed("Konclude consistency", [args.konclude, "consistency", "-i", ofn], args.timeout))
            rows.append(timed("Konclude classification",
                              [args.konclude, "classification", "-i", ofn, "-o", os.path.join(tmp, "classes.owx")],
                              args.timeout))
        # HermiT last: it is the one most likely to use its whole time allowance.
        rows.append(timed("HermiT (ROBOT)", robot + ["reason", "--reasoner", "hermit", "--input", nt], args.timeout))

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(f"### Reasoner benchmark: {len(everything)} vendored ontologies, {len(full)} triples\n\n")
            fh.write("| Reasoner | Seconds | Outcome |\n|---|---:|---|\n")
            for label, outcome, seconds in rows:
                fh.write(f"| {label} | {seconds:.1f} | {outcome} |\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
