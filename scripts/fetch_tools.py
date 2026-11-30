#!/usr/bin/env python3
"""Download the pinned external tools the ontology validator runs.

Tools are too large to commit, so each is pinned here by version, URL and
SHA-256 and downloaded into .tools/ (git-ignored) on first use. A download
whose checksum does not match is deleted and reported as a failure.

  robot.jar   ROBOT (https://robot.obolibrary.org), BSD-3-Clause. Provides the
              OWL 2 DL profile check and the ELK and HermiT reasoners used by
              scripts/validate_ontology.py. Needs Java 11 or later.

  konclude    Konclude (https://github.com/konclude/Konclude), LGPL-3.0. A
              parallel OWL 2 DL reasoner the validator uses when HermiT cannot
              finish a very large import closure. Optional (--with-konclude),
              and published for Linux x86-64 only; it also needs the system
              libraries libpcre3 and libglib2.0-0. On another platform, set
              $KONCLUDE to a binary or to a wrapper that runs one.

Usage:
  python3 scripts/fetch_tools.py                  download anything missing, verify all
  python3 scripts/fetch_tools.py --with-konclude  also fetch Konclude (Linux x86-64)
  python3 scripts/fetch_tools.py --check          verify only; never touches the network

To move to a new ROBOT release, change its version, url and sha256 below (the
release page lists the checksum) and re-run the validator self-tests.
"""
import argparse
import hashlib
import os
import platform
import sys
import urllib.request
import zipfile

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOOLS_DIR = os.path.join(REPO, ".tools")

TOOLS = {
    "robot.jar": {
        "version": "1.9.11",
        "url": "https://github.com/ontodev/robot/releases/download/v1.9.11/robot.jar",
        "sha256": "53cd275c8e4c0dad1fc2c1c34174876795cd7d6b6926e1444adcbb0cb3c7ab26",
    },
}

# Optional tools, fetched only on request. Each is a zip archive unpacked into
# .tools/<name>/; "binary" is the executable's path inside the archive.
ARCHIVES = {
    "konclude": {
        "version": "0.7.0-1138",
        "url": "https://github.com/konclude/Konclude/releases/download/v0.7.0-1138/"
               "Konclude-v0.7.0-1138-Linux-x64-GCC-Static-Qt5.12.10.zip",
        "sha256": "37216c18f45a80165aec1e76aeefd62d933d6a3f8f134c5aca0707c676fda76e",
        "binary": "Konclude-v0.7.0-1138-Linux-x64-GCC-Static-Qt5.12.10/Binaries/Konclude",
        "platform": ("Linux", "x86_64"),
    },
}


def log(msg):
    print(msg, file=sys.stderr)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def tool_path(name):
    """Where a pinned tool lives on disk (whether or not it has been fetched)."""
    return os.path.join(TOOLS_DIR, name)


def verified(name):
    """True if the tool is present and matches its pinned checksum."""
    path = tool_path(name)
    return os.path.exists(path) and sha256_file(path) == TOOLS[name]["sha256"]


def konclude_path():
    """Where the pinned Konclude binary lives once fetched (whether or not it has been)."""
    return os.path.join(TOOLS_DIR, "konclude", ARCHIVES["konclude"]["binary"])


def archive_supported(name):
    """True if the archive's binary runs on this machine."""
    return (platform.system(), platform.machine()) == ARCHIVES[name]["platform"]


def archive_present(name):
    """True if the archive was fetched: its checksum-verified zip and its binary are both there."""
    spec, zip_path = ARCHIVES[name], tool_path(name + ".zip")
    return (os.path.exists(os.path.join(TOOLS_DIR, name, spec["binary"]))
            and os.path.exists(zip_path) and sha256_file(zip_path) == spec["sha256"])


def fetch_archive(name):
    """Download, verify and unpack one archive. Raises RuntimeError on a checksum mismatch."""
    spec, zip_path, target = ARCHIVES[name], tool_path(name + ".zip"), os.path.join(TOOLS_DIR, name)
    fetch(name + ".zip", spec)
    with zipfile.ZipFile(zip_path) as archive:
        root = os.path.realpath(target)
        for member in archive.namelist():
            if not os.path.realpath(os.path.join(target, member)).startswith(root + os.sep):
                raise RuntimeError(f"{name}: archive member escapes its folder: {member}")
        archive.extractall(target)
    os.chmod(os.path.join(target, spec["binary"]), 0o755)


def fetch(name, spec=None):
    """Download one tool and verify it. Raises RuntimeError on a checksum mismatch."""
    spec, path = spec or TOOLS[name], tool_path(name)
    os.makedirs(TOOLS_DIR, exist_ok=True)
    partial = path + ".part"
    req = urllib.request.Request(spec["url"], headers={"User-Agent": "cat-data-model-tools"})
    with urllib.request.urlopen(req, timeout=300) as resp, open(partial, "wb") as out:
        for chunk in iter(lambda: resp.read(1 << 20), b""):
            out.write(chunk)
    actual = sha256_file(partial)
    if actual != spec["sha256"]:
        os.remove(partial)
        raise RuntimeError(f"{name}: checksum mismatch (expected {spec['sha256']}, got {actual})")
    os.replace(partial, path)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true",
                    help="Verify only; do not download.")
    ap.add_argument("--with-konclude", action="store_true",
                    help="Also fetch Konclude (Linux x86-64 only).")
    args = ap.parse_args(argv)

    failed = False
    for name, spec in TOOLS.items():
        if verified(name):
            log(f"[tools] {name} {spec['version']}: present, checksum OK.")
            continue
        if args.check:
            state = "checksum mismatch" if os.path.exists(tool_path(name)) else "missing"
            log(f"[tools][FAIL] {name} {spec['version']}: {state} (run scripts/fetch_tools.py).")
            failed = True
            continue
        try:
            log(f"[tools] {name} {spec['version']}: downloading {spec['url']} ...")
            fetch(name)
            log(f"[tools] {name} {spec['version']}: downloaded, checksum OK.")
        except Exception as e:
            log(f"[tools][FAIL] {name}: {(str(e).strip().splitlines() or [type(e).__name__])[0]}")
            failed = True

    for name in (["konclude"] if args.with_konclude else []):
        spec = ARCHIVES[name]
        if not archive_supported(name):
            log(f"[tools] {name} {spec['version']}: skipped, published for "
                f"{' '.join(spec['platform'])} only (this is {platform.system()} {platform.machine()}). "
                "Set $KONCLUDE to a binary or wrapper to use one here.")
        elif archive_present(name):
            log(f"[tools] {name} {spec['version']}: present, checksum OK.")
        elif args.check:
            log(f"[tools][FAIL] {name} {spec['version']}: missing (run scripts/fetch_tools.py --with-konclude).")
            failed = True
        else:
            try:
                log(f"[tools] {name} {spec['version']}: downloading {spec['url']} ...")
                fetch_archive(name)
                log(f"[tools] {name} {spec['version']}: downloaded, checksum OK.")
            except Exception as e:
                log(f"[tools][FAIL] {name}: {(str(e).strip().splitlines() or [type(e).__name__])[0]}")
                failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
