#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Put the pinned specification PDFs in primary-sources/, and check each against its SHA-256.

The specifications are copyrighted and, from CAT IM v4.2.0 r4 on, are not
committed. guardrails/spec_pins.json gives each pinned PDF its file name, its
SHA-256 and, where it is not committed, the address it is downloaded from.
This script downloads a pinned PDF that is not in primary-sources/, and
checks the hash of every pinned PDF, downloaded or already there. A file
whose hash differs is not the pinned version: it is removed if this script
downloaded it, and the script fails either way.

CI runs this before the validators. Locally, run it once, or put the PDF in
primary-sources/ by hand.

Usage:
  python3 guardrails/fetch_pinned_specs.py           # download what is missing, check all
  python3 guardrails/fetch_pinned_specs.py --check   # check only; never download
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PINS_FILE = Path(__file__).parent / "spec_pins.json"
SOURCES = REPO / "primary-sources"
# A plain client name. The site refuses a request with no User-Agent.
USER_AGENT = "pinned-spec-fetch/1.0"
TIMEOUT_SECONDS = 120
# No pinned specification is this large; a longer body is not one.
MAX_BYTES = 50 * 1024 * 1024


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url: str, target: Path) -> None:
    """Fetch url to target. The address must be https."""
    if not url.startswith("https://"):
        raise ValueError(f"{url}: only https addresses are downloaded")
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310 - https only, checked above
        body = response.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError(f"{url}: more than {MAX_BYTES} bytes")
    target.write_bytes(body)


def fetch(pins: dict, check_only: bool, sources: Path = SOURCES, get=download) -> list[str]:
    """Problems found. Empty when every pinned PDF is present and has its pinned hash."""
    problems: list[str] = []
    for name, pin in pins.items():
        if not isinstance(pin, dict) or "filename" not in pin or "sha256" not in pin:
            continue
        path = sources / pin["filename"]
        fetched = False
        if not path.exists():
            url = pin.get("download_url")
            if check_only or not url:
                why = "and --check does not download" if url else "and spec_pins.json gives no download_url for it"
                problems.append(f"{name}: {pin['filename']} is not in primary-sources/, {why}")
                continue
            try:
                get(url, path)
            except (urllib.error.URLError, OSError, ValueError) as error:
                problems.append(f"{name}: could not download {url}: {error}")
                continue
            fetched = True
            print(f"[fetch-specs] downloaded {pin['filename']}")
        actual = sha256_of(path)
        if actual != pin["sha256"]:
            if fetched:
                path.unlink()
            problems.append(
                f"{name}: {pin['filename']} has SHA-256 {actual}, and spec_pins.json pins {pin['sha256']}: "
                f"it is not version {pin.get('version', '?')}" + (" (the download was removed)" if fetched else ""))
        else:
            print(f"[fetch-specs] {pin['filename']}: SHA-256 matches the pin ({pin.get('version', '?')})")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="check the hashes; never download")
    args = parser.parse_args()
    pins = json.loads(PINS_FILE.read_text(encoding="utf-8"))
    problems = fetch(pins, args.check)
    for problem in problems:
        print(f"[fetch-specs][FAIL] {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
