# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Tests for guardrails/fetch_pinned_specs.py. Nothing here uses the network."""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import fetch_pinned_specs as f  # noqa: E402

BODY = b"%PDF-1.7 the pinned specification"
SHA = hashlib.sha256(BODY).hexdigest()


def _pins(**more):
    return {"_comment": "not a pin", "spec": {"filename": "spec.pdf", "version": "1.0", "sha256": SHA, **more}}


def _serve(body, calls):
    def get(url, target):
        calls.append(url)
        target.write_bytes(body)
    return get


def test_a_missing_pdf_is_downloaded_and_checked(tmp_path):
    calls = []
    assert f.fetch(_pins(download_url="https://example.org/spec.pdf"), False, tmp_path, _serve(BODY, calls)) == []
    assert calls == ["https://example.org/spec.pdf"] and (tmp_path / "spec.pdf").read_bytes() == BODY
    # A PDF that is there is not downloaded again.
    assert f.fetch(_pins(download_url="https://example.org/spec.pdf"), False, tmp_path, _serve(b"other", calls)) == []
    assert len(calls) == 1


def test_a_download_with_another_hash_is_refused_and_removed(tmp_path):
    problems = f.fetch(_pins(download_url="https://example.org/spec.pdf"), False, tmp_path, _serve(b"something else", []))
    assert len(problems) == 1 and "it is not version 1.0" in problems[0] and "the download was removed" in problems[0]
    assert not (tmp_path / "spec.pdf").exists()


def test_a_committed_pdf_with_another_hash_is_reported_and_left_in_place(tmp_path):
    (tmp_path / "spec.pdf").write_bytes(b"edited")
    problems = f.fetch(_pins(), False, tmp_path, _serve(BODY, []))
    assert len(problems) == 1 and "removed" not in problems[0]
    assert (tmp_path / "spec.pdf").read_bytes() == b"edited"


def test_check_never_downloads_and_a_pdf_with_no_address_is_reported(tmp_path):
    calls = []
    problems = f.fetch(_pins(download_url="https://example.org/spec.pdf"), True, tmp_path, _serve(BODY, calls))
    assert calls == [] and "--check does not download" in problems[0]
    assert "gives no download_url" in f.fetch(_pins(), False, tmp_path, _serve(BODY, calls))[0]
    assert calls == []


def test_a_failed_download_is_a_problem_not_a_crash(tmp_path):
    def get(url, target):
        raise OSError("network unreachable")
    problems = f.fetch(_pins(download_url="https://example.org/spec.pdf"), False, tmp_path, get)
    assert problems == ["spec: could not download https://example.org/spec.pdf: network unreachable"]


def test_only_https_is_downloaded(tmp_path):
    problems = f.fetch(_pins(download_url="http://example.org/spec.pdf"), False, tmp_path)
    assert len(problems) == 1 and "only https addresses are downloaded" in problems[0]
    assert not (tmp_path / "spec.pdf").exists()


def test_every_pinned_pdf_of_the_repository_has_a_hash_and_the_uncommitted_one_an_address():
    pins = json.loads(f.PINS_FILE.read_text(encoding="utf-8"))
    pdfs = {name: pin for name, pin in pins.items() if isinstance(pin, dict) and "filename" in pin}
    assert set(pdfs) == {"cat_im_spec", "cat_im_spec_previous", "cais_spec"}
    assert all(len(pin["sha256"]) == 64 for pin in pdfs.values())
    assert pdfs["cat_im_spec"]["committed"] is False and pdfs["cat_im_spec"]["download_url"].startswith("https://www.catnmsplan.com/")
