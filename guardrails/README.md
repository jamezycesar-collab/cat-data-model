# Guardrails

This directory contains the CI validators that protect against the failure modes catalogued in `docs/ROOT_CAUSE_AUDIT.md`. For the policy each check enforces, see `VERIFICATION_PROTOCOL.md` in this directory.

## Quick start

Run all nine validators from the repo root:

```bash
for v in event_taxonomy no_fabrications python_syntax field_specifications \
         diagrams check_constraints cross_dialect_parity event_coverage \
         field_requirements; do
  python3 "guardrails/validate_$v.py"
done
```

Each script exits 0 on PASS and non-zero on FAIL. The pre-commit hook in this directory wires the same set into git.

## The nine validators

`validate_event_taxonomy.py` checks that `primary-sources/cat_im_event_types.csv`, `cat_im_action_types.csv` and `cais_enumerations.csv` match the pinned PDFs; hashes live in `spec_pins.json`. The action types are checked against the `actionType` values the specification's record examples use.

`validate_no_fabrications.py` scans the repo for the 24 fabricated CAT event codes from v2.0.0 outside a small set of allowlisted files (the audit history and reference data).

`validate_python_syntax.py` parses every `*.py` file under the repo. Has an `EXEMPT` list for files awaiting Tier-2-style rewrites.

`validate_field_specifications.py` checks that every row in `ddl/gold/06_cat_field_mapping.csv` has a matching DDL table and column across at least one dialect. Its check 4 reads the File Kind from the pinned CAT IM PDF (Section 6.1.1, Table 143: `OrderEvents`) and fails if the field mapping, the `dim_event_type` seed, the submission generator or a `submission_file_type` column comment uses any other for Industry Member data; Check 5 reads the CAT data type of every number and date field from the same PDF and fails if the submission generator's `CAT_NUMBER_FIELDS` and `CAT_DATE_FIELDS` disagree with it, miss a numeric field of the mapping, or hold a field back as unsettled when the specification gives it one type. `test_validate_field_specifications.py` holds the tests of both checks. Allowlist file: `known_field_mapping_gaps.csv`. Currently at 0 rows after the F3.1 and F3.2 closures.

Check 6 of `validate_field_specifications.py` reads, from Appendix G of the pinned CAT IM PDF, the Non-Boolean attributes of `timeInForce` and `handlingInstructions` with the data type of each value, and the Allowed Values of `orderType`. It fails if `CAT_NAME_VALUE_FIELDS` or `CAT_ORDER_TYPES` in the submission generator differ: an attribute missing from the generator would be written as a Boolean, and an order type the specification does not allow would reach a file.

`validate_field_requirements.py` reads the field table of each equity event in Section 4, each simple option event in Section 5.1 and each multi-leg event in Section 5.2 of the pinned CAT IM specification (sequence number, field name, Include Key) and requires `primary-sources/cat_im_equity_field_requirements.csv`, `cat_im_option_field_requirements.csv` and `cat_im_multileg_field_requirements.csv` to match them row for row. The field mapping is checked against all three extracts (`MAPPING_CHECKED`): every field of every event table has a row, a row lists exactly the events that carry its field, and `required` is Y only when all of them require it. The equity and option rows are checked by the same function, `check_family_field_mapping`. Matching the extract against the reader cannot show a table the reader stopped short in, since both are short by the same rows, so the last row of every table is also read a second way (`last_rows_by_headings`): page by page across the whole PDF, with no memory between pages, from the event name the specification prints over the column headings at the start of a table and on every page it runs on to. The reader must have reached that row for each of its events. Each table must also sit under the section the event taxonomy records for its event. The equity rows of the field mapping (the `fact_equity_*` tables) are held to the extract the same way, by family, and every field of every equity event table must have a row. It then checks the multi-leg rows of `ddl/gold/06_cat_field_mapping.csv` against those tables: the events a row lists must be exactly the events that carry the field, and `required` is `Y` only when the field is required on all of them. It has no allowlist. Where a row of a table cannot be read without guessing, it stops and says so. `--write` regenerates the CSV. Needs pypdf 5.1 or later.

`validate_diagrams.py` checks that every entity in `diagrams/mermaid/*.mmd` resolves to a `CREATE TABLE` in `ddl/`. Allowlist file: `known_diagram_gaps.csv`.

`validate_check_constraints.py` extracts every SQL `CHECK (col IN (...))` from DDL and validates each value against a primary-source CSV. Internal enums declared in `KNOWN_UNMAPPED_COLUMNS` are skipped.

`validate_cross_dialect_parity.py` compares the column set of each table across all dialects it appears in. Scope: `ddl/option/`, `ddl/multileg/`, `ddl/cais/`, `ddl/equity/`. Allowlist file: `known_parity_gaps.csv`.

`validate_event_coverage.py` checks that every CAT event code in `cat_im_event_types.csv` has at least one field-mapping row referencing it. Allowlist file: `known_uncovered_events.csv`.

## Allowlist pattern

When the audit finds a gap that can't be closed immediately, the validator allowlists it instead of failing CI. Each allowlist CSV has the same shape: per-row rationale, audit finding ID, and source line.

Current state:

- `known_field_mapping_gaps.csv`: 0 rows. F3.1 and F3.2 both closed across Tier 13 through Tier 17.5.
- `known_diagram_gaps.csv`: 8 rows across F7.1 and F7.2. Diagram entities awaiting DDL backfill.
- `known_parity_gaps.csv`: 12 rows across F5.2 and F5.3. Intentional dialect divergences (Hive backward-compat and CAIS array-vs-json naming).
- `known_uncovered_events.csv`: 8 rows for F4.1. Event codes intentionally deferred (MEOF, MEOFS, MEFA, MONQ, MORQ, MOQR, MOQC, MOQM); need dedicated field-table reconciliation.

## Adding a new allowlist entry

If a future audit cycle finds a new gap that's documented-deferred rather than immediately fixable, open the relevant CSV and add a row with the same shape as the existing rows: include the audit finding ID, a one-line reason, and the source line where the gap appears. Then run the affected validator to confirm it goes from FAIL to PASS with warning. Reference the entry in `CHANGELOG.md`.

The PASS-with-warning output is intentional. The allowlist is a paper trail, not a silencer; each warning line tells reviewers what is still open.

## Closing a gap

When DDL is added or fixed to resolve an allowlisted gap, delete the matching row from the allowlist CSV. The validator will then verify the gap is actually closed before passing. If a row is removed but the gap is still present, the validator fails with a clear "neither in DDL nor in allowlist" error.

The audit closure arc across Tier 13 through Tier 17.5 cleared 212 such rows. See `CHANGELOG.md` for the per-tier detail.

## Shared utilities

`_ddl_parser.py` is the balanced-paren `CREATE TABLE` walker used by `validate_field_specifications.py` and `validate_cross_dialect_parity.py`. Handles nested parens in types (`DECIMAL(38, 18)`), parens in comments, per-column `COMMENT 'string'` clauses, SQL escaped quotes, block comments, and quoted identifiers. Added in Tier 18.1 after two regex failure modes were observed during Tier 17.

`test__ddl_parser.py` has 10 regression tests for the parser. Run with `python3 guardrails/test__ddl_parser.py`.

`test_validate_field_requirements.py` has 56 tests for the reader of the specification's event tables and for the second read that checks it reached the end of each. Run with `python3 guardrails/test_validate_field_requirements.py`.

`spec_pins.json` holds the pinned version, SHA-256 hash, and effective date for the CAT IM and CAIS spec PDFs. Used by `validate_event_taxonomy.py` to detect drift. `cat_im_spec` is the pinned CAT IM version; it is not committed (`committed: false`) and has a `download_url`. `cat_im_spec_previous` is the version before it, read for what the pinned version superseded. `superseded_from` is the date the pinned version's retirements and changes take effect. `specification_states` is the date the specification itself gives, with the PDF page and words; `validate_event_taxonomy.py` fails if those words are not on that page. Where the two dates differ (v4.2.0 was deployed on 2026-12-07, a week before the December 14 its revision history planned), `superseded_from_source` must name the document, address, SHA-256, page and words the date in use comes from; the validator checks that they are given, not the document itself.

`fetch_pinned_specs.py` downloads a pinned PDF that is not in `primary-sources/` and checks every pinned PDF against its SHA-256; `--check` only checks. A download whose hash differs is removed. CI runs it before the validators. `test_fetch_pinned_specs.py` has 7 tests for it; none uses the network.

`primary-sources/cat_im_field_requirements_superseded.csv` is written by `validate_field_requirements.py --write`: the rows of the previous version that the pinned one retired or changed. The validator rebuilds it from the two PDFs on every run and fails if the committed file differs, if a field was renamed or added (which needs a decision, not a guess), or if the events without a table are not the ones `cat_im_event_types.csv` marks retired from that date.

`pre-commit` is the git pre-commit hook. Install via `ln -s ../../guardrails/pre-commit .git/hooks/pre-commit`.

`VERIFICATION_PROTOCOL.md` is the policy document: four rules every contributor must follow when adding or modifying reference data or DDL.

## Post-audit state

The audit-tracked F3.1 and F3.2 backlog is closed. All 8 validators pass with the following remaining allowlisted items:

- The 12 F5.x parity diffs are intentional Hive-vs-non-Hive divergences in the `link_*` tables and CAIS `sat_cais_fdid_state`. These are deliberate dialect-specific design choices, not gaps to close.
- The 2 F7.x diagram entries reference entities that exist in the conceptual model but do not yet have `CREATE TABLE` statements.
- The 5 F4.1 uncovered events (MONQ, MORQ, MOQR, MOQC, MOQM) are intentionally deferred; documented in `docs/event_coverage_status.md`.

The `known_field_mapping_gaps.csv` file is a header-only stub kept for contract stability. Future audit cycles can populate it again without code changes.

## Failure modes the parser fixed

Two failure modes of the previous regex-based `_CREATE_TABLE_RE` were observed during Tier 17 and are resolved in `_ddl_parser.py`:

The first was catastrophic backtracking when comments contained parens. The non-greedy `[^;]+?` body pattern could not terminate cleanly when a body contained `-- ... (row 32.n.X) ...`. The new parser tracks paren depth structurally so comment content is bounded by the line-comment skip rule.

The second was premature termination on per-column `COMMENT 'string'`. The old regex's terminator alternation included `COMMENT`. After a `DECIMAL(38, 18))` close-paren, a column-level `COMMENT` clause was indistinguishable from the table-level terminator. The new parser only terminates at body depth 0.

If either failure mode reappears, check the parser logic first, not the DDL.

## References

- `docs/ROOT_CAUSE_AUDIT.md`: the original failure analysis that motivated this suite.
- `CHANGELOG.md`: per-tier history.
- `VERIFICATION_PROTOCOL.md`: policy every contributor follows.
- `docs/event_coverage_status.md`: per-event coverage status.
- `primary-sources/SOURCES.md`: provenance for the pinned spec PDFs.
