# CAT Event Coverage Status

Status of every CAT event code in `primary-sources/cat_im_event_types.csv`
against the field mappings in `ddl/gold/06_cat_field_mapping.csv`.

Coverage is enforced by `guardrails/validate_event_coverage.py`. See also
the coverage-depth distribution at the bottom (`--report` flag output).

## Summary (2026-12-23, after the equity Gold rebuild)

| Metric | Count |
|--------|-------|
| Verified CAT event codes | 99 |
| Codes with at least one field-mapping row | 94 |
| Codes uncovered (documented backlog, F4.1) | 5 |
| Codes uncovered (NEW drift, must fail CI) | 0 |

## Documented uncovered codes (F4.1 backlog)

These codes are intentionally allowlisted in `guardrails/known_uncovered_events.csv`
pending dedicated field-table reconciliation against the spec.

The three Order Fulfillment events (MEOF, MEOFS, MEFA) left this list on 2026-12-23: `fact_equity_fulfillment_events` and `fact_equity_fulfillment_sides` hold them, with every field of their tables mapped.

| Code | Section | Event | Category | Target gold table | Rationale |
|------|---------|-------|----------|-------------------|-----------|
| MONQ | 5.1.10.1 | New Option Quote | SIMPLE_OPTION_QUOTE | `fact_option_order_events` | Quote-specific fields (quoteID/bidPx/askPx) distinct from order events. CHECK constraint already accepts the code. |
| MORQ | 5.1.10.2 | Option Routed Quote | SIMPLE_OPTION_QUOTE | `fact_option_order_events` | Same family as MONQ. |
| MOQR | 5.1.10.3 | Option Quote Received | SIMPLE_OPTION_QUOTE | `fact_option_order_events` | Same family as MONQ. |
| MOQC | 5.1.10.4 | Option Quote Cancelled | SIMPLE_OPTION_QUOTE | `fact_option_order_events` | Same family as MONQ. |
| MOQM | 5.1.10.5 | Option Quote Modified | SIMPLE_OPTION_QUOTE | `fact_option_order_events` | Same family as MONQ. |

## Future-tier remediation plan

For each F4.1 code, the work is:

1. Read the per-event field table in the spec PDF (sections 5.1.10.1-5).
2. Either add the code to existing field-mapping rows where the field genuinely applies, or add new rows for event-specific fields (e.g. `quoteID`, `bidPx`, `askPx`).
3. Remove the row from `known_uncovered_events.csv`. Validator now enforces coverage.

## Coverage-depth distribution

How many field-mapping rows reference each code (all 99 codes):

```
    0 mapping rows:   5 codes
    2 mapping rows:   1 codes
    3 mapping rows:   1 codes
    4 mapping rows:  11 codes
    7 mapping rows:   2 codes
    8 mapping rows:   1 codes
   10 mapping rows:   1 codes
   11 mapping rows:   3 codes
   12 mapping rows:   2 codes
   13 mapping rows:   2 codes
   14 mapping rows:   3 codes
   15 mapping rows:   7 codes
   16 mapping rows:   4 codes
   17 mapping rows:   4 codes
   18 mapping rows:   8 codes
   20 mapping rows:   1 codes
   21 mapping rows:   2 codes
   24 mapping rows:   4 codes
   25 mapping rows:   1 codes
   26 mapping rows:   4 codes
   27 mapping rows:   1 codes
   28 mapping rows:   5 codes
   29 mapping rows:   2 codes
   30 mapping rows:   5 codes
   31 mapping rows:   3 codes
   32 mapping rows:   1 codes
   33 mapping rows:   1 codes
   35 mapping rows:   1 codes
   36 mapping rows:   3 codes
   37 mapping rows:   4 codes
   38 mapping rows:   1 codes
   39 mapping rows:   1 codes
   40 mapping rows:   1 codes
   46 mapping rows:   1 codes
   47 mapping rows:   2 codes
```

Coverage depth is informational only - not enforced. A simple cancellation event with 2 fields is legitimate; a new-order event will have 30+ fields. The validator's only hard requirement is that depth >= 1 for every non-allowlisted code.

## Verification status

- [VERIFIED] 94 of 99 codes have at least one row in `06_cat_field_mapping.csv` (computed by `validate_event_coverage.py`)
- [VERIFIED] The 5 allowlisted codes are the simple-option quote events flagged by audit step 4 (F4.1); the other three it flagged are now covered
- [VERIFIED] Every code in the allowlist exists in `primary-sources/cat_im_event_types.csv` (validator joins on `message_type`)
- [INFERRED] The target gold table of the five remaining codes, `fact_option_order_events`, follows that table's existing CHECK constraint. Simple-option quotes have not been examined the way multi-leg and equity quotes were, and may need a fact of their own.
