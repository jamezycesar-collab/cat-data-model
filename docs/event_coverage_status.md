# CAT Event Coverage Status

Status of every CAT event code in `primary-sources/cat_im_event_types.csv`
against the field mappings in `ddl/gold/06_cat_field_mapping.csv`.

Coverage is enforced by `guardrails/validate_event_coverage.py`. See also
the coverage-depth distribution at the bottom (`--report` flag output).

## Summary (2026-12-26, after the option Gold rebuild)

| Metric | Count |
|--------|-------|
| Verified CAT event codes | 99 |
| Codes with at least one field-mapping row | 94 |
| Codes uncovered (documented backlog, F4.1) | 5 |
| Codes uncovered (NEW drift, must fail CI) | 0 |

## Documented uncovered codes (F4.1 backlog)

These codes are intentionally allowlisted in `guardrails/known_uncovered_events.csv`
because CAT IM Tech Specs v4.2.0 retired them: they have no table in the pinned version, and no Gold table admits them.

The three Order Fulfillment events (MEOF, MEOFS, MEFA) left this list on 2026-12-23: `fact_equity_fulfillment_events` and `fact_equity_fulfillment_sides` hold them, with every field of their tables mapped.

The 30 simple option events the pinned version defines are covered since 2026-12-26: `fact_option_order_events` (rebuilt), `fact_option_trade_events`, `fact_option_fulfillment_events`, `fact_option_allocation_events` and the two side tables hold them, with every field of their tables mapped.

| Code | Section (v4.1.0r15) | Event | Category | Target gold table | Rationale |
|------|---------|-------|----------|-------------------|-----------|
| MONQ | 5.1.10.1 | New Option Quote | SIMPLE_OPTION_QUOTE | none | Retired by v4.2.0 from 2026-12-07. `fact_option_order_events` listed the code until 2026-12-26, under NOT NULL columns no quote event carries; it was rebuilt for the option order events. |
| MORQ | 5.1.10.2 | Option Routed Quote | SIMPLE_OPTION_QUOTE | none | Same as MONQ. |
| MOQR | 5.1.10.3 | Option Quote Received | SIMPLE_OPTION_QUOTE | none | Same as MONQ. |
| MOQC | 5.1.10.4 | Option Quote Cancelled | SIMPLE_OPTION_QUOTE | none | Same as MONQ. |
| MOQM | 5.1.10.5 | Option Quote Modified | SIMPLE_OPTION_QUOTE | none | Same as MONQ. |

## What remains

Nothing for new records: the five events are no longer reported. Their records of an Event Date before 2026-12-07 are not modelled. Modelling that history would take a fact of its own, built from the rows of `primary-sources/cat_im_field_requirements_superseded.csv`, as the multi-leg quote fact holds the retired multi-leg quote events. It is not planned.

## Coverage-depth distribution

How many field-mapping rows reference each code (all 99 codes):

```
    0 mapping rows:   5 codes
   10 mapping rows:   1 codes
   11 mapping rows:   2 codes
   12 mapping rows:   3 codes
   13 mapping rows:   2 codes
   14 mapping rows:   5 codes
   15 mapping rows:   7 codes
   16 mapping rows:   2 codes
   17 mapping rows:   3 codes
   18 mapping rows:   8 codes
   20 mapping rows:   2 codes
   21 mapping rows:   3 codes
   22 mapping rows:   2 codes
   23 mapping rows:   1 codes
   24 mapping rows:   7 codes
   25 mapping rows:   4 codes
   26 mapping rows:   4 codes
   27 mapping rows:   2 codes
   28 mapping rows:   5 codes
   29 mapping rows:   2 codes
   30 mapping rows:   4 codes
   31 mapping rows:   3 codes
   32 mapping rows:   4 codes
   33 mapping rows:   3 codes
   35 mapping rows:   1 codes
   36 mapping rows:   4 codes
   37 mapping rows:   4 codes
   38 mapping rows:   1 codes
   39 mapping rows:   1 codes
   40 mapping rows:   1 codes
   46 mapping rows:   1 codes
   47 mapping rows:   1 codes
   51 mapping rows:   1 codes
```

Coverage depth is informational only - not enforced. A simple cancellation event with 2 fields is legitimate; a new-order event will have 30+ fields. The validator's only hard requirement is that depth >= 1 for every non-allowlisted code.

## Verification status

- [VERIFIED] 94 of 99 codes have at least one row in `06_cat_field_mapping.csv` (computed by `validate_event_coverage.py`)
- [VERIFIED] The 5 allowlisted codes are the simple-option quote events flagged by audit step 4 (F4.1); the other three it flagged are now covered
- [VERIFIED] Every code in the allowlist exists in `primary-sources/cat_im_event_types.csv` (validator joins on `message_type`)
- [VERIFIED] No Gold table admits the five allowlisted codes: `dlt-pipelines/tests/test_option_gold.py` and `test_retired_events.py` check the four dialect files. The option notebook `dlt_fact_option_order_events.py` still routes them, with its retirement rule, until the notebooks are moved to the event facts.
