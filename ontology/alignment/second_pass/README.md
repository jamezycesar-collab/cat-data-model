# Second alignment pass: FINOS CDM and ISO 20022

P1 aligned the concepts in scope (90 then, 92 since 2026-12-18) to FIBO and OMG Commons, which are ontologies and are vendored under
`ontology/imports/`. FINOS CDM and ISO 20022 are not ontologies. CDM is written in the Rosetta DSL,
and ISO 20022 publishes a data dictionary. Neither has IRIs to import or to subclass, so this pass
is a crosswalk: for each concept, the nearest thing in each standard.

## Files

| File | Written by | What it holds |
|---|---|---|
| `standards_alignment.csv` | hand | one row per concept and standard: the match, the target and the reason |
| `sources.json` | hand, with the `extract` blocks written by the script | the pinned release of each standard |
| `cdm_types.csv` | `scripts/align_standards.py --index` | every type, choice and enumeration CDM 7.13.0 declares (1,059) |
| `iso20022_components.csv` | `scripts/align_standards.py --index` | every business component (791), and every code set (1,391) and identifier set (71) that is not a derived version of another |
| `standards_alignment_resolved.csv` | `scripts/align_standards.py` | the table with what the index says about each target, beside the P1 match |
| `STANDARDS_ALIGNMENT_REPORT.md` | `scripts/align_standards.py` | counts, the table by subject area, and the findings |

```bash
python3 scripts/align_standards.py            # check the table and rewrite the generated files
python3 scripts/align_standards.py --check    # what CI runs: fail if anything is stale
python3 scripts/test_align_standards.py       # 14 tests
```

## The match kinds

| Match | Meaning | In the ontology |
|---|---|---|
| `close` | the target means nearly the same thing as the concept | `cat:cdmCloseMatch` or `cat:iso20022CloseMatch` on the class |
| `broader` | the target is more general; the concept is a kind of it | `cat:cdmBroadMatch` or `cat:iso20022BroadMatch` on the class |
| `related` | same subject, but a different kind of thing, or only part of the concept | not written. It is a pointer for the reader, not a match. |
| `none` | the standard has nothing for the concept | not written |

The annotation holds the target's name as text: the qualified name for CDM
(`cdm.base.staticdata.party.Party`), the dictionary name for ISO 20022 (`Party`). No subclass axiom
is asserted, so this pass cannot make the ontology inconsistent.

## What is checked and what is judged

- `[VERIFIED]` Each target is declared, once, in the index extracted from the pinned release. An ISO
  20022 entry marked obsolete is rejected. Every concept has exactly one row per standard.
- `[INFERRED]` The choice of target and of match kind. Each row gives its reason. The reasons were
  written against the definitions in the pinned releases.

## Sources and how to rebuild the indexes

Neither standard is kept in the repository. `sources.json` pins them:

- **FINOS CDM 7.13.0**: 66 Rosetta files (the 32 `*-type.rosetta` and 34 `*-enum.rosetta` files) at
  commit `ea3bea5ad314` of https://github.com/finos/common-domain-model, each with its SHA-256.
  Licence: Community Specification License 1.0.
- **ISO 20022 e-Repository of 2026-09-04**: `20260904_ISO20022_2013_eRepository.zip` from
  https://www.iso20022.org/iso20022-repository/e-repository, with its SHA-256.

The indexes hold names and structure only (namespace, kind, supertype, registration status). No
definition is copied from either standard.

To rebuild them, download the files named in `sources.json` and run:

```bash
python3 scripts/align_standards.py --index --cdm <folder of .rosetta files> --iso <the zip>
```

A file whose checksum differs from its pin is refused. To move to a newer release, change the pins
deliberately, rebuild, and review every row the checker then rejects.

## Findings

Generated into `STANDARDS_ALIGNMENT_REPORT.md`; the notable ones:

- **CDM has no order, quote or venue.** It begins at execution, so 20 concepts about orders,
  quotes, requests and venues have no CDM match. ISO 20022 has a close or broader match for 8 of
  them.
- **Ten concepts that P1 could not place** in FIBO or OMG Commons have a close or broader match
  here, among them `allocation`, `margin_call`, `indication_of_interest` and `securities_loan`.
- **Ten concepts have no match in any of the four standards**: they are specific to CAT reporting or
  to the firm's operations (`error_correction`, `position_break`, `venue_connectivity` and others).
- **Two ISO 20022 names in the DDL did not exist, and are corrected.** The DDL described
  `legal_entity` as "ISO 20022 LegalEntity" and `party_role` as "ISO 20022 PartyRole". The dictionary
  has no business component of either name. On 2026-12-14 the DDL comments were changed to the
  components this pass found as close matches, `Organisation` and `Role`. All four names the DDL
  gives now exist in the dictionary: `Party`, `Security`, `Organisation` and `Role`.
