# Vendored ontologies

Third-party ontologies the CAT ontology may `owl:imports`. They are committed
here so the reasoner and the SHACL checks see every imported axiom without
fetching anything from the network, and so every run uses the same pinned copy.

`scripts/validate_ontology.py` resolves imports only through `manifest.json` in
this directory. An import that is not vendored here fails the push gate and CI.

**Do not edit anything under `fibo/` or `external/`.** Each file's checksum is
recorded in `manifest.json`, and `scripts/vendor_imports.py check` (run in CI)
fails if a file differs from it.

## What is here

| Path | Content | Files |
|------|---------|-------|
| `fibo/2026Q3/` | FIBO production release 2026Q3, complete, as shipped | 156 ontologies + 11 XML catalogs |
| `external/www.omg.org/spec/Commons/` | OMG Commons Ontology Library modules that FIBO imports | 21 |
| `external/www.omg.org/spec/LCC/` | OMG Languages, Countries and Codes modules that FIBO imports | 8 |
| `external/www.omg.org/spec/MVF/` | OMG Multiple Vocabulary Facility | 1 |
| `external/www.w3.org/2009/08/skos-reference/` | W3C SKOS, OWL 1 DL sub-set; imported by the CAT taxonomy module | 1 |
| `manifest.json` | Generated index: ontology IRI, version IRI, path, SHA-256, triple count, imports | 187 entries |

The set is closed: every `owl:imports` in any of the 187 ontologies resolves to
another file in this directory.

## Provenance

Retrieved 2026-11-28, except where a row says otherwise.

| Source | Release | Retrieved from | Licence |
|--------|---------|----------------|---------|
| FIBO (EDM Council) | 2026Q3 production, published 2026-10-20 | `https://spec.edmcouncil.org/fibo/ontology/master/2026Q3/prod.ttl.zip` (SHA-256 `6fa27845ca7d7f32a035226d6b06f1e9637a9bdada1c2ed9c086dd21f8273cc9`) | MIT |
| OMG Commons | Version IRIs dated 20221101, 20230801, 20240801, 20250801 (per file, see `manifest.json`) | each ontology's own IRI under `https://www.omg.org/spec/Commons/` | MIT |
| OMG LCC | Version IRIs dated 20211101 | each ontology's own IRI under `https://www.omg.org/spec/LCC/` | MIT |
| OMG MVF | Version IRI dated 20251101 | `https://www.omg.org/spec/MVF/MultipleVocabularyFacility/` | MIT |
| W3C SKOS, OWL 1 DL sub-set | Version IRI `http://www.w3.org/TR/skos-reference/skos-owl1-dl.rdf` (SKOS Reference, 18 August 2009); retrieved 2026-12-14 | `https://www.w3.org/2009/08/skos-reference/skos-owl1-dl.rdf` (SHA-256 `6c40895054df0c6584833effc801e1cddc57a04347b617a38efa590ca78a1733`) | W3C Document License |

For FIBO and the OMG libraries, the licence and copyright holders are stated inside
every file (`dcterms:license` and `cmns-av:copyright`); those statements are
redistributed unmodified. The SKOS file carries no licence statement; its terms and
copyright notice are recorded in `NOTICE` and `THIRD_PARTY_LICENSES.md` at the
repository root.

SKOS is vendored as W3C's OWL 1 DL sub-set, not the full schema. The full schema
(`skos.rdf`) is outside the OWL 2 DL profile: it uses `rdf:List` as a class and
annotation properties it does not declare. The sub-set is inside the profile.

Only the production release is vendored. FIBO's development release (which adds
provisional and informative ontologies) is not.

## Known issues in the vendored release

Found by reasoning over the vendored files as they are, on 2026-11-30. Re-check
after every refresh with `python3 scripts/benchmark_reasoners.py`.

### Four unsatisfiable classes in FIBO 2026Q3

[VERIFIED] by two independent complete reasoners (HermiT through ROBOT 1.9.11,
and Konclude 0.7.0-1138). ELK does not find them because the proof needs an
inverse property. All four are in
`fibo/2026Q3/FBC/FunctionalEntities/NorthAmericanEntities/USFinancialServicesEntities.ttl`:

- `fibo-fbc-fct-usfse:SubsidiaryOfADomesticEntity`
- `fibo-fbc-fct-usfse:NonBankSubsidiaryOfADomesticEntity`
- `fibo-fbc-fct-usfse:DomesticNonBankSubsidiaryOfADomesticEntity`
- `fibo-fbc-fct-usfse:InternationalNonBankSubsidiaryOfADomesticEntity`

The other three are subclasses of the first. The smallest set of axioms that
makes `SubsidiaryOfADomesticEntity` unsatisfiable is 11 axioms across FIBO and
OMG Commons:

1. `SubsidiaryOfADomesticEntity` ⊑ `isSubsidiaryOf` some (`isPlayedBy` some `DomesticEntity`).
   So a subsidiary *x* has a parent *y* that is played by some `DomesticEntity` *z*.
2. `isPlayedBy` is the inverse of `playsRole`, and `isParentCompanyOf` is the
   inverse of `isSubsidiaryOf`. So *z* `playsRole` *y*, and *y* `isParentCompanyOf` *x*.
3. `hasSubsidiary` has the property chain `playsRole` ∘ `isParentCompanyOf`
   (`BE/OwnershipAndControl/CorporateControl.ttl`). So *z* `hasSubsidiary` *x*.
4. The domain of `hasSubsidiary` is `cmns-org:LegalEntity`, which is a
   `cmns-pts:Party`. So *z* is a Party.
5. `DomesticEntity` ⊑ `isPlayedBy` some (…), and the domain of `isPlayedBy` is
   `cmns-rlcmp:Role`. So *z* is also a Role.
6. `cmns-pts:Party` and `cmns-rlcmp:Role` are disjoint. Contradiction.

No ontology in the CAT ontology's current import closure contains these
classes. They are listed in `known_issues.json`, so importing
`USFinancialServicesEntities` does not fail the validator: it reports the four
classes and fails only on an unsatisfiable class that is not listed. Remove the
entries when a refreshed FIBO release fixes them; the validator warns when a
listed class has become satisfiable.
Reported upstream on 2026-12-14 as [edmcouncil/fibo#2264](https://github.com/edmcouncil/fibo/issues/2264); the tracker had
no earlier report. The axioms were unchanged on FIBO's `master` (commit `33a92cd`) that day.

### `xsd:dateTimeStamp` crashes Konclude 0.7.0

`https://www.omg.org/spec/Commons/DatesAndTimes/` restricts
`cmns-dt:hasDateTimeStampValue` with a cardinality over `xsd:dateTimeStamp`.
Konclude 0.7.0-1138 ends with a segmentation fault on it. Two axioms reproduce
the crash. `prepare_for_konclude` in `scripts/validate_ontology.py` replaces
the datatype with `xsd:dateTime` in the copy given to Konclude; HermiT and ELK
read it unchanged.

## Refreshing or adding

1. FIBO: download the release's `prod.ttl.zip` from
   `https://spec.edmcouncil.org/fibo/ontology/master/<release>/`, extract its
   `fibo/ontology/master/<release>/` folder to `fibo/<release>/`, and delete the
   previous release folder.
2. Remove `external/www.omg.org/` so the OMG modules are re-fetched at their current
   versions. Leave `external/www.w3.org/`: the SKOS file was added by hand, because
   its ontology IRI is an `http:` address and `fetch-missing` only follows `https:`.
   To refresh it, download the URL in the table above and compare the checksum.
3. Fetch whatever FIBO imports that is not in the archive, and rebuild the manifest:

   ```bash
   python3 scripts/vendor_imports.py fetch-missing
   ```

   This is the only command that uses the network. It contacts only the hosts
   listed in `FETCH_HOSTS` in the script.
4. Confirm the set is closed and matches the manifest, then run the validator tests:

   ```bash
   python3 scripts/vendor_imports.py check
   ```

   ```bash
   python3 scripts/test_validate_ontology.py
   ```

5. Update the tables above (release, date, archive checksum) and commit the
   files and `manifest.json` together.
