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
| `manifest.json` | Generated index: ontology IRI, version IRI, path, SHA-256, triple count, imports | 186 entries |

The set is closed: every `owl:imports` in any of the 186 ontologies resolves to
another file in this directory.

## Provenance

Retrieved 2026-11-28.

| Source | Release | Retrieved from | Licence |
|--------|---------|----------------|---------|
| FIBO (EDM Council) | 2026Q3 production, published 2026-10-20 | `https://spec.edmcouncil.org/fibo/ontology/master/2026Q3/prod.ttl.zip` (SHA-256 `6fa27845ca7d7f32a035226d6b06f1e9637a9bdada1c2ed9c086dd21f8273cc9`) | MIT |
| OMG Commons | Version IRIs dated 20221101, 20230801, 20240801, 20250801 (per file, see `manifest.json`) | each ontology's own IRI under `https://www.omg.org/spec/Commons/` | MIT |
| OMG LCC | Version IRIs dated 20211101 | each ontology's own IRI under `https://www.omg.org/spec/LCC/` | MIT |
| OMG MVF | Version IRI dated 20251101 | `https://www.omg.org/spec/MVF/MultipleVocabularyFacility/` | MIT |

The licence and copyright holders are stated inside every file (`dcterms:license`
and `cmns-av:copyright`); those statements are redistributed unmodified. See
`THIRD_PARTY_LICENSES.md` at the repository root.

Only the production release is vendored. FIBO's development release (which adds
provisional and informative ontologies) is not.

## Refreshing or adding

1. FIBO: download the release's `prod.ttl.zip` from
   `https://spec.edmcouncil.org/fibo/ontology/master/<release>/`, extract its
   `fibo/ontology/master/<release>/` folder to `fibo/<release>/`, and delete the
   previous release folder.
2. Remove `external/` so the OMG modules are re-fetched at their current versions.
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
