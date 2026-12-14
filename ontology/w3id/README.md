# Registering https://w3id.org/cat-tlc/

The CAT ontology's base IRI is `https://w3id.org/cat-tlc/`. w3id.org is a
redirect service: it hosts nothing, it sends requests for that IRI to wherever
the ontology is published. The name `cat-tlc` was free on 2026-11-28.

`htaccess.draft` in this folder is the file to submit. It is a draft because
three things must be true before the pull request is opened, and w3id reviewers
check the first:

1. **The redirect targets must already resolve.** The draft points at GitHub
   Pages for this repository, because Pages serves `.ttl` as `text/turtle`
   (raw.githubusercontent.com serves it as `text/plain`, which breaks RDF
   clients). That needs the ontology on `main` and Pages enabled, publishing
   `ontology/cat-core.ttl`, `shapes/cat-core-shapes.ttl` and an index page.
2. **The contact block must be filled in** with the maintainer's name and a
   contact address. Both become public in the w3id repository.
3. **The rules must be tested** as described in w3id's `docs/guides/testing.md`.

Then: fork `perma-id/w3id.org`, add the file as `ids/cat-tlc/.htaccess`, and
open a pull request. Nothing else goes in that directory.

Until the redirect is live the IRIs do not resolve in a browser. That does not
affect validation, reasoning or SHACL, none of which dereference the base IRI.
