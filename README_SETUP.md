# Claude Code setup for the CAT ontology build

Drop these files into the **root of `cat-pretrade-data-model`** so the layout becomes:

```
cat-pretrade-data-model/
├── CLAUDE.md                              # standing project memory (auto-loaded each session)
├── .claude/
│   ├── settings.json                      # registers the push gate hook
│   └── hooks/gate_push.py                 # PreToolUse: blocks `git push` on failed validation
├── scripts/validate_ontology.py           # shared reasoner + SHACL check (hook AND CI call it)
└── .github/workflows/ontology-ci.yml      # CI: re-validate + prove generated artifacts aren't stale
```

## One-time install
```bash
# from the repo root
pip install owlready2 pyshacl rdflib          # local validation deps (HermiT reasoner needs Java)
git add CLAUDE.md .claude scripts .github
```
No chmod needed — the hook is invoked as `python3 .../gate_push.py`.

## What each piece does
- **CLAUDE.md** — loads every Claude Code session in this repo: the verification protocol, the
  decisions log (fill base IRI / scope / platform in P0), and the standards anchors. This replaces
  the Cowork "Project" recommendation — same context, but versioned in git.
- **The push gate** — before any `git push`, the hook runs `validate_ontology.py`. If the reasoner
  reports unsatisfiable classes or a "valid" SHACL fixture fails to conform, the push is **denied**
  with the reason. Non-push commands pass through untouched. Before the build exists (no `ontology/`
  TTL yet), the gate is a no-op so it never blocks unrelated pushes.
- **CI** — re-runs the same validator in strict mode on every PR / feature-branch push, then
  regenerates the DQ / lineage / glossary and fails if the committed copies are stale. This is what
  makes "generate, don't hand-author" a hard rule rather than a guideline.

## Notes
- The gate validates against `ontology/ontology/*.ttl`, `ontology/shapes/*.ttl`, and
  `ontology/validation/sample_data/*valid*.ttl` — the exact paths the `cat-ontology-builder`
  skill writes to. No path edits needed.
- Push to a **feature branch** and open a PR; CI runs there. The hook never pushes to `main`.
- To temporarily bypass during heavy WIP: comment out the PreToolUse block in `.claude/settings.json`
  (CI still backstops on the PR).
