#!/usr/bin/env python3
"""Claude Code PreToolUse gate: block `git push` if ontology validation fails.

Registered in .claude/settings.json under hooks.PreToolUse (matcher "Bash").
Reads the tool-call JSON on stdin. If the command is a `git push`, it runs
scripts/validate_ontology.py; on failure it DENIES the push with the reason.
For any non-push command (or a pass) it stays silent and lets the call proceed.

PreToolUse denies via hookSpecificOutput.permissionDecision = "deny" (NOT a
top-level "decision" — that shape silently does nothing for PreToolUse).
"""
import json
import os
import re
import subprocess
import sys


def allow():
    # Silent exit 0 -> normal permission flow continues.
    sys.exit(0)


def deny(reason):
    print(json.dumps({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": reason,
        }
    }))
    sys.exit(0)


def main():
    try:
        data = json.load(sys.stdin)
    except Exception:
        allow()  # never block on a malformed payload

    if data.get("tool_name") != "Bash":
        allow()

    command = (data.get("tool_input") or {}).get("command", "")
    if not re.search(r"\bgit\s+push\b", command):
        allow()

    root = os.environ.get("CLAUDE_PROJECT_DIR") or data.get("cwd") or os.getcwd()
    validator = os.path.join(root, "scripts", "validate_ontology.py")
    if not os.path.exists(validator):
        allow()  # validator not wired yet -> don't lock the user out

    try:
        proc = subprocess.run(
            [sys.executable, validator, "--root", root],
            capture_output=True, text=True, timeout=280,
        )
    except Exception as e:
        # Tooling problem, not a validation failure -> warn but don't block.
        deny(f"Push gate could not run validation ({e}). "
             f"Run scripts/validate_ontology.py manually, or remove the hook if intended.")

    if proc.returncode == 0:
        allow()

    summary = (proc.stderr or proc.stdout or "validation failed").strip()
    tail = "\n".join(summary.splitlines()[-12:])
    deny("Ontology validation gate failed — push blocked.\n" + tail +
         "\nFix the reasoner/SHACL failures (run scripts/validate_ontology.py) before pushing.")


if __name__ == "__main__":
    main()
