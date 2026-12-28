## Agent skills

### Issue tracker

Issues live in Linear, in the ORKA project of the ADA team, managed with the Linear MCP tools. See `docs/agents/issue-tracker.md`.

### Speaking to the User

- Be concise when talking to the user. Sacrifice grammar for the sake of concision.
- Commit directly with the git CLI as the user, not as Claude: use the configured git identity, and add no `Co-Authored-By: Claude` trailer or "Generated with Claude" line.
- Do feature work on a separate branch (e.g. `feat/<name>`), never directly on `main`.

### Coding Rules

- No code comments. Keep information and decision to docs and issue boards.

### Triage labels

Default vocabulary: needs-triage, needs-info, ready-for-agent, ready-for-human, wontfix. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one `GLOSSARY.md` and `docs/adr/` at the repo root. See `docs/agents/domain.md`.
