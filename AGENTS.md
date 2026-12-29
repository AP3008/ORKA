## Agent skills

### Issue tracker

Issues live in Linear, in the ORKA project of the ADA team, managed with the Linear MCP tools. Before picking up, starting or creating a ticket, read `docs/agents/issue-tracker.md`.

### Speaking to the User

- Be concise when talking to the user. Sacrifice grammar for the sake of concision.
- Commit directly with the git CLI as the user, not as Claude: use the configured git identity, and add no `Co-Authored-By: Claude` trailer or "Generated with Claude" line.
- Do feature work on a separate branch (e.g. `feat/<name>`), never directly on `main`.

### Pull requests

- Every change reaches `main` through a pull request. Open it, then stop: never merge it and never push to `main`. The user merges.
- The user reads every pull request by hand, so keep each one easy to review. Aim for about 400 changed lines or fewer, including tests, and split anything heading past 800. Lock files, generated files and raw benchmark results don't count.

### Running things locally

- Keep local runs light: the in-memory tests, plus at most the one integration test class you are working on. CI runs the rest.
- Never run benchmarks, load tests or the full test suite on the user's machine.

### Coding Rules

- Javadoc is allowed anywhere.
- Don't annotate code with inline comments (`//` or `/* */`). Keep information and decisions in docs and issue boards.
- When a change matters to users, add an entry under "Unreleased" in `CHANGELOG.md`.

### Triage labels

Default vocabulary: needs-triage, needs-info, ready-for-agent, ready-for-human, wontfix. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one `GLOSSARY.md` and `docs/adr/` at the repo root. See `docs/agents/domain.md`. Together with the tickets they hold the whole design: there is no spec in the repo.
