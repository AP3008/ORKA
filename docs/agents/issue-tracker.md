# Issue tracker: Linear

Issues and specs for this repo live in Linear, in the **ORKA** project (`P-ADA-5`, id `23685046-5645-4810-97f1-983f86829533`) of the **ADA** team (id `dd704a0f-d656-4a93-a989-293cffed5f8e`). Use the Linear MCP tools for every operation. Every issue a skill creates goes in the ORKA project. The ADA team is shared with other projects, so always scope reads and lists to ORKA.

## Conventions

- **Create an issue**: `CreateIssue` with `team: {key: "ADA"}`, `project: {id: <ORKA id>}`, `title`, `description` (Markdown).
- **Read an issue**: `SearchEntities` with the identifier (e.g. `ADA-123`) as the query resolves it directly; use `RetrieveEntities` for the full body, labels and comments.
- **List issues**: `ListIssues` with `view: {type: "Project", projectId: <ORKA id>}`, plus a `filter` for labels and state.
- **Make an issue a sub-issue of a parent**: `CreateIssue` with `parent: {id}` (still in the ORKA project), or `UpdateIssue` with `parent` afterwards.
- **Comment on an issue**: `PostComment` with `target: {type: "Issue", id}`.
- **Apply / remove labels**: `UpdateIssue` with `labels: [{type: "add" | "remove", labels: [{name: "..."}]}]`.
- **Close**: `PostComment` with the reason, then `UpdateIssue` with `state: {type: "completed"}` (`{type: "canceled"}` for wontfix).
- **Blocking**: Linear's native relations, `UpdateIssue` with `issueRelations: [{isBlockedBy: <blocker uuid>}]`. A ticket is unblocked when every blocker is completed or canceled.
- **Milestone**: every ticket belongs to one, `milestone: {id}`. List them with `RetrieveEntities` on the project, selecting `milestones`.

## Working on a ticket

One ticket is one pull request.

1. **Close what is merged.** For each ticket in `In Progress` or `In Review` whose pull request is merged, set `state: {type: "completed"}`. Until then, the tickets behind it stay blocked.
2. **Pick.** Take the ticket the user names. Otherwise, among the `ready-for-agent` tickets that nobody has started and that have no open blocker, take the lowest-numbered one in the earliest milestone. `ready-for-human` tickets are the user's.
3. **Claim.** Set `state: {name: "In Progress"}` before the first edit.
4. **Build.** Read the files under the ticket's "Read first". If the ticket is wrong, or contradicts an ADR, comment on it and ask the user before building.
5. **Hand over.** Open the pull request with the ticket's identifier in the title (e.g. `ADA-69: ...`), show evidence for every acceptance criterion in its body, link it in a comment on the ticket, and set `state: {name: "In Review"}`.

## Pull requests as a triage surface

**PRs as a request surface: no.** _(Code lives on GitHub at AP3008/ORKA; set to `yes` only if external PRs there should enter triage, using the `gh pr` commands.)_

## When a skill says "publish to the issue tracker"

Create a Linear issue in the ORKA project.

## When a skill says "fetch the relevant ticket"

Read it as in **Read an issue** above.

## Wayfinding operations

Used by `/wayfinder`. The **map** is a single issue with **child** issues as tickets.

- **Map**: one ORKA issue labelled `wayfinder:map`, holding the Notes / Decisions-so-far / Fog body.
- **Child ticket**: a sub-issue of the map, labelled `wayfinder:<type>` (`research`/`prototype`/`grilling`/`task`). Once claimed, it is assigned to the driving dev.
- **Frontier query**: list the map's open sub-issues, drop any with an open blocker or an assignee; first in map order wins.
- **Claim**: `UpdateIssue` assigning the current user (`GetCurrentUser`), the session's first write.
- **Resolve**: `PostComment` with the answer, `UpdateIssue` to `completed`, then append a context pointer (gist + link) to the map's Decisions-so-far.
