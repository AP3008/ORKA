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
- **Blocking**: Linear's native blocking relations, `UpdateIssue` with `issueRelations: [{isBlockedBy: <blocker uuid>}]`. A ticket is unblocked when every blocker is completed or canceled.
- **Frontier query**: list the map's open sub-issues, drop any with an open blocker or an assignee; first in map order wins.
- **Claim**: `UpdateIssue` assigning the current user (`GetCurrentUser`), the session's first write.
- **Resolve**: `PostComment` with the answer, `UpdateIssue` to `completed`, then append a context pointer (gist + link) to the map's Decisions-so-far.
