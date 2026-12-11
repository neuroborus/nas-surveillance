---
name: git-workflow
description: Bound local staging and commits, protect unrelated work, and format attribution-free subjects.
---

# Git Workflow

Use the current task's authorization and the
[Runner ownership rules](../../../docs/DEVELOPMENT.md#runner-workflow).
Check status and the complete changed/untracked inventory before staging.
At the authorized staging boundary name the intended paths, preserve
unrelated work, then inspect `git diff --cached --stat`, the staged diff and
`git diff --cached --check`.

Create a local commit only within explicit user authorization for that change
or the authorized Runner execution role. Use one Conventional Commits subject
such as `chore(repo): scaffold surveillance development`. Use the configured
Git identity and omit bodies, trailers, sign-offs, co-authors and generator
attribution. Check the actual commit message and post-commit status.

Separate authorization is required for pushes, PRs, ref or remote changes,
Git configuration changes, and destructive or history-rewriting operations.
The Runner may only exercise Git authority assigned to its current phase.
