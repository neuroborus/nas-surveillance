---
name: finalization
description: Finalize a reviewed NAS Surveillance change with exact candidate checks, documentation and evidence for the authorized handoff.
---

# Finalization

Read the [Runner workflow](../../../docs/DEVELOPMENT.md#runner-workflow) and
complete [documentation maintenance](../documentation-maintenance/SKILL.md).
Run applicable [local gates](../../../docs/TESTING.md#local-gates) against the
candidate workspace. Review its whole inventory, including new files. Use
`git diff --check HEAD` when HEAD exists and
`git diff --no-index --check /dev/null <file>` for each added file outside the
index. For this no-index check, exit 1 with empty output is expected for a
clean added file. Diagnostics or any other nonzero status fail the check.
An unborn bootstrap checks individual files.

Declare task-specific checks before execution. Distinguish running the local
gate from real NAS or Telegram acceptance. If a necessary local check is
unavailable, use the installed Runner's environment-blocker path. Report
external checks assigned to the host as pending until demonstrated.

Only the Runner-designated finalization role attests for the frozen candidate.
Keep review, finalization and terminal confirmation evidence tied to that
candidate. Recheck a changed candidate through the applicable gates. Apply
[Git workflow](../git-workflow/SKILL.md) at the authorized staging boundary.
