# Agent Instructions

Read the [document map](docs/README.md), the relevant sections of the
[reviewed requirements](docs/product/REQUIREMENTS.md), and the
[repository conventions](docs/CONVENTIONS.md) before editing. Follow the
[Runner workflow](docs/DEVELOPMENT.md#runner-workflow) for tracked
non-experimental implementation. [Architecture](docs/ARCHITECTURE.md) records
intended boundaries, verified decisions and open choices.

Keep work within the requested scope. Use [NAS operations](.agents/skills/nas-operations/SKILL.md)
before any NAS access or pilot planning. Use [Git workflow](.agents/skills/git-workflow/SKILL.md)
for changes to the Git index, history or remotes.

| Work | Skill |
| --- | --- |
| File ownership, agent instructions, skills and document routes | [project-structure](.agents/skills/project-structure/SKILL.md) |
| Rust lifecycle, configuration, interfaces, persistence and resource bounds | [rust-service](.agents/skills/rust-service/SKILL.md) |
| Camera, detector, buffering, audio, encoding and media finalization | [media-pipeline](.agents/skills/media-pipeline/SKILL.md) |
| Bot commands, authorization, notifications and upload delivery | [telegram-delivery](.agents/skills/telegram-delivery/SKILL.md) |
| Test design and measurements | [test-authoring](.agents/skills/test-authoring/SKILL.md) |
| Documentation, instructions, skill changes and reading routes | [documentation-maintenance](.agents/skills/documentation-maintenance/SKILL.md) |
| Independent executor and reviewer workflow | [subagent-quality-loop](.agents/skills/subagent-quality-loop/SKILL.md) |

Use [finalization](.agents/skills/finalization/SKILL.md) to update affected
documentation, run applicable checks and report observed evidence. Follow the
[development workflow](docs/DEVELOPMENT.md) for task scope and handoff.
