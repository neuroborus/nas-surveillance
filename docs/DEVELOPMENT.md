# Development

## Task workflow

1. Read the [reviewed requirements](product/REQUIREMENTS.md) and
   [ownership map](CONVENTIONS.md#ownership). Distinguish the requested
   deliverable from the full product definition of done.
2. Use [NAS discovery](NAS_DISCOVERY.md) to resolve environment-dependent
   choices before implementing dependent work. Record limitations and
   supported fallbacks. Keep unresolved requirements out of frozen tasks
   that would force a material decision by the implementing agent.
3. Plan small accepted steps beginning with the Rust crate and local checks.
   Sequence media capture, detection, buffering and recording, then bot
   control, manual capture and persistent delivery. Implement storage
   safeguards and restart recovery with the features they protect.
4. Plan the isolated target pilot under [NAS operations](../.agents/skills/nas-operations/SKILL.md).
   Record measurements and application acceptance in
   [Measurements](MEASUREMENTS.md) and [Testing](TESTING.md).

## Runner workflow

Use Agent Runner for all tracked non-experimental implementation, including
production code, tests, deployment configuration and their maintained docs.
The initial owner-authorized repository bootstrap and its local commit precede
that rule's implementation workflow.

- The coordinating operator reads the installed Runner guidance for this
  checkout, supplies task scope, owned paths, criteria and checks, and
  resolves material ambiguities before execution. Use
  [the example configuration](../agent-runner.example.json) as a template
  for ignored `LOCAL_ARTIFACTS/agent-runner.json`. Check the effective model
  selection and use `gpt-6.2-sol` for every agent role, including any
  review or confirmation role. Stop if that model cannot be selected.
- Use independent mode for plan authoring, plan execution and tracked
  polishing. Obtain an accepted plan and explicitly authorized execution
  scope before implementation. A direct coordination or inspection turn
  does not stand in for a tracked implementation run.
- Once Runner owns the checkout, leave its files, Git state, inputs,
  configuration and checks frozen outside the authorized pipeline turns.
  Follow the installed checkpoints and recovery procedure. Preserve exclusive
  ownership until the run releases it.
- In plan authoring, project content and index are read-only. Plan execution
  writes only the current accepted step. Staging and local commit are reserved
  for the one-shot Runner-authorized worker commit turn. In polishing, the
  Runner alone stages at its handoff. Any later coordinator commit needs
  authorization for that change after ownership is released.
- Require distinct executor and independent reviewer, candidate convergence,
  [finalization](../.agents/skills/finalization/SKILL.md) and terminal
  confirmation whenever the installed pipeline requires them. For the
  independent review standard use
  [the quality loop](../.agents/skills/subagent-quality-loop/SKILL.md).
  The [Git workflow](../.agents/skills/git-workflow/SKILL.md) governs commit
  format and authorized writes. Access or permissions from other projects
  carry no authority here.

## Release package assets

[Dockerfile](../Dockerfile) provides independent `builder-deps` and
`runtime-deps` targets for linux/amd64. The pinned Rust 1.100.1 slim Bookworm
builder and minimal Ubuntu 26.04 runtime use signed snapshots from
`20261211T210000Z`. The [dependency recipe](../container/dependencies.sh)
checks exact signed metadata and package locks before installing with the
build network disabled. `ubuntu-bootstrap` uses a read-only bind of the pinned
Rust base's CA bundle for APT to reach the signed Ubuntu HTTPS snapshot
directly. APT verifies the TLS peer, hostname and archive signatures.
The recipe checks the exact `InRelease` hashes and verifies the stock Ubuntu
CA package by name, SHA-256, architecture and version before extracting its
certificates for `runtime-downloads`. A fresh Ubuntu base installs the locked
packages from read-only mounts and gets runtime trust from the installed stock
CA package. The Rust trust mount, download-stage APT state and package
archives stay outside the shipped layers. Fresh pinned bases supply unchanged
packages, and installation verifies the resulting inventory against each base
plus its locked changes. The build stage uses `cargo build --release --locked`
and supplies the release executable. Refresh the base, metadata and package
pins as a separately reviewed candidate with the same gates.

[Production Compose](../docker-compose.yml) uses a verified local release
tag and a project-local tmpfs volume. Select only the required
[ALSA](../docker-compose.alsa.yml) and [VA-API](../docker-compose.vaapi.yml)
device overrides. Follow [release operations](OPERATIONS.md#compose-and-scratch)
for provisioning, checks, restart and resizing.

Docker mutations stay with the supervisor outside Runner ownership. After
Runner releases the exact clean packaged commit, run the
[supervisor container gate](TESTING.md#supervisor-container-gate). The
separately authorized NAS pilot follows HOST acceptance.

## Experiments and external access

The coordinating operator may conduct separately authorized ephemeral NAS
experiments outside Runner ownership, clean up only the isolated disposable
resources created for them, and retain sanitized local evidence. Transfer
useful conclusions into the approved plan. Tracked, maintainable changes
arising from experiments enter the Runner workflow.

Runner agents use offline test inputs and fake devices and transports by
default. NAS access, capture, live Telegram calls and sending messages need
specific user authorization covering that actor and operation. An approved
experiment is scoped by [NAS operations](../.agents/skills/nas-operations/SKILL.md).
Keep runner state, private task drafts and media out of maintained docs.
