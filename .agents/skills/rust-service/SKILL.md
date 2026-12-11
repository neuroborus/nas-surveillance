---
name: rust-service
description: Implement Rust configuration, lifecycle, persistence and resource bounds for NAS Surveillance.
---

# Rust Service

Read the relevant [architecture](../../../docs/ARCHITECTURE.md) and
[reviewed requirements](../../../docs/product/REQUIREMENTS.md).

- Start with one locked root application crate. Choose dependencies at the
  affected boundary and record measurable or compatibility reasons for new
  runtime dependencies. Keep startup and signal handling in the thin binary.
- Validate typed configuration before opening devices or starting tasks.
  Reject inconsistent bounds and invalid authorization; keep tokens separate
  from ordinary config and out of diagnostics.
- The orchestrator owns desired and actual state separately. Persist desired
  state before acknowledging it. Ensure shutdown, failed initialization and
  disarm cancel and join workers, close handles and finalize active output.
  Control remains responsive while media recovers or stops.
- Bound queues, memory, jobs and retry schedules. Name the overflow policy at
  each boundary. Never hold a shared lock across device or network I/O.
- Make restart/retry paths reconcile files, durable metadata and queue state
  transactionally or using explicit recoverable transitions. Test interruption
  at boundaries that can leave partial output.
- Keep typed control commands/results, media handles and event delivery contracts
  independent of Telegram. Require verified actor and route inputs at the core
  boundary and deny missing, invalid or unauthorized inputs. Test the same
  core authorization and responsibilities through a replacement adapter. Introduce only the seams used
  by a concrete adapter or fixture.
  Follow [test authoring](../test-authoring/SKILL.md) and
  [finalization](../finalization/SKILL.md).
