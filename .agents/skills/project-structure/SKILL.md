---
name: project-structure
description: Route new or moved NAS Surveillance code, settings, docs and agent skills to their repository owners.
---

# Project Structure

Read [repository ownership](../../../docs/CONVENTIONS.md#ownership) and use
the actual tree to identify consumers before moving their inputs. Introduce
directories when a file needs an owner.

Keep device and network I/O at adapters, lifecycle and resource ownership in
the orchestrator, and pure detector decisions independent of hardware.
Storage owns durable recording metadata, queue persistence and retention
coordination. Keep bot API DTOs and transport-specific authorization mapping
inside the Telegram adapter. Split a module only when its responsibility has outgrown the
file. Follow [Rust service](../rust-service/SKILL.md) for runtime boundaries.

Find path consumers in build, Compose, tests, Runner inventories and reading
routes. Update them with the move. Use
[documentation maintenance](../documentation-maintenance/SKILL.md) for
navigation, authoring and validation.
