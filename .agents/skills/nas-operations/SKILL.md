---
name: nas-operations
description: Scope and document read-only NAS discovery, temporary hardware experiments and separately authorized isolated deployment.
---

# NAS Operations

Read [discovery and pilot procedure](../../../docs/NAS_DISCOVERY.md) and the
[development authorization boundary](../../../docs/DEVELOPMENT.md#experiments-and-external-access)
before any access. Read-only inspection itself needs task authorization.
Agent Runner ownership and a passing test supply no authority for external
actions.

- Connect only with the workstation's existing `ssh nas` alias. Prefer batch
  mode and use `sudo -n` if an in-scope command requires elevation. Report an
  access failure without changing authentication or trying other routes.
- Inspect narrow system fields, mounts, device metadata and existing holders.
  Never read, list, search, hash or preview stored user files or query their
  metadata. Redact secrets and private identifiers from receipts. Inspect
  only the specific app-owned paths in scope.
- Treat opening capture streams, running a container, writing temporary
  files and installing tools as pilot actions. Use controlled synthetic
  scenes and sound, explicit device grants and only named disposable
  paths/resources. Confirm exact cleanup and verify unrelated service health.
- Require explicit scope for mutations and separately authorize disruptive,
  destructive or unrelated operations outside it. Preserve UGOS system
  storage, existing services, network/firewall, accounts and stock vendor
  tooling. Capture and external delivery are separately scoped.
- Keep experimental outputs outside version control. Remove disposable
  resources as authorized and record remaining blockers and material effects.

## Change record

After each attempted mutation, append the UTC time, purpose, sanitized
operation and outcome, verification and rollback/cleanup to the ignored
workstation `logs/` directory before the next change. Report the record by
identifier and omit user data, tokens, private media and secret configuration.
