# Repository Conventions

Write repository prose, source, comments, logs and test descriptions in
English. Use standard Rust naming. Keep boundary errors typed and diagnostics
redacted. Use synthetic values in examples and fixtures.

## Ownership

Use one root application crate named `nas-surveillance`. The current library
(`nas_surveillance`) exposes the offline lifecycle for integration tests and
future adapters. When adding the executable of the same name, keep its entry
point thin and put lifecycle decisions in the library.

| Intended path | Responsibility |
| --- | --- |
| `Cargo.toml`, `Cargo.lock` | Application package, declared features and locked dependencies |
| `src/lib.rs`, `src/orchestrator.rs` | Library entry point, typed control policy and lifecycle decisions |
| `src/service.rs`, `src/service/` | Service coordinator, transport-neutral control and bounded effect dispatch |
| `src/main.rs` | Executable dispatch and exit reporting |
| `src/config.rs`, `src/diagnostics.rs` | Validated configuration, safe secrets boundary and health reporting |
| `src/camera.rs`, `src/encoding.rs` | Device acquisition and codec/muxer boundaries |
| `src/detection.rs`, `src/buffer.rs`, `src/recording.rs`, `src/recording/` | Deterministic visual rules, bounded history, local recording and incident staging |
| `src/storage.rs`, `src/storage/` | App-owned paths, durable state, metadata, retention and storage safeguards |
| `src/storage/migrations/` | SQLite migration SQL for v2 onward |
| `src/adapters/telegram/` | Telegram Bot API, hosted runtime composition and transport-specific delivery |
| `src/delivery.rs`, `src/delivery/` | Transport-neutral delivery contracts and independent durable outbound jobs |
| `tests/`, `tests/fixtures/` | Cross-module tests and synthetic or generated fixtures |
| `Dockerfile`, `docker-compose.yml` | Reproducible image and isolated NAS deployment |
| `config.example.toml`, `.env.example` | Documented safe example settings and secret variable names |
| `tools/` | Repository checks and justified development or measurement tooling |

Split modules only when that clarifies ownership. Keep pure decision logic
independent of camera, network and persistent storage interfaces. Introduce
adapters and traits where effects or a test seam require them.

## Documentation and working data

- Use [the map](README.md) to reach maintained documents, and link to owning
  pages rather than duplicating their rules. Document planned and observed
  behavior separately.
- [Reviewed requirements](product/REQUIREMENTS.md) owns clarification
  and deviation decisions. Preserve the supplied specification bytes.
- Keep relative Markdown links within the checkout. Give every maintained
  document an inline link route from its entry point. For checked routes,
  use inline links in ordinary prose or list items and ATX headings.
  Put route lines within three leading spaces. Check other Markdown
  constructs manually, including reference-style links and nested list
  continuations indented four spaces or more. Keep examples in code fences.
- Keep Markdown files under `.agents/skills/` at 100 physical lines or fewer,
  README files at 150 or fewer and other maintained Markdown at 1,000 or fewer.
- Keep credentials, private media, state databases and build output outside
  version control. Generate media fixtures from tracked synthetic inputs and
  code. Use ignored `LOCAL_ARTIFACTS/` for local working records.
  The [NAS change log](../.agents/skills/nas-operations/SKILL.md#change-record)
  owns operational records.
- `AGENTS.md` and `.agents/skills/` are canonical. Keep `CLAUDE.md` and
  `.claude/skills` as relative symlinks to them.
