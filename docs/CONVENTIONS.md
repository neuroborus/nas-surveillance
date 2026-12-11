# Repository Conventions

Write repository prose, source, comments, logs and test descriptions in
English. Use standard Rust naming. Keep boundary errors typed and diagnostics
redacted. Use synthetic values in examples and fixtures.

## Ownership

The scaffold currently contains repository guidance and validation tooling.
As implementation begins, add files when they have an owner and purpose.
Use one root application crate named `nas-surveillance` with an executable of
the same name. Keep the binary entry point thin. Expose a library surface
(`nas_surveillance`) when it enables realistic integration tests.

| Intended path | Responsibility |
| --- | --- |
| `Cargo.toml`, `Cargo.lock` | Application package, declared features and locked dependencies |
| `src/main.rs`, `src/orchestrator.rs` | Startup, shutdown, supervision and state transitions |
| `src/config.rs`, `src/diagnostics.rs` | Validated configuration, safe secrets boundary and health reporting |
| `src/camera.rs`, `src/encoding.rs` | Device acquisition and codec/muxer boundaries |
| `src/detection.rs`, `src/buffer.rs`, `src/recording.rs` | Deterministic visual rules, bounded history and local recording lifecycle |
| `src/storage.rs` | App-owned paths, durable state, metadata, retention and storage safeguards |
| `src/telegram.rs`, `src/delivery.rs` | Telegram adapter and independent durable outbound jobs. Keep typed interface contracts at their core owner. |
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
