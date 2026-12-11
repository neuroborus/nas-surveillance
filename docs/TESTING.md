# Testing and Acceptance

## Local gates

Run the repository check after changing skills, repository structure,
documentation or its tooling.

```bash
just check-repo
python3 tools/check_repository.py
```

These are equivalent routes. The checker uses Python 3.9+ and Git. It checks
maintained Markdown line counts, inline relative links and anchors,
documentation reachability, skill entry metadata, canonical symlinks and
representative private-artifact ignore rules. See the [navigation conventions](CONVENTIONS.md#documentation-and-working-data)
for supported link routes and manual checks. Review external URLs and more
complex Markdown or YAML separately. When authoring skills, also
run the platform's general validator when available.

The application gate applies once the crate exists. Run it for changes to
Rust, the lockfile or app dependencies. Builds require the Rust toolchain,
pkg-config, and system SQLite 3.37 or later with development files
(`libsqlite3-dev` on Debian). `just check-rust` runs the following.

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps
cargo test --locked --workspace
```

`just check` runs both the repository check and the Rust gate for the root
crate. With the locked dependencies cached, run it offline with
`CARGO_NET_OFFLINE=true just check`.

## Behavioral coverage

Use [test-authoring](../.agents/skills/test-authoring/SKILL.md),
[reviewed requirements](product/REQUIREMENTS.md) and the
[supplied testing requirements](product/TECHNICAL_SPECIFICATION.md#10-testing).

Configuration tests cover the example and default-deny actor/route policy,
malformed and unknown TOML, invalid media and resource bounds, and redacted
token and secret-file handling. They use synthetic identifiers and tokens.

The offline lifecycle tests drive the library through typed commands and fake
storage and media adapters. They exercise fail-closed authorization, adapter
availability, restored intent, delayed and failed intent writes, busy and
duplicate requests, and partial acquisition cleanup. They also cover recording
transitions, late completions scoped to their original operations, and teardown
after finalization or release failure. Retry scheduling,
actual media capture and playable output, and delivery require later tests.

The SQLite integration tests use isolated workspace directories. They cover
schema initialization, refusal of unrelated or future databases, rejection
of symlinked state directories even with a trailing slash or dot, intent
acknowledgement and restart, atomic incident and initial-part allocation,
redacted write failures, bounded lock contention on write and commit, and
restored event history with stable archive names. These cases exercise
metadata persistence on the workstation. Media recovery and NAS volume
placement require separate evidence.

The offline detector tests exercise the public API with generated grayscale
frames and controlled timestamps. They cover static scenes, small noise and
isolated spikes, gradual drift, rapid global illumination, moving patches,
composition changes, displacement and lens obstruction. They verify recovery
to a changed background, retriggering, activity across brief quiet intervals
and during alternating brightness, and timing resets across long gaps. They
also cover invalid configuration and samples, state preservation after sample
rejection, and inclusive size, area, magnitude and timing limits.
[Detector contract](ARCHITECTURE.md#offline-detection)

| Area | Evidence to collect as features land |
| --- | --- |
| Detection | Target calibration and detection latency with sampled camera input |
| Capture and lifecycle | Bounded buffers, state persistence, disarm release, camera reconnect and microphone failure/recovery, authorized manual photo/clip in both states and during recording |
| Recording | Timestamp and A/V continuity, keyframes, interrupted recovery, preview readiness and a sustained incident through the full duration cap |
| Interface substitution | Run typed commands and core lifecycle, recording and storage with fake adapters, and verify fail-closed control, media access and delivery for absent, invalid or unauthorized actors or routes |
| Delivery | Command and callback authorization, destination revalidation, playable oversize segmentation with audio, retry and rate-limit handling, interruption and restart |
| Storage | Retention and space safeguards under controlled pressure, app-owned paths, active recordings and interaction with pending delivery |

## Acceptance evidence

Each criterion in the [product checklist](product/TECHNICAL_SPECIFICATION.md#11-acceptance-criteria)
currently has status **NOT RUN**. Track each criterion with its observed
PASS, FAIL, BLOCKED or NOT RUN result, tested version and configuration,
reproduction procedure, and sanitized evidence. Keep workstation tests distinct
from live target receipts and distinguish measured results from spec targets.
The [measurements plan](MEASUREMENTS.md) covers the target resource scenarios.

Target calibration, capture and A/V behavior, playable recording and rollover,
Telegram delivery, deployment and resource acceptance remain pending. The
supervising operator owns target validation and readiness reporting through
the existing Telegram relay.
[Initial host observations](NAS_DISCOVERY.md#initial-findings)
