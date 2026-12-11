# Architecture

## Status

The Rust library models offline control and lifecycle
transitions and detects significant changes in reduced grayscale frames. The
executable, media and Telegram adapters are pending. SQLite persists desired
intent and event metadata. Deployment and application performance remain
unverified.
[Initial target discovery](NAS_DISCOVERY.md#initial-findings)

## Component boundaries

| Area | Intended ownership |
| --- | --- |
| Runtime | One modular Rust application in one Compose service. It owns desired state, actual state and bounded recovery. Bot control continues across media pipeline failures and disarming. |
| Capture and detection | The media pipeline owns camera and microphone handles, timestamps and bounded A/V history. Rust analysis stays visual-only and receives sampled, reduced grayscale frames. |
| Recording | The recorder owns event and incident identity, pre/post-event timing, playability, rollover and crash recovery. A preview job can become ready before the original is finalized. |
| Storage | App-owned HDD archive for originals. Prefer an available application SSD for durable state and spool. The factory SSD stays reserved for UGOS. |
| Interface boundary | The core owns typed control commands/results, media handles and event/notification delivery contracts independent of the interface. Authorized delivery jobs run independently of capture and recording. |
| Telegram adapter | First required interface. Long polling translates commands and callbacks to typed control operations. Adapter-specific transfer segmentation preserves the local original. |
| Deployment | No published ports or privileged container. Limit device and filesystem grants to the validated requirements, and run as a non-root identity where supported. |

## Startup configuration

Copy [config.example.toml](../config.example.toml) to the ignored
`config.local.toml`. Complete the actor/route pairs and delivery routes with
verified private-chat identifiers. The shipped example fails startup until
both lists are populated. Control compares exact pairs. A delivery route
grants eligibility for automatic delivery only. The runtime adapter
must verify identities and chat privacy before forwarding requests or sending
media. See the [reviewed requirements](product/REQUIREMENTS.md#configuration-interpretations).

Use the variable names in [.env.example](../.env.example). Export exactly one
of `TELEGRAM_BOT_TOKEN` and `TELEGRAM_BOT_TOKEN_FILE` for the process. The
loader reads the process environment directly. A secret file must be a regular
file at an absolute path, readable by the service at mode `0400` or `0600`.
Use administrator-controlled parent directories and provision the secret with
the service identity in mind. The loader rejects symlinks at the final path
component, accepts a single trailing line ending in a file, and redacts input
and errors. Rotate or replace the credential through the deployment mechanism.

`StartupConfig::load` bounds configuration and secret reads and validates
settings before service composition. Serde and TOML handle typed parsing and
reject unknown keys. Linux open flags from libc reject final symlinks and
avoid blocking on pipes if the entry changes during open. The example uses
the advertised 1080p30 input and 1080p15 output. Device selection, physical
volume identity and permissions still need checks where I/O is opened. Use
disjoint application paths for HDD archive, application-volume state/spool
and tmpfs scratch. The loader checks path structure and configured budget
relationships. Runtime reservation and physical free-space enforcement are
storage work. Scratch budgets cover pre-roll, the capture queue and an open
segment. Spool budgets cover preview source fragments and one capped transfer
payload per configured archive slot plus the preview slot.

## Offline lifecycle

`Orchestrator` accepts restored desired intent at startup and requests
acquisition when it starts armed. It tracks desired intent, actual lifecycle
state and reported adapter availability independently. `ARM`, `DISARM` and
status share the same authorization policy for verified actor and route pairs.

The core returns a typed intent write for a state change. It allows one write
at a time and returns busy for another authorized `ARM` or `DISARM` while the
write is pending. Status remains available. A matching storage success applies
the new intent, produces an acknowledgement and returns any media effect due.
The SQLite adapter completes this effect after the transaction ends. The
runtime that schedules the effects is pending.

Media effects carry session and recording operation identifiers. The media
adapter must clean up partial acquisition or recording-start resources before
reporting failure. Disarm requests cancellation of pending acquisition or
recording start and waits for the operation's result. It releases a late
acquisition and finalizes a late recording start under their original
identifiers. The media adapter closes the recorder even when finalization fails,
and the core still requests session release. Once release is requested, the
core waits for successful release before starting another session. Release
failure keeps the session in teardown until the adapter reports quiescence.
Completions for other operations have no effect. The core retains the latest
media failure until a new acquisition.

Device I/O, retry scheduling, media output, manual capture, media
lookup and event delivery contracts are pending. Recording operation identifiers
are local to an orchestrator instance. The recorder will use storage-assigned
identities for durable events.

## Durable state and event metadata

The SQLite adapter opens `surveillance.db` under the validated state directory.
Place state and spool on a user application volume and reserve the HDD volume
for the archive. Keep the UGOS factory SSD outside these paths. Give the
service a private, writable state directory with trusted parents. The
adapter requests mode `0700` for directories it creates and rejects a
symlink at the final state directory or database path. The supervisor still
verifies volume placement and access on the target.

The adapter links the system SQLite library through rusqlite. The distro
supplies the library and the service runs without a database server.
SQLite 3.37 or later is required for strict tables. Foreign
keys enforce part ownership and full synchronous commits protect acknowledged
intent. An application identifier and `user_version` guard transactional
migrations. A fresh database starts disarmed. An incompatible schema or an
unreadable intent fails startup. Short operations have a 100 ms SQLite lock
wait, with contention reported for the caller to handle.

The adapter restores committed intent into the existing orchestrator before
acquisition. A rejected write leaves the previous intent in effect and clears
the pending operation so an authorized request can retry. The service will
own the synchronous connection at its storage effect boundary.

One transaction assigns a durable incident ID and its initial part ID.
Later parts join the same incident. IDs are monotonic within the database and
history reads return up to 100 rows per call. Each part ID allocates a stable
`part-<id>.mp4` name relative to the configured archive. Keep the archive and
its database paired across moves or restores. A metadata row reserves a
name. Media creation, publication, reconciliation, cleanup and spool
management belong to the subsequent storage and recording steps. Media
bytes stay on the filesystem.

## Offline detection

`Detector` accepts tightly packed 8-bit grayscale frames of a fixed shape and
elapsed timestamps from a caller-owned monotonic clock. The frame limit is
307,200 pixels. The background, stability reference and previous active frame
are allocated once and use six bytes per pixel together. Configuration and
sample errors are typed. Rejected samples leave detector state intact.

The first frame seeds the background. The detector counts pixels whose
absolute difference meets the magnitude threshold and that have at least one
orthogonally adjacent pixel meeting that threshold. Activity starts when
consecutive samples meet the changed-pixel area threshold for the configured
confirmation duration. While idle below the area threshold, the background
adapts using elapsed time and a configurable time constant. It stays fixed
during confirmation and activity so a rapid whole-frame change can qualify.

During activity, a significant change against either the current stability
reference or the preceding accepted frame restarts the stabilization timer.
Sustained stability adopts the latest frame as the new background and emits
a stabilization signal. Each result includes the current activity state,
any activation or stabilization transition, and the filtered pixel count
against the background before the sample updates it.

The minimum sample period bounds the accepted cadence. After an interval
longer than the configured maximum, the arriving frame starts fresh timing
evidence. Activity carries across the gap, and the detector gives the gap no
credit toward confirmation, stabilization or background adaptation.

Camera sampling, resizing, target calibration and wiring these signals to
recording remain future work.
[Detection requirements](product/TECHNICAL_SPECIFICATION.md#42-significant-visual-change-detection)

## Replaceable interfaces

Keep Telegram types, Bot API calls and its authorization mapping inside the
adapter. Map verified actors and eligible routes into core policy inputs.
Enforce authorization at core control and media boundaries for every
adapter, including event lookup and delivery. Missing, invalid or
unauthorized actor or route information must fail closed. Keep routing and retries from becoming
capture or recording dependencies. The core lifecycle, storage and recording
must be testable with a fake interface. Add another concrete interface only
for an actual need.

## Decisions requiring evidence

Use [NAS discovery](NAS_DISCOVERY.md) to record capabilities and conflicts before
implementation. The native H.264 path is a candidate with timestamp warnings,
1080p15 is unadvertised, and microphone capture remains unverified. Validate the
container pipeline before fixing deployable defaults.

| Decision | Evidence needed |
| --- | --- |
| Camera and microphone selection | Stable device identities, stream modes, supported audio rates and available permission model |
| Video path | Viable native compression and container compatibility, then measured hardware H.264 and software alternatives where needed |
| Correlation and recovery | A/V timebase and drift behavior, bounded keyframe interval, playable rollover at the media-time cap and recovery after interruption |
| Libraries and processes | Required features, supported upstream behavior and impact on the full container |
| Storage and state | Confirmed HDD/SSD mounts, ownership and isolation, durable queue, retention coordination and cleanup/recovery policy |
| Telegram delivery | Verified API limits for the chosen endpoint and method, retry/expiration behavior and playable upload segments |
| Deployable defaults | Validated resolution, capture cadence, detector calibration interval, camera and microphone fallback, and [resource measurements](MEASUREMENTS.md) |

Update this page as decisions are verified, retaining the rationale and links to
evidence. Operational acceptance follows [testing](TESTING.md).
