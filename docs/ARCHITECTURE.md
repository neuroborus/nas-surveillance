# Architecture

## Status

The Rust library models offline control and lifecycle
transitions and detects significant changes in reduced grayscale frames. The
executable, media and Telegram adapters are pending. SQLite persists desired
intent, event metadata and media publication. Deployment and application
performance remain unverified.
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
relationships. Storage checks media reservations against writable filesystem
space before issuing or growing grants. Scratch budgets cover pre-roll, the
capture queue and an open segment. Spool budgets cover preview source
fragments and one capped transfer payload per configured archive slot plus the
preview slot.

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
its database paired across moves or restores. Media bytes stay on the filesystem.

### Media reservations and publication

`MediaStorage` opens archive and spool directories with trusted parents and
requires the service identity to own them, with group and other write access
disabled. File claims record filesystem identity, inode and creation time.
On Btrfs, they use the filesystem UUID and subvolume ID so ownership survives
mount device-number changes. Other Linux filesystems use the kernel filesystem
ID. Opening a media volume requires birth-time support and, on Btrfs, a
readable subvolume ID. The optional archive cap and separate spool cap count
committed bytes and granted bytes. Admission checks available space against
each full writable ceiling rounded to the file's allocation unit. Existing
blocks do not offset the ceiling because copy-on-write can allocate new blocks
for an overwrite. Each writable file also reserves one block of transient
space for appends to a partial tail. Finalization output can use its transient
block for a seek-back patch.
The source and finalization output both count. Btrfs subvolumes in the same
filesystem share outstanding grants and the archive free-space floor.
Typed pressure preserves existing grants and originals. Periodic retention
and terminal spool cleanup are pending.

Writers use bounded handles that stay live until individually closed. Writes
cannot create holes. Partial-tail appends and finalization patches check
headroom for remaining allocations. A patch that replaces several blocks
requires extra space beyond the transient block. Source seek-back rewrites
still check the full grant totals. Storage credits only observed blocks after
syncing writes. If a file observation fails, that file loses its credit and
storage records the failure on its reservation in SQLite. Before a sync,
storage commits a pending check so publication stays blocked if the process
stops or SQLite cannot record the result. A successful guarded sync clears
its pending check. Publication rejects a failed or unresolved check and
syncs the tracked writer descriptors before recording intent. Retiring the
affected staging allows a new reservation for the same part. A pressure
refusal leaves the file and its grant intact.
Each filesystem pool synchronizes its own writes and headroom observations.
Staging and regular database operations run outside that synchronization.
A pool uses a separate connection for short writeback check and result
transactions. The filesystem sync runs between transactions.
A stopped writer can reopen its saved grant after restart or retire its
staging. Retirement records the transition before unlinking, and restart
retries it.
If creation was interrupted before ownership could be recorded, storage leaves
the unverified entry in place.
The recorder owns format validation and closes its handles before publication.
Storage syncs the output and records the closure time and accepted destination
set before linking the final archive name with exclusive creation. It syncs the
directory, removes staging, then makes the file and jobs ready together.
Recovery installs the staged file or verifies the already installed file, then
uses the recorded time and destinations. An entry that fails replay stays
pending and appears in `MediaStorage::recovery_failures` with its transition
and error. Other entries still recover and the store remains available.
Successful publication or retirement retries clear the corresponding failure.
Offers and leases check current route authorization. Live handles keep the
media owner lock held.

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
