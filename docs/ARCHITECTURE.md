# Architecture

## Status

The Rust library assembles typed control, checked SQLite ownership, capture,
archive recording and publication, bounded recovery and hosted delivery. Offline
tests use generated media and fake HTTP. The amd64 package pins the Rust builder
and Ubuntu runtime with non-root Compose and scoped mounts.
The executable dispatches to the checked application on v12, which adds live-preview metadata. HOST acceptance is pending.
Hosted transfer workspaces share the checked spool budget. The checked runtime owns
capture, rollover and live preview production after input reconciliation.
[Package boundaries and handoff](DEVELOPMENT.md#release-package-assets)
[Initial target discovery](NAS_DISCOVERY.md#initial-findings)

## Component boundaries

| Area | Intended ownership |
| --- | --- |
| Runtime | One modular Rust application in one Compose service. It owns desired state, actual state and bounded recovery. Bot control continues across media pipeline failures and disarming. |
| Capture and detection | The media pipeline owns camera and microphone handles, timestamps and bounded A/V history. Rust analysis stays visual-only and receives sampled, reduced grayscale frames. |
| Recording | The recorder uses caller-assigned incident and media identities. It owns pre-event coverage, playability, rollover and media recovery. A preview job can become ready before the original is finalized. |
| Storage | App-owned HDD archive for originals. Prefer an available application SSD for durable state and spool. The factory SSD stays reserved for UGOS. |
| Interface boundary | The core owns typed control commands/results, media handles and event/notification delivery contracts independent of the interface. Authorized delivery jobs run independently of capture and recording. |
| Telegram adapter | First required interface. Long polling translates commands and callbacks to typed control operations. Adapter-specific transfer segmentation preserves the local original. |
| Upload preparation | A transport-facing module checks and prepares playable, byte-bounded video from an authorized local MP4 lease. |
| Deployment | No published ports or privileged container. Limit device and filesystem grants to the validated requirements, and run as a non-root identity where supported. |

## Startup configuration

Copy [config.example.toml](../config.example.toml) to the ignored
`config.local.toml` and populate both authorization lists with verified
private-chat identifiers. The adapter verifies chat privacy, control checks
exact pairs, and delivery-route eligibility covers automatic media and notices.
See the [reviewed requirements](product/REQUIREMENTS.md#configuration-interpretations).

For direct binary startup, export exactly one of `TELEGRAM_BOT_TOKEN` and
`TELEGRAM_BOT_TOKEN_FILE` in the protected environment. Use an absolute regular
file readable at mode `0400` or `0600` under administrator-controlled parents.
The loader rejects final symlinks, accepts one trailing line ending and redacts
inputs and errors. Rotate credentials through deployment.

`StartupConfig::load` bounds configuration and secret reads, rejects unknown
keys and validates path and budget relationships. Linux open flags reject
final symlinks and avoid blocking on substituted pipes. The example uses
1080p30 for input and recording. Device selection is checked at acquisition.
Use disjoint HDD archive, application-volume state/spool and tmpfs scratch.
Storage checks writable space before issuing or growing grants. Scratch
covers leased history, queues and open media. Spool covers preview source
fragments and one capped payload per archive slot plus the preview slot.

### Read-only storage preflight

Both config modes use `cli::CheckedStartup::check` to load settings and the
token before `StoragePreflight::check` walks all four roles without symlinks.
Preflight uses `faccessat2` to check effective access, rejects visible overlap
and records the role descriptors and the regular, single-link, readable and
writable database descriptor or its absence. SQLite, acquisition and outbound
work follow preflight.

`MediaStorage::prepare` rechecks device, inode, `statx` mount ID and access. It
requires service-owned roots protected from group and other writes, builds
archive and spool budgets and retains scratch. It takes nonblocking exclusive
`flock` on state before SQLite and rechecks the directory, database and sidecars.
It keeps valid crash artifacts and creates an absent database exclusively at
mode `0600`. The lock outlives SQLite and escaped handles.

Admission rechecks the binding before three literal absolute opens with
`SQLITE_OPEN_NOFOLLOW` and creation disabled. It verifies writable connections
and binding before SQL, migrates once and restores intent and grant totals.
[Startup replay](#automatic-delivery-readiness) settles routes, attempts,
publications and workspaces. SQLite resolves paths independently, so deployment
requires stable operator-controlled parents and mounts.
[Storage admission tests](TESTING.md#validated-storage-admission) · [Host acceptance](TESTING.md#acceptance-evidence)

### Normal startup and shutdown

The binary dispatches OS arguments through `cli::Invocation::parse`. Validation stops at `CheckedStartup::check`.
`cli::run_normal` checks inputs, calls `adapters::telegram::runtime::start` and joins the checked archive runtime.
One checked store supplies saved intent, policy, replay and the transfer pool. At `DeliveryReady` the adapter
shares one client for verification, polling, replies, manual uploads and durable delivery.

The SIGINT/SIGTERM bridge uses an atomic stop bit and a nonblocking pipe. The stop bit races admission. The
bridge worker cancels pending startup or requests root shutdown, including when a signal arrives before
control publication. Capture can release its source during recorder drain and SQLite stop retry. The first
typed fatal report stays primary, with cleanup errors kept in the chain. A clean signal result requires
successful shutdown or bare startup cancellation, followed by successful bridge teardown and disposition
restore.
[Normal startup fixtures](TESTING.md#normal-startup-fixtures)

The synthetic diagnostic binds four held storage roles and copies exact revisions under playback leases into
exclusive descriptor-relative exports. It copies the durable preview while the original is open and retries
transient playback contention within the existing deadline. Typed disarm follows detector confirmation and
committed A/V coverage in the trigger's capture generation. It verifies both source cuts and rechecks the export
bytes before settlement and retention. The preview receipt must commit before it accepts the original offer,
and the original receipt must commit before joined shutdown. Work shares one 60-second deadline and each offer has its own dispatch deadline.
A stop during cleanup or the final signal handoff rolls back exports. Exit status is 2 for usage, 1 for
failure and 0 for validation, completed diagnostics or clean shutdown. Only completed diagnostics print success.
[Diagnostic fixtures](TESTING.md#synthetic-diagnostic-fixtures)

## Offline lifecycle

`Orchestrator` accepts restored desired intent at startup and requests
acquisition when it starts armed. It tracks desired intent, actual lifecycle
state and reported adapter availability independently. `ARM`, `DISARM` and
status share the same authorization policy for verified actor and route pairs.

The core returns a typed intent write for a state change. It allows one write at a time and returns busy for
another authorized `ARM` or `DISARM` while the write is pending. Status remains available. A matching storage
success applies the new intent, produces an acknowledgement and returns any media effect due. The SQLite adapter
completes this effect after the transaction ends. Shutdown rejects new intent changes and waits for an accepted
write to settle. A late successful arm becomes the intent restored on restart. Shutdown suppresses acquisition and
retries and completes only after teardown and write settlement.

Media effects carry session and recording operation identifiers. The media adapter must clean up partial
acquisition or recording-start resources before reporting failure. Disarm, shutdown and terminal loss of the
current source cancel pending acquisition or recording start and wait for the operation's result. They release a
late acquisition and finalize a late recording start under their original identifiers. An active recording is
finalized once. The adapter closes the recorder even when finalization fails and the core still requests session
release. The adapter cancels and joins source workers and closes session resources before confirming release. A
failed release keeps teardown pending until the adapter confirms quiescence.

An acquisition failure after cleanup, or terminal source loss after teardown, can schedule a new acquisition while
desired intent is armed. The session retry delays are 100, 200 and 400 ms. Actual state is error during backoff and
after exhaustion. A successful acquisition clears the last media failure and resets the retry budget. Disarm resets
the budget for a subsequent arm. Disarm and shutdown cancel pending timers. Each timer belongs to the failed
session and has one effective expiry. Stale timer, source and recording reports cannot affect a replacement
session.

### Service coordinator

`Service` owns the orchestrator and runs one coordinator thread with separate
SQLite, capture start/stop, recorder, publication and manual media workers.
Startup restores committed intent and confirms all workers have started before
returning a control handle. Partial thread startup closes the worker mailboxes and joins
the workers that started before returning a typed error. A trusted transport
submits typed arm, disarm and status requests with verified identities. The
coordinator applies the core's exact-pair policy and rechecks the requester
when the matching SQLite transaction completes. The reply ticket belongs to that
requester. The adapter can poll it while continuing to process commands.

Ingress holds 16 commands and 32 reply reservations across adapter handles.
Either limit returns busy before enqueueing. An intent write reserves its
private reply and dedicated storage request and completion slots. Other
intent changes return busy while it settles. Retry dispatch and source
admission check the separate shutdown signal, including for queued opens.
Starts have operation-scoped cancellation and terminal reports have dedicated
mailboxes. Status reads cached lifecycle, tracks, recording phase, transport readiness
and publication counters. Verified ready media supplies the last event.

Initialization ends when video is running and the detector accepts a
current-generation grayscale seed. Calibration runs from the first recorded
video-ready transition to seed acceptance, including coordinator delay and any
reopen. The camera startup timeout bounds calibration. On timeout, the orchestrator
waits for release before retrying. Capture supervises later reopens and reports
terminal camera loss. Microphone exhaustion leaves video operational.

A full recorder handoff reports retryable pressure and retains the head lease.
Manual collection can still use new leases. Its bounded recorder backlog
preserves publication order and reports dropped video or audio on overflow.
The archive compares committed track coverage with the selected window, which
ends at the latest accepted detector sample or fixed stabilization cut. A paired
wall epoch maps the trigger and cut to Unix milliseconds. Classified faults show
the capture read, staging or archive phase. An active write fault requests a seal
and clears only after a confirmed write in a subsequent recording.

Committed disarm, shutdown and terminal camera loss fence ingress and cancel
surveillance opens through a flag shared by startup and acquisition workers.
The source lane stops and reaps acquisition during any recorder admission or seal. Status can show stopped tracks during teardown.
Admitted leases remain readable until recorder release or the two-second deadline. In-flight users keep their scratch charge until they exit.
Replacement waits for source stop, scratch reclaim and recorder release.
[Quiescence fixtures](TESTING.md#behavioral-coverage)

Pressure defers one admission within the armed session. Reports match the
recording attempt, camera generation and detector activation. A valid frame
after reopen can requalify capture without a new detector activation.
One archive owner thread runs blocking archive work in order. It reserves, opens and syncs a new writer, because the staging writer needs that allocation and journal layout first. Stabilization persists its stop there, with any interrupted preview closure, before acknowledging capture closure and releasing the old writer, which seals asynchronously. A failed stop write keeps the old writer while it retries within the stop-flush window; a saved retry clears its queued fence. Past the window, or on disarm or shutdown, the stop stays queued as the in-process replay fence for the service flush, and shutdown reports a stop it still cannot save. If the fallback closure also fails, the writer syncs a self-checking stop record to its claimed journal where restart looks for its seal, without the SQLite writeback guard. It holds the grant and retries until the stop or that record is durable, also through graceful recorder teardown, whose join can remain pending while neither is writable. A writer whose fragment write fails reports the failure at once but keeps its grant for the same stop handling and leaves the part unsealed. Forced external termination is left to crash recovery. Opening storage restores that record as the queued fence and the startup flush saves it, so original and successor replay keep the fixed boundary. An unreadable journal fails the open rather than admitting replay. If the owner cannot take the work, the start fails or the stop reports a write failure instead of running on ingress.
Meanwhile the recorder worker drains leases into bounded history, even after a write failure, and posts reports without blocking. An ordinary rollover link also reserves the successor's writer slot on the outgoing staging writer, so ingress starts the successor without storage access. Preview bookkeeping stays on the capture clock; preview closures, tail marks, successor tails and stop lookups run as one batch on the archive owner and apply on a later poll, while teardown completes them directly. Commands, media and owner completions set the recorder worker's own wake signal, and its 5 ms tick remains the deadline for flags, retries and seal readiness. History retained while starting stays protected until collected. A gated successor retry asks the coordinator to confirm before writer setup and reports success only after storage is ready. Until then the preview keeps its continuation, so a retired attempt returns the tail to the preview path. A discard aborts the attempt without waiting for its owner. Retiring a discarded started attempt and a capacity retry's storage check also run on the owner. A ready successor superseded before acceptance becomes the preview's tail writer once the owner reads its parent's stop.

The coordinator can bind an opened `MediaStorage` to intent, history, recording
and publication. A row-backed slot charges writing and waiting parts against
`pending_parts`. Publication scans durable work by ID. Each turn bounds input
and output hashing, journal parsing and copying. Link admission verifies
descriptors outside the shared owner and commits the exact binding.
An unusable prefix leaves its committed resume floor on the linked successor.
A foreign final name after acceptance returns the checked stage to rollover
replay. Deferred AAC follows the drain, and journal exhaustion bounds loss.
Ready snapshots verify registered claims. Original transfers follow each route's preview disposition.
[Coordinator fixtures](TESTING.md#behavioral-coverage)

Startup, shutdown, failure, recovery and pressure notices coalesce by kind
and configured destination until the transport takes them. The latest
occurrence determines the pending notice's position.

The publication worker also checks event media availability and opens the
published revision requested by the service. It reports preview readiness
while recording is active and reports finalized recording metadata separately.
Each destination queues 32 best-effort event notices and drops the oldest on
overflow. Telegram shows event identity, UTC time and known duration from readiness
metadata. Durable delivery stays downstream, independent of notice handles.
Recording operation identifiers are local to the orchestrator.

### Manual capture

One manual slot covers capture, output and delivery. A disarmed snapshot uses
temporary video-only acquisition. A disarmed clip also starts configured
audio. Both bypass the detector and leave desired intent unchanged. Physical
manual capture uses the same V4L2 timestamp gate, selected VA-API path and
bounded fallback as surveillance. If arm commits while a manual request owns
the source, the coordinator cancels the request and waits for confirmed release
before starting surveillance.

Armed requests share the existing capture consumer and the recorder keeps
its original input. Manual capture uses eight queued loans and one active loan
with a combined page charge capped at the smaller of `scratch_bytes` and
32 MiB. While a manual collector is active, new eligible capture units use
anonymous kernel memory files. Only those files may be lent. Recorder leases
for them remain charged to the normal capture budget until released. Manual
loans then retain those pages under their own budget without occupying the
configured scratch mount. An overflow fails the manual request and leaves
the recorder handoff intact.
Camera loss or a change of camera generation fences unfinished requests,
including when a track reopens inside the same surveillance session.

The media worker copies the needed fragments into anonymous memory-backed
files, limited together to the smaller of `scratch_bytes` and 64 MiB.
Temporary startup has the configured camera startup deadline. Capture allows
two configured segment intervals, two output frame periods and one input
frame period for pipeline lookahead, and 300 ms of timing margin. Clips
receive five additional seconds. The worker selects the first eligible frame at or after
the capture boundary for a full-resolution JPEG or a five-second MP4. It
aligns continuous AAC to the camera clock, trimming or filling up to 300 ms
at the edges. Missing or discontinuous audio yields an explicit degraded
result with video only. A microphone reopen outside the selected window
can leave a continuous run available for the full clip. Worker completion
time settles the collection deadline and starts the ten-second FFmpeg
assembly deadline. The coordinator allows one 50 ms interval to receive a
collection report without extending capture. The worker releases input before
assembly, and a temporary source must confirm release before handoff.
Shutdown fences completed output. Armed capture stays available to the recorder.

A single anonymous output is limited to the smallest of `scratch_bytes`,
`video_max_bytes` and 32 MiB. These manual budgets are separate from the
capture scratch budget. The output expires at the smaller of 30 seconds and
`attempt_timeout_seconds` after handoff to the requester. A confirmed retryable
failure retains the same payload for at most ten more seconds within that
original lifetime. Delivery, terminal failure and ambiguous outcomes release
it. Authorized disarm, shutdown, expiry and requester revocation cancel the
attempt. A stop handle also releases the hosted worker's retained payload.
The coordinator reclaims output during a stalled transport.

## Durable state and event metadata

The shared SQLite adapter opens `surveillance.db` in the validated state
directory. Use a private state directory with trusted parents. The adapter
requests mode `0700` for directories it creates and rejects final symlinks.
Use an application volume for state and spool and the HDD for the archive,
outside the UGOS factory SSD. Target acceptance verifies placement and access.

The adapter uses system SQLite 3.37+ through rusqlite for strict tables.
Foreign keys enforce part ownership. Full synchronous commits protect intent.
Storage validates application ID, version and canonical schema before migration.
One transaction applies pending SQL from inline v1 and `src/storage/migrations/`.
The files cover media v2, accounting v3, retention v4, readiness v5, checkpoints v6,
scheduler v7, grants v8, handoff v9, owned previews v10, rollover v11 and live preview v12.
Legacy requests keep closure timing and a null capture generation. Invalid schemas or
intent yield typed startup errors. Fresh state starts disarmed. Lock waits cap at 100 ms.

The service restores intent before acquisition. Its storage worker reports
commits with the original write identifier. Rejection leaves the previous
intent in effect and clears the pending operation. One event history or media-open
request can be pending, with separate capacity for intent commits and backlog
polling. Shutdown settles the event ticket and discards late results and leases.

Incident creation commits the first part, route intents and any owned-preview
declaration together, even at zero grant. It records the capture epoch, trigger
window, clock anchor, ceilings and custody. Live declarations add generation,
audio mode and grace. Closure maps capture time to expiry and preserves the first
expiry and interruption state on retry. Later parts keep the incident ID. History
returns up to 100 incidents. Keep the database paired with its `part-<id>.mp4` files.

### Media reservations and publication

`MediaStorage` requires trusted archive and spool parents and service-owned
directories without group or other write access. Claims record filesystem
identity, inode and birth time. Btrfs uses UUID and subvolume ID so claims
survive mount device-number changes. Other Linux filesystems use the kernel
filesystem ID. Volumes require birth times and readable Btrfs subvolume IDs.

Eligible retention precedes owned recording admission. Storage reserves a
writer slot and the complete source, output and journal grant. One transaction
commits the grant with the incident and its first part and preview intents,
or with the successor part. A live preview's first successor link saves a spool
allowance through writer retirement, funded when capacity permits. Archive
pressure preserves existing grants and unexpired originals and creates no
partial incident or successor. Slots stay charged through cleanup and pool
settlement. Pool charges round ceilings and include tail headroom and metadata
for owned files. Btrfs subvolumes share charges and the archive free-space floor
on the same filesystem. Preview and transfer reservations use the spool pool.
Transfers can sync or attach anonymous payloads and keep custody through cleanup.

Bounded writers forbid holes. Rewrite headroom covers copy-on-write, including
the conservative legacy source budget and extra blocks for multi-block output
patches. Guarded sync credits observed allocations. A failed observation
removes credit and records the failure. Publication requires the original
guarded sync to commit its successful result. An interrupted check leaves
the grant ineligible for publication across reopen. The caller can retire
the staging. Each pool serializes writes and headroom observations and uses
a separate SQLite connection for short writeback transactions around sync.

`MediaProducer` shares the storage owner with delivery. It selects and commits
transitions under the owner mutex and releases it for descriptor opens, pool
waits, sync, install and unlink. Standalone storage and maintenance replay
reuse these transitions. A per-media fence protects file work through pool
settlement. Growth can share the writer lease. Publication and retirement
require closed writers, and retirement respects upload leases.

File setup retries with the saved media ID. Writers open after the directory
sync and claim commit. Unverified entries survive interrupted creation.
The journal reserves separate space for fragment and terminal records.
Standalone checkpointing syncs staging before saving the protected offsets
and output generation. Standalone grants reopen through their original APIs.
V9 stamps production rows at admission and saves the source and journal
offsets with a streaming digest after fragment synchronization. A missing
or torn seal leaves an interrupted prefix. Recovery verifies exact input
claims and the digest with read-only descriptors. Live writer batches advance
both offsets after checking file versions across sync and under the SQLite
write lock. A clean loss reaches the collector for rollover or seal. Rollback
restores prefix placement credit. Uncertain writes keep the guard for replay.
Reset keeps the output ceiling and copy-on-write reservation. Capacity errors,
interrupted writeback and output failures fence the generation. Recovery records an
output-only replacement intent and syncs removal of the old claim before
registering a fresh claim. A durable attempt limit bounds collisions, and
retirement preserves foreign entries and surviving route work.

The recorder probes production output through the exact read-only descriptor.
It saves a validated outcome bound to the claim, generation, length and
playable span. Storage accepts the binding, closure time and route jobs
before installing the archive name without replacement. Replay preserves
those identities, verifies exact length before install and readiness, syncs
the directory, and removes exact staging claims. Storage keeps up to 32
recent recovery diagnostics and pages durable work after eviction.
Live handles retain the media owner lock. The v9 Native workspace gate
passed 251 tests. [Replay and decode evidence](TESTING.md#archive-and-durable-delivery)

### Automatic delivery readiness

Originals stay held per route until the preview is confirmed or durably terminal.
Preview failures queue notices. Prepared open locks the verified state directory
before SQLite and loads committed intent and writer grants. Replay reclaims transfer
workspaces on the verified spool and restores state-directory `notice_retry` outside
the store mutex. It commits route policy before dispatch. The retry file protects
unstarted notices through contention and shutdown.

The archive supervisor protects the shared workspace before camera or writer
admission, even in capture-only startup. It registers stop and join handles before
committing startup against cancellation. At `DeliveryReady`, authorized manual media
and ready deliveries proceed alongside replay. Replay restores owned-preview placement
credit outside the mutex. Live declarations bypass legacy unbound recovery. Blocked
output keeps its charge and holds. Definitively lost output without recoverable
custody records `unrecoverable`. Delivery requires verified claims, current routes,
an unexpired source and bound attempt proof, including after notice dispatch.
Idle checked spool handles are weak. Admitted workspaces retain custody through
cleanup. The Telegram adapter's hosted runtime exposes its shared client after spool replay.
Shutdown stops new lookups and retains live proofs through receipt settlement.

Before `Complete`, startup replays writers through the prepare-time cutoff, then
closes interrupted live preview windows and checks saved pairs in bounded pages.
Verified pairs restore placement credit against existing spool charges. Partial
pairs keep custody and defer retry. At `Complete`, surveillance follows saved
intent and the supervised preview worker starts processing. Capture verifies scratch before device access.
Maintenance retries deferred writers in pages. Fresh writer admission and every owned-preview ready commit recheck shutdown under the SQLite write lock.
Rollback, cancellation and fatal failure fence effects before joining workers and
releasing custody. Accepted writes settle and saved intent survives. Terminal
polling loss marks transport unavailable and leaves capture and delivery active.
[Startup replay evidence](TESTING.md#bounded-startup-replay)

A committed preview remains charged while a dispatch or playback lease holds
it. Once all destinations are terminal and leases close, storage saves a
deletion intent, unlinks the claimed file, syncs the spool directory and
removes the media row. Replay protects foreign entries and keeps terminal job history.
The media accounting trigger releases committed spool bytes when the row
is deleted. Runtime callers can retry reclamation after the last lease drops.

### Automatic attempt checkpoints

Schema v6 extends the existing media queue. A job keeps its stable media
key, and each preparation opens the committed source by its stored file
claim and byte length. Storage verifies recorder publications on the leased
descriptor before charging an attempt. The adapter receives the configured
`video_max_bytes` ceiling and records an ordered manifest one description at
a time. Each description includes a reproducible source span, length and SHA-256 fingerprint.
The manifest is sealed before the first send. Recovery discards unsealed
descriptions and keeps a sealed manifest for subsequent attempts.

The coordinator prepares one immutable payload reader at a time outside
storage transactions. The delivery boundary reads it through a fixed-size
buffer to verify its size and fingerprint and rewinds it for streaming.
Regenerated parts must match the sealed manifest. Preparation exposes bounded
reads and seeks through a borrowing reader while retaining ownership of the
source lease. Each verified payload is bound to that exact lease. The same
charge, source lease and deadline carry into dispatch. Storage rechecks
readiness, route authorization and age, then saves the part identity and
dispatch marker before handing out the bounded send reader. Part IDs combine
the stable job ID and manifest ordinal.

The transport result is classified when the operation stops and retained
with the lease through any database write retry. The matching active attempt
commits each receipt with progress to the next part. Confirmed parts are
skipped, and the final receipt closes the job.
During shutdown, classified on-time receipts remain eligible for SQLite busy retries for one second from the first stop signal.
Persistent contention surfaces as a storage error, and restart reconciles the unresolved dispatch.
Preparation failures, deadline overruns and interrupted preparation spend the
current part's retry budget. Retry times combine capped exponential backoff
with any longer transport delay. Interrupted dispatches and missing or late
receipts record uncertain acceptance. The job reports possible duplication
and queues one ambiguity warning. Exhaustion and other terminal outcomes
persist a reason and a pending notice and release the affected preview hold.
If the configured attempt limit falls, startup closes jobs that already used
the revised budget. Legacy spool sends remain outside automatic recovery.

`src/delivery/adapter.rs` owns adapter contracts and checked forwarding. The
scheduler’s `operation` owns deadlines, cancellation, wakeups and shutdown grace.
Its `worker` owns context, notices and media processing through settlement,
retaining source versions and leases. Adapters own segmentation and network I/O.
The service supplies the failure reporter, publishes panic origins under the storage guard,
and requests peer shutdown before joins while recording cleanup errors in order.
[Reviewed delivery policy](product/REQUIREMENTS.md#automatic-delivery-after-uncertain-acceptance)

### Bounded automatic delivery

`DeliveryLoop` uses the archive's `MediaStorage` independently of recording
and control. SQLite orders eligible work by retry time and job ID.
One of `pending_jobs` is reserved for preview, including its active worker.
Indexed pages filter by readiness and live route eligibility. Each lane
keeps its own cursor, maximum job ID and retry cutoff per pass. Overflow,
held originals, unverified routes and delayed retries stay pending in SQLite.
Up to `archive_workers` other workers include at most one notice.

Storage requires live eligibility when charging an attempt and reserving its
lease. Outside the mutex, the worker uses one deadline for source verification,
preparation and send. One cancellation signal covers source and payload I/O
and transport waits. The adapter stops its I/O and joins its work before return.
The worker keeps its slot and source lease through that unwind. Busy manifest or dispatch writes retry within
the same attempt deadline. Admission retries for direct sends keep the verified payload and selection deadline.
Workspace admission still releases the workspace before backing off.
Cancellation brackets synchronous file I/O. A stalled worker keeps its slot
and lease until the kernel returns, then discards the late result.

The send-start decision rechecks policy and source age after the marker.
The operation also checks the media expiry at the adapter's last
cancellation check before external I/O, independently of reconciliation.
Policy withdrawal cancels affected operations. Adapter I/O runs outside
storage locks. Work that stops before external I/O records an unstarted
dispatch. Recovery treats an unsettled dispatch marker as uncertain.
Settlement rechecks admission and bound proof on each SQLite retry. The
verifier releases its lock before commit I/O. After the adapter returns,
receipts and other classified outcomes share the bounded shutdown retry window.

Schema v7 records job and incident ID cutoffs when a delivery route is
revoked. Reauthorization extends the job cutoff to include archives
published while the route was disabled. Bounded reconciliation uses those
cutoffs to close affected jobs and unbound preview intents even after
reauthorization or restart. The migration carries forward routes with
pending obligations so the first authorization save can record cutoffs
for routes absent from the allowlist.
The schema also adds durable notice retry timing. Each scheduler turn handles
one bounded maintenance page before admitting or advancing sends. It rotates
through job and producer policy, interrupted attempts, publication replay,
preview cleanup and archive and legacy spool retirement. Each category captures
an upper ID and advances its cursor past examined entries, including failures
and live leases. Subsequent passes revisit pending work. A live attempt retains
its lease and checkpoint through these passes. Archive expiry waits for live
leases. Preview expiry also waits while an on-time receipt is being settled,
so SQLite contention cannot turn a known acceptance into an ambiguous retry.
The expiry boundary still blocks fresh leases and external requests and
cancels expired sends. Both automatic and combined job offers honor the retry
deadline for automatic work. Interrupted attempts stay out of admission until
replay settles them.

One maintenance worker runs file replay and cleanup outside the storage mutex.
Storage selects work and records or claims its durable transition before the
worker performs filesystem I/O. It commits metadata after the worker finishes.
Database-only turns preserve the next file category, so a long publication
replay yields to preview and archive cleanup between pages. Shutdown joins
the maintenance worker.

The v8 Native fixtures observed dispatch and receipt settlement during file
and pool waits. [Archive and delivery fixtures](TESTING.md#archive-and-durable-delivery)

Revocation and expiry release route-specific preview holds. Terminal previews
can be reclaimed once their leases close. Retention owns archive deletion.
Notice selection and wakeups filter for allowed, verified routes. Workers bind
live proof and recheck it with the notice before durably claiming it for transport.
Job status stays pending while the worker owns the claim. If SQLite remains busy
through shutdown grace, the worker records confirmed nonacceptance in the verified
state directory. Recovery restores the notice and clears the record before another
dispatch. Accepted and uncertain claims stay ineligible on reopen. Job notices carry
terminal reasons and coalesced warnings. Verified control can query revoked outcomes.

Publication, preview disposition, policy, proof and worker or lease release
wake the loop. Indexed lookahead finds eligible retries. Storage polls reach
later pages and external deletion facts.

### Media retention and cleanup

Storage uses the recorded UTC closure time and a configurable retention
period of 30 days by default. An original stops accepting fresh leases at
the expiry boundary. A live lease protects its file until the handle closes.
Retention retires expired originals and terminal legacy spool copies. A stopped
ordinary writer uses reservation retirement. Automatic previews use their
own reclamation route and record `preview_deleting` before unlinking a
committed preview. Legacy spool maintenance terminalizes revoked destinations
and aged pending jobs so an expired copy can release its spool capacity. A live
lease protects the file and lets an already leased, authorized job settle.

Archive retirement saves the delete intent and records expiry for jobs that
are still pending. The scheduler, attempt settlement and archive retirement
queue new retention notices only for routes still authorized for the job.
Confirmations, prior terminal failures and existing notice state survive
cleanup. Each unlink verifies the stored ownership claim,
preserves foreign replacements, and syncs the directory before pruning
metadata. An unlink failure leaves a retryable intent. Replay also handles
files already absent. Deletion frees the file's accounted bytes and prunes
the expired archive part. An incident survives while any part, spool entry
or preview intent references it, including a terminal preview intent.
Terminal outcomes and notices retain their identifiers independently of
the media row. Producer failure notices are acknowledged by incident and
destination, and job notices are acknowledged by job and route.

Cleanup makes expired capacity available for future grants. Production
composition will re-evaluate active detection when headroom returns. Live
storage verification remains part of target acceptance.

## Offline detection

`Detector` accepts tightly packed 8-bit grayscale frames of a fixed shape and
elapsed timestamps from a caller-owned monotonic clock. The frame limit is
307,200 pixels. The background, stability reference and preceding sample buffer
are allocated once and use six bytes per pixel together. Configuration and
sample errors are typed. Rejected samples leave detector state intact.

The first frame seeds the background. `min_changed_pixels` counts all pixels
whose absolute grayscale difference meets `pixel_threshold` and that have
an orthogonal neighbor meeting that threshold. Separate groups add to the
total. Isolated pixels are excluded. At 5 Hz, confirmation over 200 ms takes
two consecutive significant samples, and 400 ms takes three. The background
adapts with a configurable time constant while idle below the area threshold
and stays fixed during confirmation and activity.

During activity, significant change against either the reference or preceding
sample restarts stabilization. Sustained stability reseeds the background and
emits a stabilization signal. The standalone detector API returns activity,
transition and the filtered count against the prior background. Long gaps
restart timing evidence while carrying activity and give no credit toward
background adaptation.

The coordinator requires a current-generation grayscale sample before arming.
A separate [video qualification window](product/REQUIREMENTS.md#configuration-interpretations)
gates fresh motion at startup and after camera reopen. This filters camera
transients but can miss brief motion. Acquisition timeout, readiness, manual
capture, pre-roll, active-event continuation and the recording timeline are
independent of qualification. Target calibration remains pending.
[Detection requirements](product/TECHNICAL_SPECIFICATION.md#42-significant-visual-change-detection)

## Capture handoff

A `camera::Capture` starts a supervised session. V4L2 acquires the configured
input mode, normally H.264 at 1920 × 1080 and 30 fps. The decoded stream feeds
the H.264 encoder at its configured cadence, normally 30 fps, and an independent
grayscale sampler, normally 5 fps, during detection. Both modes require
timestamped ingress and verified closed video before reporting ready.
Surveillance also requires grayscale output. Real V4L2 H.264 uses VA-API
decode when VA-API encoding and a render node are selected. Encoder frames
stay on hardware surfaces. The detector branch
selects frames by timestamp before scaling in VA-API and downloads only the
detector-sized samples for grayscale conversion.

A verified VA-API decode setup rejection uses the next bounded reopen with
CPU decode and the same VA-API encoder. Subsequent reopens in the session
retain CPU decode. V4L2 MJPEG uses CPU decode. Auto selects software with
no configured render node and falls back to software on a verified VA-API
device initialization or encoder failure. Explicit modes keep their selected
encoder. Source and timestamp faults take precedence over decode rejection.
For video-only capture, a decode rejection starts a diagnostic drain of up to
100 ms before the existing reopen. This leaves time for a higher-priority
diagnostic and keeps the manual startup budget fixed.
Decode rejection uses the existing process-loss event, and
`CaptureSession::effective_video_path` exposes the verified decode and
encode path once the current camera generation is running.
Native copy remains unqualified for timestamps, framing and closed cuts.
[Device evidence](NAS_DISCOVERY.md#va-api-decode-qualification)

Before grayscale sampling or frame-rate conversion, a 90 kHz V4L2 timing gate
discards zero, missing and implausible absolute timestamps during bounded
startup. The gate checks every frame against the source clock and session
origin. After the first plausible timestamp, it accepts strictly increasing
timestamps with forward gaps up to three input frame periods, rounded up to
whole ticks. It sends the first rejected frame to a diagnostic sink and
discards subsequent frames in that attempt. Capture runs the device-free
`-drop_changed 1 -version` probe within the startup deadline. If it succeeds,
capture passes `-drop_changed 1` before the camera input so FFmpeg drops changed
frames at the graph input. On probe rejection, capture uses
`-reinit_filter 0 -flags +drop_changed` to drop changed frames in the decoder
with filter reinitialization disabled. Both paths preserve the timing anchor
and reset latch until reopen. Rust verifies accepted timestamps against the
monotonic session clock, checks decoded frames against the configured
dimensions and updates ingress progress only on accepted frame records.
Public capture events keep losses, timestamp companions and standalone
rejections separate. The bounded private camera notice queue filters marked
companions and retains standalone rejections. The coordinator applies the
[camera interruption notice policy](product/REQUIREMENTS.md#approved-camera-interruption-notices)
to that ordered stream. Failure classes leave cause and gap duration unspecified.
[Device evidence](NAS_DISCOVERY.md#capture-component-probe-and-timing-correction)

The GOP limit is the configured segment duration multiplied by output fps.
Capture verifies frame cadence, in-band parameter sets and closed IDRs before
delivering independently decodable, video-only H.264 MPEG-TS fragments. The
closing cut must pass those checks before publication. A missing safe cut or
a resource limit drops the affected span. The next valid fragment begins
with fresh program tables and its own closed IDR.

A separate ALSA worker encodes mono AAC-LC and delivers individual ADTS access
units. The workers project source timestamps onto one host monotonic epoch.
Camera samples carry video timestamps and respect the detector's minimum
spacing across reopens. Audio uses bounded soft resampling and retains late
starts. Optional gain adjusts shared PCM once before AAC encoding. The handoff
includes each source generation, presentation and decode times, playable span
and codec parameters. Recording uses timestamps and AAC priming and padding
metadata when remuxing the streams.

Status and coalesced events expose source loss, timeouts, degradation,
fallback, recovery and retry exhaustion. Each outage allows three deadline-
bounded reopens after 100, 200 and 400 ms. Video deadlines account for frame
cadence and bounded filter lookahead. A separate deadline measures verified
closed boundaries independently of queue and scratch pressure. Camera
exhaustion ends acquisition. Audio exhaustion leaves the video timeline
running. A consumer reads only the most recent unread grayscale sample.

Production capture reserves an existing service-owned `0700` tmpfs directory
exclusively for the session. It uses anonymous files on that mount for ordinary
capture and independent kernel memory files for [manual loans](#manual-capture).
Provision the mount on a
size-bounded noexec tmpfs with swapping disabled for zero idle HDD video writes.
Capture charges page-rounded use while units are open, queued or leased.
The video queue uses the configured segment count. The audio queue uses that many segments'
worth of AAC access units, rounded up per segment. Capture drops new units
at the size, queue or scratch limit and continues draining its pipes.
Leases mediate bounded reads and expose no file descriptors. Scratch reads run
outside the capture state lock and keep their charge until they exit. A read
that finishes after revocation returns a revoked error. Standalone stop revokes
leases immediately, reaps source workers and releases scratch before the
capture owner allows another session. Exhausted startup applies the same
cleanup after both source workers release their resources. The synthetic entry point uses
anonymous kernel tmpfs files under the same budgets. Scratch charges use
an atomic reservation shared by the audio and video workers.
[Workstation gate](TESTING.md#synthetic-media-gate)

## Recording monitor

`RecordingMonitor` owns one capture session. A poll consumes the latest gray
sample and reports activation or stabilization at that sample's media
timestamp alongside session-scoped capture notices. Stabilization is the
sole quiet window. Camera loss and retry exhaustion come from capture.
The staging fixtures route these signals through the same lifecycle
transitions used by the coordinator.

The monitor orders closed-IDR TS and AAC ADTS leases by presentation time on
the capture clock, retaining decode time and codec metadata. Each track
advances through its playable output or a bounded wait. The video wait
accounts for accepted input age, the closing IDR deadline, and filter and PES
lookahead. Audio has a two-GOP wait. The monitor settles through the earlier
track boundary, or the video boundary when audio is disabled. A playable unit
ending in the settled prefix is reported and dropped on late arrival. A unit
crossing the boundary remains whole for decoding and adds coverage only after
the boundary already settled on arrival. Coverage queries distinguish
missing intervals in the settled prefix from the tail still eligible to arrive.
Coalesced capture notices retain the time of the latest occurrence. Missing
ranges come from media timestamps.

The requested pre-roll window ends at the trigger and is bounded by the
configured elapsed time. The working history also allows the longer track
wait and one GOP for the consumer to collect settled units. Whole units that
cross the oldest boundary remain available. History holds
page-rounded tmpfs leases up to the configured pre-roll byte budget, or one
segment's byte budget for handoff when pre-roll is disabled. Byte pressure
evicts the oldest presentation timestamps first while protecting the last
video fragment from audio pressure. Age eviction, byte eviction and capture
revocation report the affected unit metadata. A revoked lease disappears
from coverage and byte queries immediately. Idle monitoring writes no
archive files. The caller must consume selected leases before eviction or
capture release.

## Incident staging

The caller assigns durable incident and part IDs and hands the recorder one
exclusive pending-part reservation. It supplies an existing operator-owned
event directory on the archive volume, single-component staging and
publication names, and separate staging and publication byte allowances.
The writer creates a private staging directory exclusively and refuses
existing destinations, traversal names and symlinked event directories.
The caller owns volume placement, concurrent reservations and filesystem
overhead.

The caller starts staging with the original detector trigger, including
after a deferred admission, and collects through a nondecreasing selected
media timestamp. The monitor offers retained closed units in presentation
order through the settled portion of that window. The writer copies each
lease in chunks of at most 64 KiB. One worker per reservation holds a
bounded number of waiting leases in the existing capture scratch budget.
The separate fragment count and staging byte limits include the active part
and bound duplicate tracking and journal growth. A full handoff or
reservation stops new submissions for that part and leaves capture polling
free to continue.

The staging directory contains a versioned journal and an append-only media
file. Each intent records its byte range, source generation, decode and
presentation timing, codec parameters and credited coverage. The writer
syncs the intent before copying bytes and syncs the complete bytes before
committing the journal record. Initial directory entries are synced before
writing fragments. Unmatched intents and partial records grant no coverage.
For normal finalization the caller keeps the stabilization endpoint fixed
and polls and collects until the endpoint settles or staging stops accepting
units. Interruption can seal the available prefix without waiting for more
capture. Sealing drains accepted work, releases the writer's leases and
durably records the endpoint and any staging failure. If a journal commit
write or sync has an uncertain outcome, the part stays unsealed for recovery.
Per-track committed coverage against the selected window exposes missing media,
including capture eviction, revocation and recorder-copy drops. Whole fragments
can straddle selection boundaries. The durable seal and the journal destination
make a stopped part pending for publication.

## Original publication

The caller retains exclusive reservations and queues sealed parts with
`OriginalPublisher`. On restart, the caller supplies the same reservations
to recovery before enqueueing interrupted parts. Replay accepts matching
commits with complete byte ranges. An unmatched intent identifies the first
interrupted range, and an unsealed recording carries an unknown end beyond
its known window. An interrupted initialization with no committed media
can resolve to a terminal outcome with an empty known window. The recovery
intent persists the window and cap under the same stable incident and
part IDs. Queue saturation leaves work discoverable through the caller's
durable reservation list. One worker handles publication and
acknowledgement outside the capture loop.

The original writer copies staged H.264 and AAC into fragmented MP4.
Video cadence and safe cuts come from the verified closed GOP metadata and
the timestamps of its PES access units. AAC timestamps map to the capture
sample clock. MP4 uses an initial edit for a leading track offset and
fragment decode times for gaps. The writer emits complete playable AAC
access units so decoders that output all coded samples stay within the
timeline. It omits priming, padded units and units that straddle the
selected end. A padded or clipped boundary can leave less than one access
unit of additional missing audio. The report includes those intervals,
other per-track gaps and video-only degradation when audio was expected
and no AAC was usable.

A whole decode unit can start before the requested pre-roll boundary. The
cap counts from the earliest included media through the later playable
stream tail. A normal stop can trim a GOP to complete frames. A cap cut
uses the latest verified GOP end that fits and constrains the AAC tail to
complete packets within the remaining sample ticks. The writer can fall
back to an earlier GOP when the output byte allowance or the measured span
requires it. If no playable prefix fits, it persists a terminal outcome.
The worker bounds media buffers, output bytes, probe output and job time.
The probe budget grows with the temporary file size and stays within the
overall job deadline. The worker kills and reaps a timed-out FFprobe.

Replay budgets the intent and outcome records against unused staging bytes
first and charges any remainder to the output reservation. The staging
writer retains its original journal and seal allowance. A retry syncs the
staging directory before reporting an existing terminal outcome.

The worker syncs a destination-local temporary and checks each track's
codec and presentation timestamps with FFprobe. It reads exact sample
durations from MP4 fragment tables, skipping media payloads during that
pass. The combined timing check handles fractional frame cadences and
enforces the cap in track ticks. The worker persists the file identity,
validated endpoint and cut, then renames the file into the event
directory. It syncs the affected directories before reporting readiness.
A retry checks the recorded selection against replayed staging and syncs
the outcome before installing a validated temporary.
The caller commits its own metadata and delivery obligations, releases
any staging references, and acknowledges the outcome. The worker detaches
the staging directory durably before reclaiming it. Cleanup can resume
after a restart. Detached directories use a namespace outside the
reservation name alphabet, so older reservations keep their original
names. The descriptor preview engine uses the same checked owner. One spool
grant covers staged inputs, output and transient work through synced cleanup and
settlement before ready offers. Archive publication frees the writer slot. Preview
pins keep staging charged until checked custody or durable disposition.
The live worker assembles a verified spool pair, credits funded successor allowance
and converts its producer grant once.

The recorder cuts at verified closed GOPs, assigns whole AAC packets and caps the full A/V span.
A preview window stays with its incident through rollover. Disjoint windows share one history byte cap.
Successors resume at committed floors. Preview custody survives a superseded start so quiet tails can finish after the fixed stop.
Quiet tails close on their capture clock after disarm, camera loss during reopen or cancelled writer intake.
Original sealing precedes missing-link recovery. Cancellable verification rechecks prefix paths under the SQLite write lock.
Publication resumes service writers after startup, frees writer slots and retains prefix charges through disposition.
Pair descriptors close before unlink, sync and charge release. Shutdown retries pending stops and closures within bounds.
Checked admission declares a five-second preview that can become ready while its original is still open.
[Publication coverage](TESTING.md#synthetic-media-gate) ·
[Owned preview fixtures and source receipts](TESTING.md#bounded-startup-replay)

## Hosted Telegram transport

One shared `Arc<BotClient>` serves lookup, polling and both delivery lanes
over the fixed Telegram HTTPS origin with rustls and the startup token.
The clients disable redirects, proxies, retries and idle pooling. Typed
errors redact URLs, identifiers and message and media contents.
`bytes` supplies upload chunks. `http-body` provides streaming body frames
and exact size hints for the HTTP stack. Tokio supplies a single-thread
runtime, bounded channels, timers and Unix pipe I/O for cancellable exchanges.
The `http` dependency is scoped to fake responses in tests.

Long polling takes a nonnegative offset, a wait up to 50 seconds and a
limit of 1–100 updates. The HTTP deadline adds five seconds. A batch over
1 MiB can be retried at the same offset with a smaller limit.
[Bot API getUpdates](https://core.telegram.org/bots/api#getupdates)

`getChat` checks the live allowlist published by `MediaStorage` after
commit. An exact positive, representable private result within five seconds
and 1 MiB yields a client-scoped `PrivateChatProof`. The library's
`DeliveryVerifier` starts with all routes ineligible and owns one revocable
`VerifiedDeliveryScope` per verified route. One worker starts at most one
lookup per second over the 64-route policy. The timer refreshes at seven
minutes and expires proof at 15 minutes. Unchanged proof renews in place.
[Bot API getChat](https://core.telegram.org/bots/api#getchat)

Manual JPEG and MP4 uploads share the automatic video's cancellable reader,
one-slot multipart producer and exact byte accounting. Cancellation joins
the reader before return. Photos have a 10,000,000-byte limit and video uses
the configured ceiling below 50,000,000 bytes.
[Bot API sendPhoto](https://core.telegram.org/bots/api#sendphoto) ·
[Bot API sendVideo](https://core.telegram.org/bots/api#sendvideo)

A confirmed send returns the chat ID and a positive message ID. Lost or
unusable receipts are ambiguous. Typed 429 delays can outlast the verifier's
five-minute retry cap. Rejected or unusable lookups revoke proof and recheck
in five minutes. A current, explicit bot-blocked 403 fences the generation
and blocks the route until a fresh service instance.
[Bot API response parameters](https://core.telegram.org/bots/api#responseparameters) ·
[Offline fixtures](TESTING.md#expiring-hosted-route-verification)

### Telegram control input

`adapters::telegram::control` maps eight slash commands and buttons to typed actions.
Slash commands require a full leading entity and any suffix must match the trusted
username. Callbacks take the chat from the accessible message. Both bind sender and
private chat to exact-pair policy. Arm, disarm and status use typed tickets.
Events lists history. Snapshot and clip request capture. Start opens the keyboard and help lists commands.

`PollSession` waits up to five seconds per poll, with a ten-second HTTP deadline.
Skip, permanent refusal or acceptance advances the cursor. Backpressure retains the
item. Pre-dispatch interruption retries at the same offset with capped backoff. Rate
limits use the full delay. Oversize reduces batch size and stops polling at limit one.
Invalid or terminal responses stop polling. Higher offsets confirm earlier IDs.
Restart can replay unconfirmed updates. Hosted lanes release the binding before HTTP.
Bounded concurrent typing targets four-second renewals per chat until answer, cancellation,
revocation or shutdown. Queued manual typing follows the capture’s retention.

Advisory menu setup runs alongside polling. `getChat` verifies each positive control
chat's exact ID and private type before chat-scoped `setMyCommands`. Each request has five
seconds and a rate limit ends the pass. Shutdown joins it. Delivery proofs stay separate.

Dispatch reserves one of 32 requester slots. Busy ingress frees the slot and
retains the offset. Legacy disconnected ingress consumes the update as a refusal.
Outbound handoff scans ready tickets independently so a pending clip cannot delay a
ready status reply. History holds its slot through the last page, splitting up to 100
rows into complete HTML pages within 4,096 bytes, including markup.

The coordinator authorizes queued commands before execution. An intent write already underway
settles normally and dispatches its lifecycle effect on success. The adapter verifies routed results
and rechecks authorization at each handoff. Escaped HTML replies, capture attachments, retries and
errors retain the originating chat and message IDs. The [Bot API reply target](https://core.telegram.org/bots/api#replyparameters)
must match the authorized destination. Same-chat fallback allows delivery if the original is gone.
Automatic notices and media omit reply targets. Accepted callbacks queue their ID and requester pair
separately. A full (32 entries) or disconnected queue drops the acknowledgement and increments the
session's drop counter. Handoff discards acknowledgements for revoked requesters.

Notices and delivery outcomes use Telegram HTML. Committed policy governs notice
destinations and automatic media `Begin` and `Report`. Verified routes filter handoff.
Health notices coalesce and rotate. The same scope must remain live through
dispatch and settlement. Expiry or revocation cancels stalled HTTP. Unstarted
sends return for fresh selection. Possible acceptance ends the handoff.

`Adapter::with_manual_delivery` adds one worker with one waiting slot. Busy
handoff replies before taking custody. The worker uses the original pair and
typed handle for `BeginDelivery` and `Report`, including for manual-only chats.
Successful captures send one photo or video with an HTML caption that notes degraded audio when applicable.
HTML captions include markup in a 1,024-byte budget. Error replies recheck the same requester pair.
Owned sessions cancel lookups on route removal or delivery stop. Shutdown settles receipts before scope revocation. [Hosted fixtures](TESTING.md#hosted-manual-delivery)

## Hosted video preparation

Hosted preparation verifies H.264 MP4 with optional AAC below both upload ceilings. Archive splits preserve
originals, decodability and A/V coverage. Previews and manual clips fit one payload. Keyframe copy precedes
bounded encoding with fresh AAC priming at cuts and silence across gaps. Video timestamps increase and
interior durations are positive. A missing tail requires a leading empty edit. For missing or shortened tails,
a positive raw packet with edits disabled must match the final timestamp and stream endpoint within 2 μs.

Storage matches the publication claim, generation, closure and length, hashes the leased descriptor,
and rechecks the publication and file version under the SQLite write lock, including on retry and restart.
Recorder archive expiry bars a charge or missing-source outcome. Confirmed loss settles before workspace admission.
Eligible ordinary MP4, including legacy recorder originals, uploads unchanged without a workspace.
Borrowed recorder payloads check the file version before dispatch and around reads. Generic sources
and all payloads require ordinary MP4 with local references. Verified recorder fragments require bounded
checks of ISO6 initialization, track and fragment defaults, empty maps, local references, sequence,
offsets, sample flags, counts and sizes, and exact media data coverage. FFmpeg and FFprobe use descriptors.
A locked workspace holds one unnamed `O_TMPFILE` candidate with a file-size limit through muxer close.
Cancellation and expiry join active reads and children before cleanup.

Before replay the store protects preview and archive transfer slots. Fresh admission adds the rounded live
assembly pair to producer and transfer budgets. Reopen restores saved charges even below that floor.
Spool usage counts each charge once. Verified placement credits headroom and live pairs can reclaim
competing handoff funding while preserving the saved allowance.

Provisional work occupies its lane while reserving outside the storage mutex. Local refusal defers without
an attempt. The worker rechecks identity, route, deadline and cancellation before materialization or charge.
Direct delivery matches span, length, digest and last-part flag to any sealed manifest. One reservation covers
description, exact regeneration, sending, cleanup and settlement, including busy retries within the shutdown window.
[Local transfer tests](TESTING.md#hosted-video-preparation)

## Replaceable interfaces

The checked runtime is transport-neutral. The Telegram adapter owns hosted composition and Bot API calls.
It verifies both identifiers before supplying an actor and route to the core. Control,
event history, manual capture, media opens and requester deliveries use the
same fail-closed exact-pair policy. Replies go to the ticket for the originating requester.
Recent events return up to 100 SQLite incidents with UTC trigger timestamps.
The publication port supplies preview availability and finalized recording
availability and total duration. Incident metadata remains visible to
authorized requesters when the media is missing.

The coordinator rechecks requester authorization after asynchronous SQLite
and publication work and at media opening and handoff. An opaque handle
expires after 60 seconds and is scoped to the service instance, recipient
and published revision. The publication port opens a read-only stream for the
exact current revision. An unavailable or replaced revision cannot be served
through that handle. When a preview reaches terminal delivery, its deletion
intent closes new opens. Any live playback reader keeps the file's existing
spool charge until the last reader closes and cleanup settles.

An adapter separately verifies a configured automatic destination before
taking event notices, starting a media handoff or reporting a receipt.
Automatic authorization confers no control rights. An event notice includes
the incident ID, trigger timestamp, which output became ready or finalized,
and the publication availability observed for each output.

A delivery handoff issues an attempt ID for the authorized requester pair or
automatic destination. The service tracks up to 16 concurrent event attempts
and allows one active attempt per recipient, event and media kind. Receipt
eligibility ends at the configured delivery attempt timeout or when a matching
receipt settles that attempt. Transport owns the transfer and any durable
retry policy. Delivered, retryable, terminal and ambiguous outcomes are
reported through the delivery reply independently of recording and acquisition.
The core lifecycle, storage and recording can run with a fake interface.

Manual handles are scoped to a service instance and the verified requester
pair. The coordinator rechecks that pair at completion, open, send and retry.
A send issues a revocable reader and an attempt ID that is specific to the
request and that send. Adapters must abort a transfer when its reader is
cancelled, including during stalled outbound I/O. A trusted adapter can
report loss of verification for an exact requester pair. Revocation applies
for the service lifetime, invalidates the reader immediately and wakes the
coordinator to cancel capture or reclaim output. Only a receipt for the
current attempt from that same pair can settle it.

## Decisions requiring evidence

Use [NAS discovery](NAS_DISCOVERY.md) to record capabilities and conflicts before
implementation. Short isolated probes established feasible VA-API encoding and
ALSA capture. Official minimal Ubuntu 26.04 is preferred where verified.
The reviewed FFmpeg correction passed isolated capture on Ubuntu 26.04 and
24.04. The VA-API decode component passed short and sustained Bookworm
probes. The accepted media assembly passed physical capture and decode on
Ubuntu 26.04 with FFmpeg 8 and used the explicit input option directly.
The supervisor also qualified the synthetic recording and transfer fixtures
at that revision. Stable device selection, long-run synchronization and
full-service acceptance remain pending.
[Physical qualification](NAS_DISCOVERY.md#va-api-decode-qualification) ·
[Component measurements](MEASUREMENTS.md#ubuntu-2604-media-assembly) ·
[Component evidence](TESTING.md#component-evidence)

| Decision | Evidence needed |
| --- | --- |
| Camera and microphone selection | Stable device identities, stream modes, supported audio rates and available permission model |
| Video path | Viable native compression and container compatibility, then measured hardware H.264 and software alternatives where needed |
| Correlation and recovery | A/V timebase and drift behavior, bounded keyframe interval, playable rollover at the media-time cap and recovery after interruption |
| Libraries and processes | Required features, supported upstream behavior and impact on the full container |
| Storage and state | Confirmed HDD/SSD mounts, ownership and isolation, durable queue, retention coordination and cleanup/recovery policy |
| Telegram delivery | Hosted end-to-end verification, receipt reconciliation and playable segment delivery on the deployed target |
| Deployable defaults | Validated resolution, capture cadence, detector calibration interval, camera and microphone fallback, and [resource measurements](MEASUREMENTS.md) |

Update this page as decisions are verified, retaining the rationale and links to
evidence. Operational acceptance follows [testing](TESTING.md).
