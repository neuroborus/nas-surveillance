# Testing and Acceptance

## Local gates

Run the repository check after changing skills, repository structure,
documentation or its tooling.

```bash
just check-repo
python3 tools/check_repository.py
```

Both routes use Python 3.9+ and Git to check Markdown limits and routes,
skill metadata, canonical symlinks, ignore rules and the Runner template.
Review external URLs and complex Markdown or YAML manually. Run the
general skill validator when available and consult the [navigation conventions](CONVENTIONS.md#documentation-and-working-data).

The checker combines HEAD and working-tree paths without the index, prunes
ignored directories and Git metadata, and treats symlinks as leaves. It
includes committed paths under ignored directories, permits unborn HEAD and
rejects broken refs.

During independent review of inventory changes, run this regression from
the repository root with the usual index environment. `AGENTS.md` provides
an existing file that Git cannot read as an index.

```bash
normal_status=0
normal=$(python3 tools/check_repository.py 2>&1) || normal_status=$?
alternate_status=0
alternate=$(GIT_INDEX_FILE="$PWD/AGENTS.md" python3 tools/check_repository.py 2>&1) ||
    alternate_status=$?
test "$normal_status" -eq "$alternate_status" && test "$normal" = "$alternate"
```

Confirm HEAD and index metadata are unchanged across both runs.
`git rev-parse --git-path index` locates the usual index in the current checkout.

For Rust or dependency changes, `just check-rust` uses the Rust toolchain,
pkg-config and SQLite 3.37+ development files (`libsqlite3-dev` on Debian).

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps
cargo test --locked --workspace
```

With cached locked dependencies, `CARGO_NET_OFFLINE=true just check` runs
both repository and Rust gates.

### Synthetic media gate

Run `CARGO_NET_OFFLINE=true just check-media` at Runner FINALIZE for capture,
recording and video preparation changes. It requires FFmpeg, FFprobe and a C
compiler for the test-only write checkpoint hook. FFmpeg needs synthetic lavfi
video and audio, `-readrate_initial_burst`, libx264 and native AAC, H.264 and AAC
decoding, MPEG-TS and ADTS, seekable `fd` and `subfile`, and raw grayscale and
PCM output. The preview workspace needs `O_TMPFILE`. The workspace gate ignores media cases.

The service group covers playable rollover and runs `checked_runtime_records_and_revalidates_the_alternate_adapter`.
The `adapters::telegram::tests::automatic_delivery::` group covers prepared-v9, canonical, mixed and shared-workspace
cases, including retry and durable settlement. Hosted manual cases run serially.
Final integrated media compares decoded tone levels for omitted, zero and −6 dB gain.
The verifier uses typed PCM chunks for Rust 1.100.1. Generated absolute timestamps drive the production V4L2 gate without
devices. The cases cover startup rejection of zero, missing and implausible
timestamps, jitter and dropped-frame gaps, the three-period cap at 30 and
1 fps, and reset latching before both media branches. A capture fixture checks video and grayscale timing against AAC
at startup and after reopen, then checks interruption and release after a
stall, including revocation of held leases. A generated H.264 format switch
exercises the installed FFmpeg frame-change policy and checks that the graph
stays latched after a reset.
The regular workspace tests also cover the unanchored deadline, reset record
parsing and the exact modern and legacy input arguments using offline probes.

Offline VA-API decode fixtures cover input and encoder selection, FFmpeg
argument order, the shared timing gate, detector sampling before hardware
scaling and download, and the unchanged output PTS and GOP policy. A child
process reports decode rejection with either a partial grayscale frame or a
frame without a timestamp. The supervisor fixture checks the next reopen
and subsequent retries for CPU decode with the same VA-API encoder. The
fixtures cover source-fault and timestamp-reset precedence, bounded
diagnostic collection with a live child, retry exhaustion and
generation-scoped path reporting. The video-only fixture covers an open-pipe
decode rejection and verifies that a source fault or timestamp reset observed
during the short diagnostic drain still wins.

The serial transfer and hosted tests require FFmpeg and FFprobe 6.1 or later with the `fd` protocol,
libx264, AAC, an `O_TMPFILE` workspace and `sha256sum` for original-byte comparisons.
The media suite drives the public synthetic capture session, probes the exact
leased streams and decodes each tested video fragment independently. It
compares frame cadence and closed keyframe spacing with the fragment duration
limit, feeds grayscale samples into the detector and compares decoded flash
and tone markers across cuts and audio recovery. It also exercises encoder
selection and fallback, source loss with VA-API selected, missing and falsely
flagged cuts, boundary timeouts with incoming frames, and 1 fps capture with
the shortest configured timeout. Cleanup cases cover retry exhaustion,
restart with a failed session still held, and lease revocation under queue
and scratch pressure. Synthetic VA-API failures exercise the supervisor
without opening a render node. Target-device qualification uses the separate
NAS pilot.

Focused FFmpeg and FFprobe 6.1.1 runs decoded three independent 13 fps fragments
with two-second GOPs and mono 32 kHz AAC across microphone reopen. Four marker
pairs stayed within 140 ms, with under 100 ms change in offset. Pressure tests
confirmed bounded staging, lease revocation and scratch reuse. Supervisor cases
covered explicit encoder failure, automatic fallback, camera recovery and three
attempts per source. Runner FINALIZE owns the full gate.

The final integrated media gate captures synthetic 1080p30, decodes the
published original, and verifies its 30 fps packet timing. A focused FFmpeg
and FFprobe 6.1.1 run decoded a 13 fps closed-IDR TS fragment and 1,024 AAC samples.
The tests observed activation, time eviction, source loss and a settled audio
gap over retained video. At 1 fps, a focused test retained three adjacent
one-second GOPs and decoded the first independently. A 32 KiB idle case
retained readable video, reported the evicted audio interval, and found
the archive directory empty. It also checked that coverage and byte
queries reflected lease revocation immediately on stop, before polling
for loss reports. The media cases are included in `check-media`.
[Recording monitor](ARCHITECTURE.md#recording-monitor)

Focused staging cases drove the start and stop effects with generated
capture. The caller rejected the first reservation, then admitted another
start during uninterrupted detector activity. After camera exhaustion and
confirmed release, FFmpeg and FFprobe 6.1.1 decoded and probed files from the
staged pre-roll and live video, and decoded an AAC unit to 1,024 samples.
The selected window retained the missing video tail. A limited reservation
kept its first committed GOP, reported the dropped interval, and continued
receiving detector samples. These cases use the existing recorder media
recipe. [Incident staging](ARCHITECTURE.md#incident-staging)

Focused original-publication cases with FFmpeg and FFprobe 6.1.1 decoded
the MP4 at a normal stabilization stop and after camera loss. The normal-stop
fixture now uses two flashes and checks that one original contains pre-roll,
continuous footage across the brief quiet interval and the complete-frame
tail after the second flash. A four-second cap case decodes 60 frames from
closed GOPs and checks the excluded later interval. A second cap case
extends the last video sample by one track tick while preserving the movie
header and packet timestamps. The verified tail forces an earlier GOP.
A focused A/V case with FFmpeg and FFprobe 6.1.1 compared decoded frame
timestamps and untrimmed PCM against a delayed audio start, a finite first
run, a source reopen and generated tone onsets. It checked the reported gap
and verified that both decoded stream tails fit the selected timeline.
The 13 fps video ends with a 6,924-tick sample, one tick longer than
FFprobe 6.1.1 reports for that packet.
Priming and partly playable AAC units were excluded at packet boundaries.
The saturation test pauses the staging writer after its first video commit and
fills the handoff as capture advances. It checks the missing video tail and decodes
the committed prefix. Capture, retriggering and disarm proceed with the probe open.

A subprocess test terminates the real writer during a fragment write and
terminates the publication worker again during MP4 output. Replay recovers
the one committed GOP under the same media ID, reports the uncommitted
interval and unknown end, and decodes 15 frames. It retries at the validated
temporary, rejects a mismatched cut and resumes cleanup after detachment.
[Original publication](ARCHITECTURE.md#original-publication)

Range fixtures check held unnamed journals, checkpoint bounds, crop alignment and
AAC ownership. Materialization checks exact saved pair bytes, grant reuse and one charge.

The supervisor ran all 11 synthetic recording tests from the reviewed
publication component `c2e4bae` in the official Ubuntu 26.04 container with
FFmpeg 8.0.1 and FFprobe. All passed in 52.14 seconds. The read-only,
network-disabled, non-root test container used a dedicated executable test
tmpfs for the generated FFprobe shims. Production scratch remains noexec.
This receipt covers the recording component.

## Behavioral coverage

Use [test-authoring](../.agents/skills/test-authoring/SKILL.md),
[reviewed requirements](product/REQUIREMENTS.md) and the
[supplied testing requirements](product/TECHNICAL_SPECIFICATION.md#10-testing).

Configuration tests cover the example and default-deny actor/route policy,
malformed and unknown TOML, invalid media and resource bounds, and redacted
token and secret-file handling. They use synthetic identifiers and tokens.

Storage preflight fixtures exercise shared-volume siblings, missing and
wrong-type directories, intermediate and final symlinks, and replacement
between inspection and startup handoff. Synthetic device/inode chains cover
duplicate role identities and visible bind-mounted ancestor overlap.
Database fixtures cover absence, a valid regular entry, symlinks, a directory
and a hard-link alias. Failure cases compare the fixture entries and file
bytes before and after rejection, including both names of the hard-linked
database, and detect any new sidecars. The non-root fixtures exercise a
searchable parent that the worker cannot list, a database the worker can read
but cannot write, and an access recheck on a reopened directory with the same
identity.
[Startup preflight contract](ARCHITECTURE.md#read-only-storage-preflight)

The offline lifecycle tests drive the library through typed commands and fake
storage and media adapters. They exercise fail-closed authorization, adapter
availability, restored intent, delayed and failed intent writes, busy and
duplicate requests, and partial acquisition cleanup. They also cover recording
transitions, late completions scoped to their original operations, and teardown
after finalization or release failure. Focused offline tests for the accepted
lifecycle component covered source loss during initialization, idle monitoring
and recording, including in-progress finalization. They verified that recovery
waits for confirmed release, the retry schedule stops after three attempts,
and disarm and shutdown invalidate pending timers. Replacement sessions ignore
stale reports. Rearm waits for release during source-loss teardown, and
shutdown waits for recording finalization and confirmed release.

Offline service tests use a fake transport, synthetic grayscale frames from
a fake source, fake recorder and publication ports, and real SQLite. Cases
cover exact-pair authorization, requester-bound replies, current-generation
detector seeding, calibration deadlines, degraded audio, and camera loss.
Offline bot rendering covers clean start, standalone timestamp rejection,
and paired timestamp losses split across polls or coalesced with separate
rejections. Prior NAS exports showed video timestamp gaps of 1.867, 1.867 and 2.067 s. The physical cause remains unknown.
Recording cases cover ingress, sealing, disarm/rearm, release and publication retries.

Full ingress, reply and recorder handoff tests observed busy admission, coalesced pressure
notices and timely cancellation and terminal reports. A stalled arm write left status and
shutdown responsive. Its successful commit during shutdown restored armed intent on
restart with zero acquisitions in the shutting-down instance. A queued open received after
the shutdown signal skipped source startup. A rejected SQLite transaction left the desired
state disarmed and allowed a later authorized arm to succeed. Additional cases exercised
status and shutdown signaling during a stalled scratch read, lossless startup audio
handoff, failure-recovery-failure notice order and immediate sealing after an active
staging-capacity fault. Write health stayed failed through camera reacquisition, recorder
restart, a repeated write failure and buffered input. The repeated failure produced a
fresh notice after the first was drained. Recovery arrived after a confirmed write. A
second recording started and sealed during a stalled publication handoff, stayed in the
fake backlog, and reached publication after disarm. A one-hour-tick recorder worker, idle
before each signal, drained 65 leases queued during a blocking start that eats the park token,
in order; without command or media wakes or batch backlog it failed within 3 s and its worker
exited via a test-only interrupt. Rust 1.96.0 development only; NAS performance pending. A focused
capture unit test exercised revocation and scratch accounting during an in-flight read.
Production composition, full-service recording and live delivery require later validation.

Focused quiescence development runs on Rust 1.100.1 passed the cancelled-open, late-session, stale-generation, terminal-loss, recorder-pressure, and late intent settlement cases.
The stalled-read fixture observed lease revocation at the two-second deadline and retained scratch until the read exited. The production opener also returned cancellation without reserving scratch when disarm committed after the source lane admitted its open.

Production-path recorder fixtures hold reservation, writer open, initial journal sync and, inside the shared storage lock, the durable stop. In focused development runs on Rust 1.96.0, distinct leases reached bounded history and progress polling returned while each gate was held, including with a due live-preview window.
Deferred preview settlement then closed that window at its capture-clock deadline and the seal settled once. An interrupted seal queued its preview closure with the stop and then settled while a test held storage. With storage held after the stop completed, due preview maintenance waited on the archive owner while ingress retained distinct leases. Pre-roll retained across an admission longer than the history window survived the first collection. Worker fixtures accepted twice the unchanged ingress queue capacity while admission was blocked, and drained leases after a write failure while the stop was held. With no tick elapsing, a worker advanced on commands, media and owner completion alone. A rejected stop write kept the old writer unsealed while it was retried, and the saved retry cleared its queued fence. With a SQLite write lock also held, disarm, teardown and expiry of the retry window each released a writer that journaled its stop but failed to seal, and replay stayed fenced on the queued stop. A failing fence write and a journal displaced from its claim each kept the writer held until the fence succeeded. During graceful teardown with SQLite still blocked, a failed fence write kept the old writer held and the join pending until the journal fault cleared. A staging writer whose prefix commit failed reported the failure while holding its grant; with its stop rejected and its fence failing, its seal stayed pending until the fence cleared, the part stayed unsealed and restart restored the fence. An ordinary rollover started its successor while a test held storage after the link was ready, and distinct leases reached bounded history. Forced external termination is left to crash recovery. The service flush reported the stop while rejected. A reopen failed on an injected journal read error, the next one restored the fence before any save, and replay was offered only after the flush saved the stop. A discard while successor preparation waited on storage kept ingress live and later returned custody. With storage held, a capacity retry and a discard of a started attempt returned on ingress, and the owner retired the writer afterward.
A preview-backed successor retry requested confirmation before writer setup and reported success only after its writer was ready. Discard or cancellation before confirmation or during initialization returned the successor reservation to replay, and the preview then resumed its tail on that successor. A ready successor superseded before acceptance became the preview's tail without ingress waiting on storage for the parent's stop. NAS performance verification is pending.
Both ignored service fixtures passed individually with FFmpeg 6.1.1. They used
generated video and audio with a controlled detector clock. Each fixture
received a nonempty AAC lease and a video lease before blocking the recorder.
Both source workers reaped while the recorder was still blocked, status reported
stopped tracks, and an admitted video lease stayed readable. Scratch returned
to zero after recorder release. The fixture runs took 1.33 seconds for the
blocked seal and 1.25 seconds for the blocked start, including startup and
shutdown.

Runner FINALIZE passed 254 workspace tests with Rust 1.100.1, alongside
repository validation, formatting, Clippy and Rustdoc. The two ignored
service fixtures also passed together in 1.41 seconds in the Native media
recipe with FFmpeg and FFprobe 6.1.1.

Four focused offline event service tests passed with real SQLite, a fake
publication port and transport, and synthetic media. They cover the 100-row
history bound, metadata for unavailable media, exact-pair denials before
lookup and opening, and handle rejection across requesters, publication
revisions and service instances. They observe preview handoff before
finalization, recorder input while transfer is stalled, and finalized notices
with the trigger timestamp, media availability and total duration. They also
verify independent destination authorization and rejection of wrong-requester,
wrong-destination and superseded receipts. A disarmed shutdown returns
a stopped result to the requester while the publication open is still
blocked.

A focused service regression drives a disarmed snapshot through a simulated
VA-API decode rejection from a child that leaves its pipes open. The same
request completes after CPU fallback within the original startup budget. The
fixture observes one source admission and confirmed release before handoff.

Focused offline manual service tests exercised requester-bound handles and
attempts, current-frame selection from the shared stream, and arm waiting for
confirmed release of the temporary source. They covered missing and mismatched
identities, camera reopen within one surveillance session, and cancellation on
disarm and shutdown. Snapshots completed during a blocked seal and with an
on-time collection report read after its deadline. A synchronous recorder start
that blocks the worker produced one retryable pressure notice and one video drop notice. The snapshot
completed before release, and retained leases reached the recorder once in order.
The integrated media fixture checks the dropped GOP against durable video
coverage and playable output in Worker FINALIZE. Separate pressure tests held
a manual read while recorder input kept arriving and verified independent loan
backing under scratch pressure. Mounted recorder files could not be lent.

The same payload was retried after a confirmed transient failure. The first
receipt could not settle the retry. Delivered, terminal and ambiguous outcomes
released output. Disarm while already disarmed reclaimed retained and
in-flight output. Revoking a verified pair reclaimed a stalled transfer
and cancelled a pending request, and expiry revoked and reclaimed an
in-flight transfer before any receipt arrived. The clip collector preserved
the complete audio window when the microphone reopened before the final
video fragment arrived. It also used a new microphone generation that
covered the whole window after an earlier reopen.

Focused synthetic service cases used the real capture adapter. They decoded
full-resolution snapshots, including a request after a 1 fps frame boundary,
and playable five-second MP4 clips. A disarmed snapshot reported the real
capture session's disabled microphone track with audio configured on.
Decoded flash and tone onsets matched within 140 ms in clips with audio in
both surveillance states. Clips without audio reported degradation in both
states. The recorder continued receiving readable media during armed
snapshots and clips and while a snapshot send awaited its receipt. Hardware
manual capture, live transfer and target resource acceptance remain pending.

The supervisor ran all eight cases in the synthetic capture suite for
reviewed component `f8690d9` with Rust 1.100.1 in the pinned Ubuntu 26.04
image with FFmpeg 8.0.1. All passed in 70.00 seconds. The suite includes
armed capture alongside recording, disarmed video-only snapshots and a
snapshot requested just after a 1 fps frame boundary. The run used synthetic
inputs with no devices, network or credentials. This is component evidence.
The supervisor also ran all eight synthetic cases at the released assembly
revision `4e90e0c7257c052142e438867d5f2e92c328d285` under the same runtime
and isolation in 70.06 seconds. The focused archive assembly rerun passed
all eight with FFmpeg and FFprobe 6.1.1. The ignored manual cases run in the
current `check-media` capture suite at Runner FINALIZE.

The coordinator regressions also cover a capacity rejection without a start
failure, retry at the original detector timestamp when capacity returns, and
sealing a late successful start after stabilization. They verify that
admission waits for a valid current-generation sample after reopen, short
reopens restart motion confirmation, and terminal camera loss takes
precedence over a recording restart after sealing or a failed start. Core lifecycle
regressions cover deferred-admission cleanup on stabilization and camera loss,
release failure, backoff and stale session reports.

The SQLite integration tests use isolated workspace directories. They cover
schema initialization, refusal of unrelated or future databases, rejection
of symlinked state directories even with a trailing slash or dot, intent
acknowledgement and restart, atomic incident and initial-part allocation,
redacted write failures, bounded lock contention on write and commit, and
restored event history with stable archive names. The late-arm regression
checks that a committed arm settles shutdown without acquiring media, then
restores armed intent and requests acquisition after SQLite reopens.

Focused media storage fixtures use isolated workspace directories. They cover
migration from the original schema, foreign names and symlinks, independent
archive and spool grant recovery, source and output ceilings, and release of
all writer handles before retirement or publication. Synthetic available
space exercises per-file block rounding, shared pools with different device
numbers, and allocated files that can still be rewritten. An exact-headroom
fixture fills the source, observes rewrite refusal, then fills the reserved
finalization output in several writes starting inside an allocation block.
It refuses a patch spanning two blocks at that headroom and publishes a
one-block header patch. A per-file sync failure fixture verifies credit loss,
error reporting and retry for the affected grant, plus append and growth for
unrelated grants in the same pool. A one-shot writeback error observed by
unrelated growth still blocks publication after later syncs succeed and the
store reopens. The fixture verifies that retirement releases the staging and
a fresh reservation can publish the same part.
A second fixture locks SQLite after a reopened reservation starts a
writeback check. The lock prevents recording the sync error. The pending
check still blocks publication after unlocking and reopening. Retirement
remains available.
A separate-pool fixture holds the spool lock while writing to the archive.
The shared-producer fixtures stall descriptor work during growth, publication
and retirement and block growth on the pool lock. The accepted standalone
patch reported unrelated automatic dispatch and receipt settlement during
each stall. The descriptor fixture also checked that competing operations against
the same media ID were refused, and that growth kept an older writer's lease.
A competing-growth fixture verified the archive cap again before persisting
the grant, returned the refused pool reservation once, and reused the saved
claims for the same media ID after reopening. Cap and headroom refusal
preserve the original and the prior grant. Capacity recovery permits growth.
Publication fixtures interrupt after durable intent, after installation and
after staging cleanup. On reopen they verify the recorded time, destination
identities and denial of revoked routes.
They also verify a foreign destination name survives restart, its failed
publication remains retryable, and unrelated grants and jobs remain available.
Synthetic identity inputs exercise pool and subvolume boundaries and reopen
a persisted Btrfs claim after a mount device-number change. A replacement
still fails the ownership check. A missing birth time rejects the volume
during open, before storage creates a staging file.
An interrupted spool retirement fixture verifies that replay releases the
reservation and preserves a foreign replacement.

### Validated storage admission

Storage-owned and integration fixtures use disposable workspace directories.
They exercise private creation, populated v3 migration, v9 reopen and schema
refusal, including preservation of committed intent, incident and part
history, and delivery job identity. A subprocess exits with committed WAL
data and live sidecars to exercise SQLite crash recovery on validated reopen.
A second subprocess holds the directory lock while both media openers
attempt admission, leaving an absent database absent and an existing older
database byte-identical with no sidecars. Invalid preflight and admission
preserve both states when a checked role is replaced with a symlink. Other
fixtures cover read-only connection refusal before SQL setup, deferred route
and recovery changes, and recording-credit restoration after prepared handoff.
Escaped writers, leases and write-space connections independently retain
ownership. File transitions retain it through cancellation or successful cleanup.

On the standalone checked-store revision `bbb6c23`, focused offline
development runs under the non-root workspace user with Rust 1.100.1 and
SQLite 3.45.1 passed 92 storage unit tests and 33 storage, delivery and
preflight integration tests. Focused review repairs passed the exact-fit
recording-credit and escaped-owner fixtures on the same toolchain and SQLite
version.

On the v9 assembly based on `bde96c0`, focused offline development runs
under the non-root workspace user with Rust 1.100.1 and SQLite 3.45.1 passed
104 storage unit tests and all 34 integration tests in `storage`,
`storage_delivery` and `storage_preflight`. These exercised older schema
migration, per-route queue holds, invalid preflight, effective read-only
refusal, competing ownership and preparation with route policy, attempts and
accepted publications still pending.

The Native FINALIZE run for the earlier checked-store source passed
repository validation, formatting, Clippy,
Rustdoc and 267 workspace tests. The synthetic media gate passed 37 fixtures
with FFmpeg and FFprobe 6.1.1, covering three V4L2 timing, two source
quiescence, eight capture, 12 recording and 12 transfer cases. The archive
handoff fixture decoded sealed A/V and reopened interrupted video. The
HEAD-relative whitespace check also passed.

The supervising operator tested the exact canonical prepared-store source
`73d4d5940accab0ad953a4590d94ad28ecfa5b9b` in offline Ubuntu 26.04 under a
non-root identity with a read-only container root. Host evidence covers 12
preflight, 16 storage integration and 29 recording-grant cases.

Refusal fixtures compare database and sidecar entries and bytes after role
or database substitution, unsafe ownership or file type, and unsafe or
orphaned sidecars. The non-root fixtures verify effective access after
permission changes to roles, the database and sidecars. A synchronized
directory rename after read-only inspection and before the final handoff
check leaves both directories without a database or sidecars.

The supplied Linux HOST probe observed the same filename behavior on SQLite
3.45.1 and minimal Ubuntu 26.04 SQLite 3.46.1. A literal no-symlink filename
opened with `SQLITE_OPEN_NOFOLLOW`. The spelling
`/proc/self/fd/<dir>/db` with that flag failed with `SQLITE_CANTOPEN` (14),
extended `SQLITE_CANTOPEN_SYMLINK` (1550), and created no file. Removing the
flag let SQLite canonicalize that spelling back to the literal directory.
These are disposable filename observations. HOST characterization of a
concurrent parent replacement across SQLite's own lookup is pending. Use
two disposable directories with distinguishable database contents. Compare
a replacement completed before the final handoff check with one completed
after that check and before SQLite's lookup, and record which entries each
connection and sidecar operation touches.
[SQLite open flags](https://sqlite.org/c3ref/open.html)

### Archive and durable delivery

The pending-claim retirement fixture verifies that the descriptor stays open
after the owner unlocks and that the per-media fence stays live through cleanup.

The accepted standalone patch reported seventeen passing focused recording
grant tests. Its populated v7 migration and reopen preserved armed intent,
legacy file claims, writer ceilings, publication replay and preview-held route
obligations.
Live workspace fixtures cover exact-fit and below-floor admission, reduced-cap
reopen, single charging, placement credit and handoff funding preserved on
refusal under archive contention. Grant fixtures cover shared and separate pool
saturation, concurrent successors and retention before admission. Refusals
preserve unexpired originals and create no incident. Fixtures exercise
claim cancellation, short journal writes, terminal record headroom, checkpoint
sync failure, foreign aliases and unverified files.
Reopen on both sides of grant persistence and publication installation proved
that repeated cleanup released the grant once. Checkpointed prefixes remain
protected, a partial output rewrite invalidates its saved generation, and
verified staging earns exact-fit credit before the writer reopens. A written
transfer earned credit during preparation and after attachment, while new
reservations preserved legacy rewrite headroom. Exact-fit admission stayed
available during a stalled publication before and after restart. A pending
retirement with a persistent unlink failure also retained exact-fit credit
across restart and released its grant once cleanup succeeded. A shorter
rebuild published only its new bytes. Concurrent admission stayed blocked
until descriptors closed after publication or retirement. Abandoning a part
prunes empty history and preserves live preview work.

On the assembled preflight successor with the v8 import, focused offline
development runs with Rust 1.100.1 passed 18 owned-grant, 30 media-storage,
29 scheduler and one competing-growth unit test, plus 11 storage, six
storage/delivery and eight preflight integration tests. These runs used
workspace-local temporary files. The Native workspace gate for the v8
integration passed repository validation, formatting, Clippy, Rustdoc and
238 tests, including populated v7 migration and stalled-I/O receipt settlement.
Deployment-identity mount acceptance remains assigned to the supervising
operator.

Focused v9 development tests with Rust 1.100.1 passed recording-grant,
scheduler, fresh-schema migration and mux input-error regressions. Storage
fixtures cover populated v8 standalone replay, exact-headroom reset,
substituted claims, confirmed input failure and prefix mismatch, and recovery
after a transient read error. Replacement cases cover durable intent before
unlink, interrupted creation before claim registration, exhaustion, and an
equal-length destination linked to the old inode. Repeated quota failures
keep the same replacement name available. The live owner retries directory
sync and claim registration on the same inode. A live unregistered inode
with an extra hard link is skipped and both entries are preserved.
Maintenance fences accepted output shortened, renamed or replaced after the
file run succeeds, and startup replay recovers completed staging cleanup.

The generated archive fixture with FFmpeg and FFprobe 6.1.1 decoded sealed
A/V and interrupted video-only media through the recorder and storage entry
points. It covered a torn seal, pending source and journal sync, interrupted
reset, repeated pressure followed by publication of the same recording,
and an occupied destination. Before acceptance, reopen reused the intact
validated binding and rebuilt a separately edited same-length output. After
acceptance, replay retained the binding and stable route jobs.

The v9 Native workspace gate with Rust 1.100.1 passed repository validation,
formatting, Clippy, Rustdoc and 251 tests. The Native synthetic media gate
passed all 35 fixtures with FFmpeg and FFprobe 6.1.1, including 3 V4L2 timing,
8 capture, 12 recording and 12 transfer tests.

Automatic delivery readiness fixtures migrate a populated v3 database and
verify intent, history, file claims, accounting, job identities and terminal
notices. They cover publication replay before producer reconciliation across
multiple pages, preserved recoverable preview work, failure when a preview
cannot be recovered, and separate original holds for two routes. They
exercise direct lease denial for held, expired and unauthorized work,
legacy spool exclusion from automatic offers, and bounded reads from the
verified descriptor after the source name changes. The deletion fixture
interrupts after unlink, reopens twice, and verifies that spool bytes are
released once and terminal history and a foreign replacement survive.
Restart regressions also cover missing and replaced published previews,
retryable claim verification, terminal job history for broken publications,
and archive publication after a registered destination is revoked. A backlog
fixture injects verification errors across four pages and verifies that the
diagnostic cap leaves every pending intent available to the next pass. It
also verifies that the running store can rediscover and retry an interrupted
archive publication after preview failures evict its diagnostic.

The retention fixtures check the inclusive default and configured expiry
boundaries, active upload leases, current route authorization, and restart on
either side of unlink. They verify that unrelated names, symlinks and foreign
replacements survive, terminal spool copies wait for lease release, and part
pruning preserves surviving references, receipts and notices. A fixture
injects a filesystem unlink error at the owned unlink boundary. It reports
the failed page and reaches the next expired original. Startup reports
blocked retries individually, and a successful retry clears only its own
report. The lease fixture adds a full page of new arrivals mid-sweep and
verifies that maintenance wraps and revisits entries after lease release.
With ample synthetic headroom held constant, the archive cap fixture refuses
the same growth request until configured expiry releases the original's bytes.

The automatic checkpoint fixtures use SQLite, synthetic media and an in-process
transport. They exercise partial confirmation across restart, changed source
boundaries and same-length payload changes, rejection of an oversized reader
before dispatch, and preparation timeout and exhaustion with independent
destination holds. They also interrupt an upload after a partial read,
simulate remote acceptance with a lost receipt, and verify that replay
uses the same unconfirmed part ID, preserves the earlier receipt and
coalesces ambiguity warnings. Further cases cover interrupted manifest
creation, legacy spool exclusion from replay, age checks at dispatch and
late acceptance.

Payload swap cases cover stores with matching numeric IDs and jobs in the
same store. Other cases cover a reduced attempt limit after restart and
retrying an on-time receipt after SQLite contention and deadline expiry.

The scheduler fixtures verify preview admission and dispatch while an
archive worker is blocked, durable overflow beyond the archive admission
window, backlog drainage, original holds and continued local publication.
They use a controlled clock for capped exponential backoff, a longer
rate-limit delay and retention of held and retry-delayed jobs while both
send slots are occupied. No-read stalls exercise preparation and send
deadlines. The send fixture rejects a late receipt and holds the lease
and worker slot until cancellation completes. The expiry fixture verifies
that an in-use preview stays on disk until the lease drops.

The multi-route fixtures exercise revocation before preview publication and
during dispatch, independent original holds, authorized status and durable
notices. An immediate reauthorization and restart preserve revocation for
held and delayed archive jobs and unbound preview intents. Newly registered
work stays eligible. An original published during revocation still delivers
to the allowed route, and the restored route receives its revocation notice.
A populated v6 database exercises the same guarantee
when the first v7 open already excludes the route. The fixtures verify that
expiry remains terminal across restart and that a pending early-deletion
notice becomes eligible at its saved retry time.
Synthetic deletion facts exercise delivery accounting. The retention and
cross-component fixtures also exercise physical archive reclamation.

Gated regressions exercise revocation after the marker and before notice
start, age changes while entering dispatch, and a skipped transport with
no duplicate warning. An adapter gate crosses the media cutoff before its
first external request with reconciliation idle and with reconciliation
actively cancelling the worker. Both paths record an unstarted dispatch
without a duplicate warning. Revocation interrupts source reads and seeks
during preparation and keeps a notice pending when its
cancelled send returns a late success. SQLite contention at manifest and
dispatch writes preserves the original attempt. A stalled archive claim
verification keeps its lease through timeout and releases it after the
filesystem returns. Preview dispatch and local publication continue during
the stall.
Cursor fixtures cover a valid reconciliation prefix and a held archive
backlog of 1,024 jobs, including empty admission pages and preview progress.
They also verify that a released hold behind the cursor becomes eligible
while newer archives arrive.
A cancellable payload read stalls fingerprinting and keeps the preview lease
until the read unwinds.

Fixtures in `src/storage/media/scheduler_tests.rs` stall archive unlink while
preview dispatch and a live receipt commit complete. They delay on-time
archive and preview receipts across expiry and hold a preview receipt through
SQLite contention during shutdown. A gated publication fixture checks that
database-only turns leave preview cleanup next in the file rotation while a
second publication page is still pending. The retention notice regression
checks that expiry suppresses new notices for revoked routes and preserves
existing notices after reauthorization and reopen.

`tests/storage.rs` migrates fresh databases and populated v3, v4 and v11
databases to v12, rejects delivery-only, mixed and future schemas, and checks
unchanged bytes on v13 refusal and v11 rollback. Reopens preserve legacy
preview timing, intent, history, file claims, grants, publications, jobs and notices.
Live declaration fixtures cover grant rollback, reopen, closure retry and startup selection.
With a controlled clock and fake transport, `tests/storage_delivery.rs` exercises route holds,
notice acknowledgements, expiry and capacity release, preview deletion replay
with a foreign replacement, and dispatch interruption across reopens. A live
archive worker remains active while maintenance advances past a failed page
and a preview reaches the transport. Its receipt commits on the original
attempt without an additional dispatch or an ambiguity warning. Additional
cases cover aged legacy spool reclamation and the retry boundary of both
public offer paths.

Focused offline development runs for the archive assembly passed 64 media
storage, checkpoint and scheduler tests, 11 storage integration tests and
six storage/delivery integration tests.

Live Btrfs remount behavior, NAS volume placement and playable media recovery
require target evidence. [Storage behavior](ARCHITECTURE.md#media-retention-and-cleanup)

### Detector, recorder and transport fixtures

Generated grayscale exercises noise, drift, isolated spikes, moving patches,
obstruction, displacement, illumination, activity, retriggering and long gaps.
The tests cover invalid inputs and inclusive size, area, magnitude and timing
limits. Qualification cases cover delayed valid input, dark/red and block
artifacts at startup and reopen, both stability comparisons and timing bounds,
duplicate and sparse samples, post-warmup motion, a manual snapshot during
warmup, fresh qualification and confirmation after a capacity-rejected first
start, and continued recording across reopen.
[Detector contract](ARCHITECTURE.md#offline-detection)

Focused offline tests for the accepted recorder exercised calibration, sensor
noise, slow drift, rapid illumination, obstruction and renewed activity before
stabilization. They verified that sample gaps and camera generation changes
reset quiet timing evidence. Media-time cases covered per-track alignment
deadlines and missing ranges at AAC priming and padding boundaries. The
late-GOP regression queried the settled gap before and after arrival and
verified that only the portion beyond the boundary adds coverage.
An interrupted-write regression revoked a fragment during copying and
observed an unmatched intent and partial bytes after the last complete
commit. An injected journal sync failure left the full commit line
readable and the part unsealed. A deterministic cap case counts the full
3,600-second window, excludes an AAC packet whose coded tail would cross
the cap, and verifies an earlier cut when a leading audio offset prevents
the final GOP from fitting. A fresh worker recovers a reservation rejected
when the publication queue is full.
An offline regression recovers a legacy reservation at the base staging
minimum with a one-byte output allowance. It injects a directory sync
error after the terminal outcome rename and verifies that retry requires
a successful sync. Acknowledgement reclaims that staging directory and
preserves a neighboring legacy reservation.
Other offline regressions check that a retry leaves a validated temporary
in staging when the outcome directory sync fails, and that recovery can
reclaim a reservation interrupted before its header was complete while
preserving a journal with possible media.
The probe budget regression covers an hour at the maximum video bitrate
and verifies that the probe cannot extend the overall job deadline.

| Area | Evidence to collect as features land |
| --- | --- |
| Detection | Target calibration and detection latency with sampled camera input |
| Capture and lifecycle | Bounded buffers, state persistence, disarm release, camera reconnect and microphone failure/recovery, authorized manual photo/clip in both states and during recording |
| Recording | Timestamp and A/V continuity, keyframes, interrupted recovery, preview readiness and a sustained incident through the full duration cap |
| Interface substitution | Run typed commands and core lifecycle, recording and storage with fake adapters, and verify fail-closed control, media access and delivery for absent, invalid or unauthorized actors or routes |
| Delivery | Command and callback authorization, destination revalidation, playable oversize segmentation with audio, retry and rate-limit handling, interruption and restart |
| Storage | Retention and space safeguards under controlled pressure, app-owned paths, active recordings and interaction with pending delivery |

### Telegram polling

At import, 23 focused Telegram polling and transport tests passed on Rust
1.100.1. Fake HTTP covers offsets, response bounds, update context, JSON,
multipart encoding, exact byte limits, premature EOF, typed rate limits
and mismatched or lost receipts. Stalled readers, bodies, responses and
resolvers exercise cancellation and joining.
[Transport contract](ARCHITECTURE.md#hosted-telegram-transport)

Synthetic updates, fake polling and controlled time cover command and callback
mapping, malformed entities and origins, core refusal, cursor advancement,
duplicates, backpressure, retries, oversized batches, acknowledgement saturation
and shutdown. Wire fixtures verify whole-batch rejection and the full rate-limit
delay from poll return. A focused regression on Rust 1.100.1 passed same-offset
retry, the interruption backoff cap and success reset.
[Control input contract](ARCHITECTURE.md#telegram-control-input)

### Telegram service binding

A focused development run passed 30 Telegram tests on Rust 1.100.1, including seven service-backed cases.
Workspace fixtures cover the catalog, bounded help, exact-pair authorization, revocation during intent
writes, reply suppression, same-offset Busy retry, stopped ingress and bounded queues with overflow handling.
Fake HTTP exercises exact private menu scope and payload, deduplication, separate
delivery proofs, invalid chats, both rate-limit stages and shutdown during setup.
Menu lookup leaves `/start` responsive, and a stalled clip leaves status responsive.
Fake HTTP covers escaped HTML, bounded history, distinct reply targets and same-chat fallback.
Typing fixtures cover independent chat renewals, failures, queued capture cancellation,
answer, revocation and shutdown. Denied requests produce no typing. Notices cover private routes.
Media cases cover forged selectors, requester binding, expiry and same-payload retry.
[Adapter contract](ARCHITECTURE.md#telegram-control-input)

### Hosted automatic delivery and lookup

Portable fake HTTP covers private-route lookup, timed expiry and renewal, cancellation,
durable receipts and rate-limited archive splits. Workspace fixtures verify rollback,
spool custody and archive replay. The synthetic gate includes four canonical and three
mixed automatic cases covering preview progress during original and manual stalls,
verification withdrawal and stable ambiguous-part retry. The hosted poll-fault fixture passed a focused run with the seeded preview held separately and later video requests matched to their own durable dispatch and payload.

### Expiring hosted route verification

Fixtures cover proof renewal, route removal during requests and expiry during stalled
lookups. Receipt cases hold SQLite busy across renewal, expiry, removal and checked
shutdown. Notice cases cover queued and started sends, coalescing, ambiguity and
durable retry when shutdown interrupts an unstarted notice under SQLite contention.

### Hosted manual delivery

The serial media group covers generated JPEGs and five-second MP4s, A/V timing and degradation,
capture release before send, exact requester authorization, retries, expiry and cancellation.
The mixed fixture uses typed controls, the shared client and fake HTTP to observe automatic previews
and recorder status during a stalled send. Fake HTTP checks one bounded HTML-captioned attachment
and zero success texts per successful capture, plus an explicit delivery error. Photo retries keep the original
message ID and same-chat fallback. Video uploads and delivery errors use the originating callback message ID.
[Hosted binder contract](ARCHITECTURE.md#telegram-control-input)

### Normal startup fixtures

Rust 1.96 and FFmpeg 6.1.1 passed four preflight, nine hosted application and twelve normal-launch cases.
They cover fake HTTP, signal fences, rollover source release, fatal and cleanup error precedence, and recovery on reopen.
The binary preflight fixture checks redacted rejection and read-only validation with absent or v1 state,
unchanged inventory and database bytes, and fail-on-use media and socket probes. Access denial needs an unprivileged user.
The normal binary startup case denies socket and connect syscalls, waits for the hosted poll worker, and
checks schema initialization, clean SIGTERM exit and released state ownership.
[Application entry point](ARCHITECTURE.md#normal-startup-and-shutdown)

### Synthetic diagnostic fixtures

Earlier release commitments 3 and 5 passed the original-first precursor with preview withheld, original decode,
a 45-second readiness timeout, zero acknowledgements and joined cleanup. The replacement fixture requires the
deadline to expire before original export or decode, with zero acknowledgements and the prior inventory restored.
The paired driver fixtures verify committed receipts, reject changed exports and check decoded track coverage through the crop endpoints.
The binary fixtures check exact MP4 inventory on success and clean SIGTERM after both decodes with zero receipts and joined resource release.
The executable SIGINT and SIGTERM cases observe active FFmpeg video and audio children on Linux and require exit 0 within ten seconds,
both sources reaped before exit (an isolated subreaper retains any orphans), empty logs and unchanged prior output inventory. The r264 sandbox returned `EPERM` from `PTRACE_TRACEME`.
The v11 missing-preview tracer exceeded its 90-second deadline with the tracee stopped. The [supervisor HOST gate](#supervisor-container-gate) owns syscall proof, alias-mount rejection, PID 1 tracing, and revision-bound package and paired-media acceptance against fixed HOST schedules.

### Bounded startup replay

Startup tests cover replay paging, stable IDs and delivery panic precedence. At full
spool, v10 replay dispatches ready work and keeps blocked output charged.
Live preview fixtures cover skipped pages, owner-lock cancellation, writer fencing,
no-prefix disposition, expiry and placement credit. They cover partial pairs below the
admission floor, detached audio drain, saved cuts, claim changes and successor allowances.

#### Interrupted archive writers

The v11 fixtures cover fixed cuts, link and seal faults, slot pressure, pinned expiry, busy stops, foreign installs and predecessor damage.
Marked recovery checks journal and muxed A/V gaps during slot waits. Successor allowances survive retirement.
The interrupted archive fixture checks a synthetic video gap against durable coverage, verifies A/V markers and decoding after reopen, and compares the dispatched original with the archive.
Live batches reject edits during contention, report clean loss and seal at exact headroom without a prefix scan.
Focused tests covered cut-limited collection, successor discard before confirmation and sealed-prefix verification under SQLite contention.
Quiet tails preserve stop and closure through release, reopen, marking failure and cancelled intake. FFmpeg fixtures cover a stalled seal, IDR reopen and a busy stop.
The r500 fixture verified leases at 2, 4 and 5 seconds before and after deferred successor admission.

#### Checked interface lifecycle

The typed substitute denies unauthorized control, skips revoked routes and verifies exact dispatch and receipt identity. Six timing and pressure cases exercised short and competing parts, quiet stops and admission at minimum spool capacity. A full preview covered five seconds from confirmation, with 75 video timestamps on the 15 fps grid, 80,000 contiguous native mono samples at 16 kHz and matching source markers.
Committed readiness arrived within seven seconds while an older mux was stalled. Dispatch started within two seconds of readiness and settled within 15 seconds while the original advanced. The competing-rollovers fixture settles both sends before decoding the captured payloads, keeping the sole preview worker free of decoder delays.
Recovery fixtures cover playable disarm, a pinned rollover with no grant, a converted copy interrupted before its checkpoint, and a detached preview overlapping a new recording. They verify reuse of the detached duration cut and AAC ownership at an earlier committed floor. Playback and dispatch leases hold capacity through refusal, shutdown and subsequent recovery. Encode, probe and ready holds check job eligibility and dispatch.
Interrupted writer replay waits for the archive prefix. Initialization failure closes the preview at its trigger. Under SQLite contention, shutdown leaves producer and maintenance retries in `publishing` until reopen.
Startup covers rollback, proof withdrawal, polling loss, scratch rejection and spool revocation. Capture-only checks cover source protection, first writer and maintenance. Shutdown fences fresh capture admission and manual handoff.
The initial import passed 36 focused development tests and its Native finalization passed 389 workspace and 62 media tests. The recovery checkpoint passed 19 focused development tests on Rust 1.100.1 and FFmpeg and FFprobe 6.1.1.
The Step 5 Ubuntu 26.04.1 result at r617 reproduced SQLite contention during dispatch-lease shutdown. The supervisor's r636 run with Cargo 1.100.1 and FFmpeg and FFprobe 8.0.1 passed all 15 preview tests and both companion cases on patch SHA-256 `4ef5a87ba93f8fed5d36e5ded8d43a696b57d99fbde7c727d146dcb7b658aaf2`. The r707 supervisor run passed the same group and companions with the stricter retry fixture. The later hosted poll-fault fixture repair requires a fresh exact-candidate supervisor receipt. The Native gates remain assigned to Runner FINALIZE.

### Accepted release source receipts

The v10 source on `10ab4e7` passed 371 Native and 17 media recording cases.
Rollover source `40440b0f` passed Native FINALIZE. The checked runtime retest
passed 14 of 14 cases on `9524685` under pinned Minimal Ubuntu 26.04.

- The Ubuntu 26.04, FFmpeg 8, non-root, read-only and network-disabled profile passed
  two automatic archive cases with sealed A/V and restarted playback at
  `7d1668f728a17d65c9c6eb515f7213141d111632` (archive receipt
  `fe8e23c6-bb84-41ac-b1b1-e21870af819c` rev716), seven startup cases at
  `4a664ebf02847ea78d52fe81f2d50ccceebfd6a7`, and eight startup, 34 recording grant
  and 13 media recording cases at `69d496e42e707e02d1a723d7f8843ea83d61ab86`
  (writer recovery receipt `d3456182-333d-4756-8529-eef7546b27b6` rev480).
- On the same profile, hosted receipt `e14fa8e5-c560-4b88-a119-dd9871f59f2c` rev219
  at `180026286943ea42b5ed723c4cc356e02d317b10` passed 17 notice, 11 automatic and
  two manual cases. Owned-preview receipt `b3882c1d-25c6-4db6-8a32-26450e689a45`
  rev451 at `e974b25d529efc56f9593b5fdcef3d0ae16d4d17` passed 16 storage and
  16 recording cases covering populated v8/v9 restarts, checked loss and custody,
  exact trigger-window A/V, interrupted playback and durable delivery leases.
- Mixed source `8c2a49375bfa94fe6a858af46d5a971215a36fdf` run `w4YUs94Z` passed
  45 synthetic cases on Linux 7.0.0, Rust 1.100.1, SQLite 3.45.1 and FFmpeg and
  FFprobe 6.1.1-3ubuntu5.
- Modular runtime receipt `35eda5d5-b8ab-4e40-a919-e3cbbabe2bb8` rev233 at
  `3f08a2c580930205cf69be2ef143604f1b0af2f2` passed 10 checked runtime cases
  on Ubuntu 26.04, FFmpeg 8, UID/GID 65532, read-only and network-disabled.
- Hosted application receipt `4a125796-9657-4eb5-b429-ef6f1ed582b7` rev218
  at `8db69a4b291219d02a16819a65b7da540384a316` passed eight hosted and 14
  automatic cases in the same constrained Ubuntu 26.04 profile. Signal
  receipt `b54a3e8a-89c7-44f2-8919-79e7a28748a2` rev193 at
  `76d8bf607253c885d118aacfdceb7e508116738b` passed ten subprocess cases.

## Hosted video preparation

Shared-workspace fixtures cover both admission orders, protection before hosting and
the exact cap with a producer, playback lease and stalled archive. One unit short
defers preview without an attempt while an older original expires. Playback retains
the charge after delivery until its reader closes. Checked reopen above cap retains
v10 input, prior receipt and per-route hold while a saved writer frees capacity.
Hosted cases cover slot-open failure, cancellation, and regeneration after a direct mismatch with an earlier receipt.
A forced SQLite write lock checks that direct preview admission retries without repreparing or charging an attempt early.

Shared-workspace release `9b8b851911e22703b42de102c484eb189eb864e1` passed 377 Native
tests with Rust 1.100.1 and 60 media cases with FFmpeg 6.1.1-3ubuntu5, including
11 hosted automatic cases with recovered slot reuse and direct archive submission.

The accepted hosted source passed 13 FFmpeg 6.1.1 transfer cases, including exact
regeneration and sample gaps. A separate supervisor run passed 12 covering reuse,
size, A/V, original bytes, invalid media and cancellation. An earlier Ubuntu 26.04,
FFmpeg 8.0.1 suite passed 11 of 12. The reviewed AAC fixture uses 1,024-sample
frames at 48 kHz, trims the tone to 79,872 samples and shifts timestamps by
43,008 samples starting at 24,576. It checks 78 decoded source frames, a single gap
from sample 24,576 to 67,584 and endpoint 122,880 before transfer. It also checks
both audible sections, silence inside the gap, exact clip timestamps and the
640–1,280 ms video-only archive interval.

On Ubuntu 26.04 with FFmpeg 8.0.1, the supervisor reran component `fa95f6c`. All 12
transfer cases passed in 47.32 seconds in a non-root, read-only, network-disabled container with
private writable scratch. Runner FINALIZE's media gate covers the historical transfer recipe.

The five-second clip checks byte reuse, 75 decoded frames, AAC lead and a 178 μs tail
(missing on FFprobe 6.1.1, positive on 8.0.1). Negatives cover invalid interior timing,
edit or raw tail proof, fragment sequences, offsets, tracks, sample flags, counts, sizes and references.

The v9 replay fixture verifies ordinary recorder bytes upload unchanged without a workspace.
Offline cases check that mutation or expiry under SQLite write-lock contention leaves attempts unchanged,
including expiry with a missing source. Delayed verification preserves the persisted deadline. Digest
mismatch settles with the workspace occupied, and mutation after fingerprinting stops borrowed reads.

The hosted rollover uses generated capture, detector observations every 200 ms and mocked HTTP.
It checks authorized receipts, preview byte reuse, decoded A/V timing, ordinary MP4 payloads, unchanged
originals, sealed retry bytes and cleanup. The same fragments fail before dispatch as a generic source.
Native FFprobe 6.1.1 exercises the missing tail. With pinned FFprobe 8.0.1, a generated leading-edit
fixture models a positive-shortened observation. Both verify the raw packet endpoint within 2 μs.
Earlier delivery failed preparation for all three videos. Prior Native and Ubuntu FFmpeg 8 probes saw
the preview, both archives and identical retry bytes. The supervisor owns the exact-candidate Ubuntu check.
[Preparation contract](ARCHITECTURE.md#hosted-video-preparation)

## Release package gates

Runner FINALIZE owns the frozen Native workspace and media checks, offline HOST
regressions, whitespace and release identity checks. Run the workspace gate with
Rust and Cargo 1.100.1 and `RUST_TEST_THREADS` unset, then the timed media gate
with one test thread. Run these gates serially.

The package checkpoint `c1876d08ec468dddbe37923b4c36cf261607d53d` passed
fresh no-cache `builder-deps` and `runtime-deps` builds and all four normalized
Compose variants. Pinned bases installed signed, locked downloads from
read-only mounts with networking disabled. The builder installed six packages
and verified Rust 1.100.1 and SQLite 3.40.1. The runtime installed 205 packages
and verified FFmpeg/FFprobe 8.0.1-3ubuntu2, ALSA, SQLite and Intel iHD.
The earlier parent `09aa780ffa032c9adb32212c1314e3f07e8e2fc5` failed the
HTTPS bootstrap with APT exit 100. The pinned Rust CA bundle enabled verified
bootstrap. The runtime used stock Ubuntu CA trust.

The supervisor's local amd64 Docker socket, dockerd, default seccomp, Engine
29.10.1 and Compose 5.8.1 trials qualified HOST gate
`79d918c3efb6114fd7dcd9742870e8f28cab63b4` (private `host-gate-receipt.md`).
The disposable exporter fixture used BuildKit
`sha256:806a47f64ca083ba5729962932a9a5221cce2caf09948e20e671161835091f0c`.
The fresh HOST save and OCI export configs matched byte for byte, and the
disposable container used the verified local tag. An earlier disposable dual
export recorded the manifest, config and Docker save archive SHA-256 digests
`9cf58871e40cddf629bb5028fad2cf98d327202c0fffc61ff000fdccf1a4cb87`,
`0d434d9eacf800763dee63a46e700ec24377a218816def4f1b3f5cc89ec2e831` and
`73835f9bb22e501c03133e55c143a917509f75bf42280359bbba0295bcc32a25`.
The exporter fixture established packaging and creation identity.
The integrated CLI outcome was pending.

The accepted scratch delta starts at `9524685de70c19137c12bcef070973e436805241`
and includes `4bfc0857cc2916d1d9ffa7f2414e8beb6e985e16` and
`ff3e1652548cb4764a8a21a344543e0bdde7c6eb`. The archived patch SHA-256 is
`b1852289f2f1e1f72858459daa8960d00d20d086d2460ae1a16b72ed6a229cb9`.
The workstation component receipt `nas-compatible-scratch-host-final-exact.log`
records four passing Compose 5.8.1 variants and a passing disposable pinned
Minimal Ubuntu 26.04 scratch probe, including flags, owner, mode, capacity,
stop/start emptiness and scoped cleanup. Exact release acceptance is pending.
[Stock NAS component receipts](NAS_DISCOVERY.md#stock-nas-scratch-compatibility)

### Supervisor container gate

Run on the authorized Linux amd64 workstation after exact clean release.
Use Python 3.11+, SQLite 3.37+, local Docker, Buildx with both archive
exporters and Compose with `!reset`. The disposable builder selects an
immutable BuildKit RepoDigest from the local `moby/buildkit:buildx-stable-1`
image. Record the selected reference from the export receipt. Use the
[release handoff command](OPERATIONS.md#build-and-handoff) with a new export
directory and the independently reviewed private TOML
receipt. It supplies the full `revision`, measured `shutdown_seconds`, and
source-crop-derived `flash_seconds.original` and `flash_seconds.preview`
onsets relative to each first decoded frame. List every complete source-derived
marker in order within each output's common A/V interval, excluding 140 ms
at each edge. Each schedule requires at least two usable markers. Missing,
stale or malformed receipts make the gate unavailable.

Use the signed Ubuntu snapshot `strace` package `6.19+ds-0ubuntu5` and its
reviewed dependency bundle read-only. The image loader sets a tracer-local
library search path. Detached `strace -D -f -q` keeps the exact application
as PID 1 under stock seccomp, with no added privileges. A separate read-only
FIFO bind carries bounded in-memory trace data while stdout and stderr stay
independent. An observed terminal PID 1 `exit_group` can back the exact
attached and inspected result when only its own exit summary is absent.
Every descendant still requires traced closure.

The gate verifies signed package and tool versions, VA-API advertisement and
the H.264 VA-API encoder. Scoped physical hardware remains a NAS check.
One locked amd64 Buildx build with provenance and SBOM disabled verifies the
OCI and Docker export identities, raw manifest and config, ordered DiffIDs and
fresh HOST save config. Retain the exact transfer tar, its SHA-256, metadata,
bases, engine/store and local tag ID. Inspect all four Compose variants and
the isolated container before start. Verify scratch mount flags, UID/GID,
mode and capacity, and emptiness on restart of the same container.

Ordinary trials check missing binds, read-only validation, exact redacted
rejection with absent or unchanged pre-migration databases, both decoded
synthetic outputs and joined SIGTERM shutdown. Traced rejections prove zero
attempted capture opens or outbound connections. Traced shutdown proves
both live FFmpeg sources, PID 1 SIGTERM receipt, descendant reaping and
endpoint release. The offline fixtures use mocked Docker. Exact release
HOST, physical NAS, live Telegram and performance receipts remain pending.

The prior Ubuntu 26.04 diagnostic checkpoint `49c525cdd97ac3eab1f64b945608ae42f3da0b40`
passed five end-to-end and nine media checks under pinned minimal Ubuntu
26.04.1. The private `diagnostic-ubuntu-component-receipt.md` binds suite log
SHA-256 `1e4115c53fee50d103aa863e83f17c66ceb23efc85227c91bcd2b1ed9471514a`.
The private `host-separate-trace-receipt.md` and
`host-live-source-trace-receipt.md` record FIFO isolation and a 0.1346 s
SIGTERM trial with both live sources. Keep the two-session waveform and
source-crop diagnostic receipt private and regenerate it for a changed revision.
[Other source receipts](#accepted-release-source-receipts)

## Acceptance evidence

Record the result of each [§11 criterion](product/TECHNICAL_SPECIFICATION.md#11-acceptance-criteria)
as `PASS`, `FAIL`, `BLOCKED` or `NOT RUN`. Each row below targets the exact
clean packaged commit from Runner, using the HOST-verified image and the
inspected isolated configuration for that row. The full revision, image
manifest/config/DiffIDs, configuration and grant identities, scenario
duration or deadline, and sanitized receipt are pending for every row.
Record these fields with each result. The supervisor owns the listed phases
after release. Component receipts are tracked [separately](#component-evidence).

Apply the [pilot egress procedure](OPERATIONS.md#pilot-and-teardown) throughout
this ledger. Run physical capture with inspected network isolation and
dedicated stores that stay offline across restart and restore. Use separate,
fresh stores for authorized synthetic-only Telegram trials. Keep live media
checks pending, including preview and finalized delivery, oversized-event
segmentation, snapshots, clips and in-flight transfer recovery, until a
verified synthetic-only source is available to packaged normal mode.
Control-only checks may proceed where capture is unnecessary. A row
requiring physical capture and live control together stays pending if the
exact release cannot exercise it within this scope. Record partial results
and standalone synthetic sends as component evidence.

| §11 | Phase | Bounded procedure and pass condition | Status |
| --- | --- | --- | --- |
| 1 | NAS and Telegram | Start verified Compose, observe through the preset startup window, inspect redacted logs and check authorized fresh-disarmed status. | NOT RUN |
| 2 | NAS with Telegram control | During a scoped capture, verify non-root V4L2, ALSA and VA-API with exact grants and active hardware encoding. | NOT RUN |
| 3 | Telegram | Arm and disarm, restarting after each transition. Verify persisted intent through authorized status. | NOT RUN |
| 4 | NAS with Telegram control | Disarm after active capture. Verify release of camera, mic and media workers within the approved shutdown bound. | NOT RUN |
| 5 | NAS with Telegram control | Compare fixed runs with a significant scene change, gradual drift and noise. Decode a playable HDD recording triggered by the significant change and verify no routine activation for the controls. | NOT RUN |
| 6 | NAS with Telegram control | Apply a timed, rapid global brightness change and decode a playable HDD recording triggered by that change. | NOT RUN |
| 7 | Telegram | With synthetic media, verify playable first five post-trigger seconds within the approved readiness and delivery bounds, then delivery of the complete finalized event. [Timing protocol](MEASUREMENTS.md#method) | NOT RUN |
| 8 | NAS with Telegram control and fixtures | Trigger and stabilize. Decode the HDD original with available pre-roll and verify closure. Use a deterministic clock to verify 30-day expiry from closure and cleanup. | NOT RUN |
| 9 | NAS and Telegram | Decode correlated physical A/V cues locally in original, preview and manual clip wherever the isolated release can exercise them. Interrupt the scoped mic, verify playable video-only output, then verify sync after recovery. Exercise Telegram delivery separately with synthetic media. | NOT RUN |
| 10 | NAS with Telegram control | Sustain activity through a full real-time 60-minute rollover and seal the next part. Decode adjacent independently playable, keyframe-safe parts in one incident. Measure correlated physical visual/audio cues, decoded frame and packet timestamps, A/V offset and drift through the run and across the boundary. Require no intentional gap and both stream tails within each 3,600-second cap. | NOT RUN |
| 11 | Telegram | Force one oversized synthetic event. Decode all delivery segments with audio, compare bytes to both limits and verify the HDD original remains intact. | NOT RUN |
| 12 | Telegram | With synthetic media, exercise photo and five-second clip commands and buttons in each of armed, disarmed and recording states. Verify unchanged intent and recording continuity. | NOT RUN |
| 13 | NAS with Telegram control and fixtures | Check disarmed photo leaves audio closed, clip custody releases and no manual archive copy persists. Induce one confirmed retryable failure and require the original pair to retry the same payload. Separately verify release on expiry and disarm. | NOT RUN |
| 14 | NAS, Telegram and fixtures | Decode a playable HDD recording spanning the controlled outage using cues before, during and after it. Verify pending jobs survive restart and decode crash-recovered footage in a scoped crash trial. In a separate live synthetic trial, restart mid-original transfer before acknowledgement and trace interruption, same-job retry, receipt and duplicates. With a deterministic lost response, verify durable warning, stable job/part IDs, retry of the unconfirmed part and skipping of confirmed parts. | NOT RUN |
| 15 | NAS with Telegram control | Remove the scoped camera for one interval. Verify failure reporting, bounded reopen and recovery with a compatible node. | NOT RUN |
| 16 | NAS measurements with Telegram control | Sample armed idle under the approved workload and verify zero attributable HDD video writes. Report incidental I/O separately. | NOT RUN |
| 17 | NAS with Telegram control and fixtures | Exercise archive pressure, timed expiry and reclamation. Require refusal under pressure and protection of unexpired originals, live leases and unrelated files. | NOT RUN |
| 18 | Telegram | Exercise history, callbacks and notifications with authorized actors and routes. Deny unauthorized and revoked control, retrieval and receipt, including queued jobs. | NOT RUN |
| 19 | NAS measurements | Run every timed measurement scenario, including Telegram control for active workloads. Record CPU, memory, I/O and applicable latency with units, peaks and elapsed time. [Scenarios](MEASUREMENTS.md#required-scenarios) | NOT RUN |
| 20 | HOST and NAS | Verify archive handoff and receiving identity, disjoint bind roles, stock-engine scratch restart and rollback. Observe joined SIGTERM release. Match scoped cleanup and existing service health to the pretrial inventory. [Release operations](OPERATIONS.md) | NOT RUN |

### Component evidence

The physical Ubuntu 26.04 assembly component `dae38b5dd537f318ecb041fb0a724178cfb4d728`
passed physical capture and independent H.264 decode, 11/11 recording
fixtures in 52.27 s and 12/12 transfer fixtures in 31.44 s with FFmpeg
8.0.1-3ubuntu2. Synthetic containers were non-root, read-only and network
disabled. The supervisor removed their temporary images. A separate
authorized 2026-12-11 probe verified hosted `BotClient::send_video` with
a 544,839-byte synthetic five-second H.264/mono AAC MP4.
[Capture qualifications](NAS_DISCOVERY.md#va-api-decode-qualification) ·
[Component measurements](MEASUREMENTS.md#ubuntu-2604-media-assembly)
