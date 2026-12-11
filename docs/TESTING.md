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
representative private-artifact ignore rules and the Runner template. See the [navigation conventions](CONVENTIONS.md#documentation-and-working-data)
for supported link routes and manual checks. Review external URLs and more
complex Markdown or YAML separately. When authoring skills, also
run the platform's general validator when available.

The checker combines paths from the HEAD tree and the working tree without
reading the index. It prunes ignored directories and Git metadata from the
walk, treats symlinks as leaves, and checks committed paths even under
ignored directories. An unborn checkout uses an empty HEAD baseline.
A broken HEAD or branch ref fails the check.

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

### Synthetic media gate

Run `CARGO_NET_OFFLINE=true just check-media` at Runner FINALIZE for capture,
recording and video preparation changes. It requires FFmpeg and FFprobe on
Linux. FFmpeg must support lavfi synthetic video and audio sources,
`-readrate_initial_burst`, libx264 and native AAC encoding, H.264 and AAC
decoding, MPEG-TS and ADTS streams, and raw grayscale and PCM output. Missing
required tools block the media gate. The regular workspace gate leaves media
cases ignored and requires neither tool.

The gate runs the ignored `camera::tests::v4l2_` unit regressions before the
capture and recording suites. Generated absolute timestamps drive the
production V4L2 gate without devices. The cases cover startup rejection of
zero, missing and implausible timestamps, jitter and dropped-frame gaps,
the three-period cap at 30 and 1 fps, and reset latching before both media
branches. A capture fixture checks video and grayscale timing against AAC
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

The transfer suite runs serially after capture and recording. It requires
FFmpeg and FFprobe 6.1 or later with the `fd` protocol, libx264 and AAC, a
Linux workspace filesystem that supports `O_TMPFILE`, and `sha256sum` for
original-byte comparisons.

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

The accepted capture component passed synthetic tests. Its focused
workstation runs with FFmpeg and FFprobe 6.1.1 decoded three independent
13 fps fragments bounded by a two-second GOP and
decoded mono 32 kHz AAC before and after a microphone reopen. All four
decoded flash and tone marker pairs were within 140 ms, with less than
100 ms change in offset from the first to the last. A separate pressure
case observed bounded staging, revoked held leases at stop and reacquired
scratch on restart. A focused supervisor case observed explicit encoder
failure, auto fallback at startup and during capture, camera recovery, and
three-attempt exhaustion for each source. The full gate is run at Runner
FINALIZE.

The recorder media tests use the same synthetic capture entry point. A
focused run for the accepted recorder with FFmpeg and FFprobe 6.1.1 decoded
a retained closed-IDR TS fragment at 13 fps and an AAC ADTS unit to 1,024 samples.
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
The writer saturation test pauses the staging writer after its first
video commit and fills the handoff while capture advances. It checks the
missing video tail and decodes the committed prefix. It holds the
publication probe open while capture, retriggering and disarm proceed.

A subprocess test terminates the real writer during a fragment write and
terminates the publication worker again during MP4 output. Replay recovers
the one committed GOP under the same media ID, reports the uncommitted
interval and unknown end, and decodes 15 frames. The case retries at the
validated temporary boundary, checks that a mismatched cut prevents a rename,
and resumes cleanup after staging detachment.
[Original publication](ARCHITECTURE.md#original-publication)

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
a fake source, fake recorder and publication ports,
and real SQLite in workspace fixtures. The cases exercise exact-pair
denials and requester-bound replies, a running camera waiting for a valid
current-generation detector seed, the calibration deadline across a reopen
and before the coordinator observes readiness, degraded microphone health,
and camera loss during monitoring and recording. They also exercise
recording input, sealing, disarm/rearm, retrying failed
source release and retrying an unchanged publication handoff after disarm.

The tests filled ingress, reply and recorder input capacity and observed
busy admission, coalesced pressure notices, and progress on cancellation
and terminal reports. A stalled arm write left status and shutdown
responsive. Its successful commit during shutdown restored armed intent on
restart with zero acquisitions in the shutting-down instance. A queued open
received after the shutdown signal skipped source startup. A rejected
SQLite transaction left the desired state disarmed and allowed a later
authorized arm to succeed. Additional cases exercised status and shutdown
signaling during a stalled scratch read, lossless startup audio handoff,
failure-recovery-failure notice order and immediate sealing after an active
recorder write failure. Write health stayed failed through camera reacquisition,
recorder restart, a repeated write failure and buffered input. The repeated
failure produced a fresh notice after the first was drained. Recovery arrived
after a confirmed write. A second recording started and sealed during a stalled
publication handoff, stayed in the fake backlog, and reached publication after
disarm. A focused capture unit test exercised revocation and
scratch accounting during an in-flight read. Production composition,
full-service recording and live delivery require later validation.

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
disarm and shutdown. A snapshot completed while recorder sealing was blocked.
Its video reached the recorder after sealing despite AAC backlog pressure.
A snapshot also completed when the coordinator read an on-time collection
report after the collection deadline. A separate pressure test
held a manual read while all recorder input still arrived. The backing-store
fixture also held a loan while the recorder repeatedly filled its one-page
scratch allowance. It verified that the loan was on independent backing and
that mounted recorder files could not be lent.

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
capture, live transfer and target resource acceptance remain pending.

The supervisor ran all eight cases in the synthetic capture suite for
reviewed component `f8690d9` with Rust 1.100.1 in the pinned Ubuntu 26.04
image with FFmpeg 8.0.1. All passed in 70.00 seconds. The suite includes
armed capture alongside recording, disarmed video-only snapshots and a
snapshot requested just after a 1 fps frame boundary. The run used synthetic
inputs with no devices, network or credentials. This is component evidence.
The ignored manual cases run in the current `check-media` capture suite at
Runner FINALIZE.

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
Cap and headroom refusal preserve the original and the
prior grant. Capacity recovery permits growth. Publication tests interrupt
after durable intent on either side of archive installation and verify the
recorded time, destination identities and denial of revoked routes on restart.
They also verify a foreign destination name survives restart, its failed
publication remains retryable, and unrelated grants and jobs remain available.
Synthetic identity inputs exercise pool and subvolume boundaries and reopen
a persisted Btrfs claim after a mount device-number change. A replacement
still fails the ownership check. A missing birth time rejects the volume
during open, before storage creates a staging file.
An interrupted spool retirement fixture verifies that replay releases the
reservation and preserves a foreign replacement. All fifteen fixtures passed
in the focused offline development run
`CARGO_NET_OFFLINE=true cargo test --locked --lib storage::media::tests::`.
Live Btrfs remount behavior, NAS volume placement and playable media recovery
require target evidence.

The offline detector tests exercise the public API with generated grayscale
frames and controlled timestamps. They cover static scenes, small noise and
isolated spikes, gradual drift, rapid global illumination, moving patches,
composition changes, displacement and lens obstruction. They verify recovery
to a changed background, retriggering, activity across brief quiet intervals
and during alternating brightness, and timing resets across long gaps. They
also cover invalid configuration and samples, state preservation after sample
rejection, and inclusive size, area, magnitude and timing limits.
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

The accepted Telegram component passed ten focused tests with a fake HTTP
transport. They cover polling offsets and response bounds, update context,
JSON and multipart encoding, file size limits and premature EOF, typed
receipts, rate limits, and ambiguous sends without automatic resend.
[Transport contract](ARCHITECTURE.md#hosted-telegram-transport)

## Hosted video preparation

The accepted transfer component passed all 12 synthetic cases in a separate
offline supervisor run. They cover in-place reuse, strict byte ceilings,
independently playable archive parts, A/V continuity across copied and
re-encoded cuts, single-payload clips, audio dropouts and original-byte
preservation. They also cover invalid MP4 input, regeneration of an
unconfirmed interval, and cancellation and expiry during preparation or
payload reads.

On Ubuntu 26.04 with FFmpeg 8.0.1, the earlier suite passed 11 of 12 cases.
The AAC fixture produced audible tone through the intended dropout. The
reviewed revision uses 1,024-sample frames at 48 kHz, trims the tone to
79,872 samples and shifts timestamps by 43,008 samples starting at sample
24,576. The test verifies 78 decoded source frames, a single gap from
sample 24,576 to 67,584 and an endpoint at sample 122,880 before transfer.
It still checks both audible sections, silence inside the gap, exact clip
video timestamps and the 640–1,280 ms video-only archive interval.

The supervisor reran the reviewed fixture component `fa95f6c` on the
official Ubuntu 26.04 image with FFmpeg 8.0.1. All 12 transfer tests passed
in 47.32 seconds in a non-root, read-only, network-disabled container with
private writable fixture scratch. The historical standalone recipe was
`just check-transfer`. The current combined gate is `just check-media`,
owned by Native Worker FINALIZE for the assembled candidate.
[Preparation contract](ARCHITECTURE.md#hosted-video-preparation)

## Acceptance evidence

Each criterion in the [product checklist](product/TECHNICAL_SPECIFICATION.md#11-acceptance-criteria)
currently has status **NOT RUN**. Track each criterion with its observed
PASS, FAIL, BLOCKED or NOT RUN result, tested version and configuration,
reproduction procedure, and sanitized evidence. Keep workstation tests distinct
from live target receipts and distinguish measured results from spec targets.
The [measurements plan](MEASUREMENTS.md) covers the target resource scenarios.

The original Bookworm NAS probe produced valid AAC but no camera frames cleared
timestamp validation. The timing correction passed capture on Bookworm and
Ubuntu 24.04. Its initial Ubuntu 26.04 run failed V4L2 startup because FFmpeg 8
rejected the legacy decoder flag. A wrapper-assisted hardware probe succeeded
with the explicit argument value, and the exact reviewed FFmpeg correction
later passed component capture on Ubuntu 26.04 and 24.04 without the wrapper.
The reviewed VA-API decode component passed a short and a sustained
Bookworm probe. Its wrapper-assisted Ubuntu 26.04 hardware result remains
provisional. After acceptance, the supervising operator qualifies the exact
assembled SHA on physical Ubuntu 26.04 using production FFmpeg 8 settings
with no argument wrapper. Record the SHA, runtime, selected path, recovery,
resource observations and cleanup.
[VA-API decode qualification](NAS_DISCOVERY.md#va-api-decode-qualification)

In a separate, owner-authorized live probe on 2026-12-11, the supervising
operator verified `BotClient::send_video`. Hosted Telegram accepted a
544,839-byte synthetic MP4 with five seconds of H.264 video and mono AAC.
The probe established standalone outbound transport acceptance.

The production entry point, recorder and archive worker composition,
Telegram command and reply bridge, storage lease and spool wiring, durable
delivery, and the hardware retest remain pending. Full-service acceptance still includes target
calibration, capture and A/V behavior, playable recording and delivery,
deployment, and resource use. The supervising operator owns target validation
and readiness reporting through the existing Telegram relay, including
full-duration rollover, long-run A/V sync and five-second automatic preview
timing.
[Initial host observations](NAS_DISCOVERY.md#initial-findings)
