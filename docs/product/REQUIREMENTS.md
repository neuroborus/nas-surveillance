# Reviewed Requirements

The [supplied specification](TECHNICAL_SPECIFICATION.md) is a preserved input.
Use it to identify intended outcomes, proposals and acceptance criteria.
Review feasibility and internal consistency before freezing implementation
criteria. No deviations from the supplied media or delivery outcomes have been approved.

## Requirements review

- Trace candidate scope and tests to the supplied sections. Carry forward
  concrete user-facing outcomes and hard bounds. Treat explicitly proposed
  defaults and technology suggestions as provisional until validated.
- Identify contradictions, ambiguous success criteria and missing failure
  behavior in the plan. Use actual hardware capabilities and official
  API/format documentation to resolve feasibility questions where possible.
- Record each reviewed interpretation in the owning page or plan, with the
  source clause, evidence, chosen behavior, rationale and impact on the
  acceptance checks. Use [Architecture](../ARCHITECTURE.md) for accepted
  technical choices and [Testing](../TESTING.md) for executable criteria.
- Obtain the owner's decision before changing a requirement or selecting among
  materially different user-visible outcomes. Record the approved decision and
  how it affects acceptance here or link to its maintained owner. Affected
  implementation remains blocked until resolved; independent work may proceed.

## Owner-approved interface requirement

The application must allow its external interface to be substituted. Telegram
remains the required first concrete adapter. Define typed control and result
values, media access and event delivery independently of Telegram. Keep
one fail-closed core authorization policy regardless of adapter. Exercise
core lifecycle, recording and storage independently of Telegram in local
tests, including denied control and media delivery through a fake adapter. See
[component boundaries](../ARCHITECTURE.md#replaceable-interfaces).

For §4.5 and §9, event IDs and history rows are metadata. Requesters must
supply an exact verified actor/route pair to look up events or access their
media. The service confirms availability through publication before issuing a
handle. Automatic notices and handoffs require a verified destination on the
separate delivery allowlist. Receipts match the authorized requester pair or
destination and the current attempt.

### Manual delivery retention

For §4.4, keep the same already captured payload briefly after a confirmed
retryable delivery failure. Retry requires the original verified actor and
route and a new send attempt against that payload. Delivery, terminal or
ambiguous outcomes, expiration, authorization loss, disarm and shutdown
release the media. Use bounded private temporary storage, release temporary
capture resources before send and keep retries local to the service lifetime.
Acceptance exercises retry identity and cleanup, including stalled transfer
expiry and disarm when the desired state is already disarmed.
[Manual capture bounds](../ARCHITECTURE.md#manual-capture)

## Approved camera interruption notices

For §2 and §4.5, defer an unclassified camera process exit during idle
surveillance for three seconds from the first loss in the outage. A recovery
strictly inside that window suppresses the warning and recovery pair. At the
deadline, a persistent outage becomes reportable, with a paired notice when
capture recovers. Report classified failures, including VA-API decoder
rejection, and interruptions with plausible recording impact immediately.
If retry exhaustion is observed while a warning is deferred, report failure
and subsequent recovery through the service lifecycle.
[Operations guidance](../OPERATIONS.md#run-restart-and-restore)

## Configuration interpretations

- For §6 and §9, require explicit verified actor/route pairs and a separate
  nonempty list of eligible delivery routes. Each list must contain unique,
  positive entries. A delivery destination can receive automatic media
  without being granted control permissions. The adapter verifies private
  chats at runtime.
- For §4.3 and §6, keep camera input cadence separate from output cadence
  because the target advertises 1080p30 at H.264 and MJPEG. Default to
  1080p30 for input and recording in the example, with independent 5 fps
  detection. Keep explicit lower recording rates supported. Use the detector's
  stabilization interval as the single quiet window, and reject local caps
  above 3,600 seconds at startup. Actual A/V duration, keyframe safety and
  device qualification remain media and target acceptance criteria.
- For §4.2, qualify each camera generation before admitting fresh motion.
  The first accepted valid grayscale sample starts the window on the capture
  session clock and each generation discards pending confirmation. The window
  lasts at most 2 s or the camera startup timeout, whichever is shorter.
  Before expiry, wait at least 1.4 s, clamped to the window, and require
  400 ms of stability against both the reference and preceding valid sample
  using the normal pixel and area thresholds. At expiry, waive stability
  once two valid samples from the current generation arrive within the
  configured maximum sample interval of each other. Fresh motion stays gated
  until that pair arrives. The newer sample seeds the background and later
  samples must confirm motion.
  [Detection and sensitivity](../ARCHITECTURE.md#offline-detection)
- For §4.6 and §4.7, use decimal byte ceilings for hosted video transfers,
  with 45,000,000 bytes in the example below the hosted 50 MB limit. Require
  a configured ceiling of at least 256,000 bytes. This leaves headroom over
  the nominal 200,000 bytes for a five-second MP4 at a combined 320 kb/s.
  Transfer preparation must still verify playability and actual size below
  both ceilings.
  [Bot API sendVideo](https://core.telegram.org/bots/api#sendvideo)

## Approved retention and pressure policy

For §4.3, §4.6, §4.7, §6, §9 and §10, original recordings become eligible
for expiry after the configured period from closure, 30 days by default.
The optional archive cap and writable headroom govern admission and growth.
Refusal reports typed pressure and preserves existing grants and unexpired
originals. The approved policy leaves §4.7's permission for early deletion
unused. When space returns, the future service can re-evaluate still-active
detection and continue through the existing incident and part boundaries.

Expiry closes new upload attempts. A live lease protects its file through
unwind and receipt settlement, including an on-time receipt held by contention.
Jobs still pending at original expiry record an expiry outcome and queue a
notice for each still-authorized destination. Confirmations and existing
terminal outcomes and acknowledgements survive expiry and file cleanup.
Terminal legacy spool copies are reclaimable once their leases close. Automatic
preview reclamation follows its durable deletion intent. Cleanup verifies file
ownership and records outcomes before unlinking.
[Storage behavior](../ARCHITECTURE.md#media-retention-and-cleanup)

## Automatic delivery after uncertain acceptance

For §4.6, the owner approved retrying automatic incident delivery when the
transport may have accepted a part and the application has no durable receipt.
Record an ambiguous attempt and possible duplication, then retry the same
unconfirmed part under the configured attempt and expiry limits. Revalidate
the route and media age before each send, and reuse the stable job and part
identity in captions or status. Skip parts with durable receipts. Coalesce
ambiguity warnings per job. Exhaustion, expiry or revocation is terminal and
releases that destination's preview hold so a still-eligible original can
proceed. Ambiguous on-demand sends are excluded from automatic replay.

Exactly-once Telegram delivery is unavailable. A lost receipt can lead to
one or more duplicate deliveries of the same unconfirmed part, bounded by the
attempt limit and expiry. Acceptance tests must observe the durable warning
and stable part identity when a receipt is lost.
[Delivery reliability](TECHNICAL_SPECIFICATION.md#46-delivery-reliability)

## Approved CPU budget

For §8, the owner approved a whole-container CPU objective for the reference
NAS with 12 logical CPUs. Sustained mean CPU of the whole service container
must not exceed 1.5% of total NAS CPU, measured separately during normal
1080p30 armed monitoring and during active recording. Without capture, the
separate target is below 0.5%. The budget includes FFmpeg and normal adapter
and preview work. Meet it while preserving frame rate, quality, persistence
and resource bounds, without Docker CPU quotas or budget-driven frame
shedding. The specification's original CPU figures remain as historical
context. Attainment is pending NAS measurement under the
[measurement method](../MEASUREMENTS.md#method).

## Questions to resolve in planning

| Question | Required disposition |
| --- | --- |
| Preview timing and interrupted capture | Define the latency budget at preview generation and, separately, Telegram delivery. Set the earliest valid interruption output and its handling when it is unavailable. |
| Event end and hard rollover | Clarify the relationship between inactivity and post-event footage. Demonstrate playable parts within the 60-minute media cap, including pre/post-roll and A/V continuity, under actual keyframe constraints. |
| Native device mode and audio | Establish which formats the camera and microphone produce, the viable defaults and whether selected output meets compatibility, synchronization and resource goals. |
| Authorization and media delivery | Define sender/chat authorization, delivery destinations and API behavior. |
| Queue exhaustion | Confirm full-service delivery behavior during long outages. |
| Runtime budgets | Confirm test protocol and observed performance before interpreting aspirational resource values as achieved or relaxing them. |

Use the [development workflow](../DEVELOPMENT.md#runner-workflow) to freeze
reviewed criteria. Preserve the supplied source unchanged when recording a
clarification.
