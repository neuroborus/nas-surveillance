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

## Configuration interpretations

- For §6 and §9, require explicit verified actor/route pairs and a separate
  nonempty list of eligible delivery routes. Each list must contain unique,
  positive entries. A delivery destination can receive automatic media
  without being granted control permissions. The adapter verifies private
  chats at runtime.
- For §4.3 and §6, keep camera input cadence separate from output cadence
  because the target advertises 1080p30 at H.264 and MJPEG. Default to
  1080p30 input and 1080p15 output in the example, use the detector's
  stabilization interval as the single quiet window, and reject local caps
  above 3,600 seconds at startup. Actual A/V duration, keyframe safety and
  device qualification remain media and target acceptance criteria.
- For §4.6 and §4.7, use decimal byte ceilings for hosted video transfers,
  with 45,000,000 bytes in the example below the hosted 50 MB limit. Require
  a configured ceiling of at least 256,000 bytes. This leaves headroom over
  the nominal 200,000 bytes for a five-second MP4 at a combined 320 kb/s.
  Transfer preparation must still verify playability and actual size below
  both ceilings. Keep 30-day archive retention by default and the archive
  size cap optional.
  Configuration validation does not establish runtime enforcement.
  [Bot API sendVideo](https://core.telegram.org/bots/api#sendvideo)

## Questions to resolve in planning

| Question | Required disposition |
| --- | --- |
| Preview timing and interrupted capture | Define the latency budget at preview generation and, separately, Telegram delivery. Set the earliest valid interruption output and its handling when it is unavailable. |
| Event end and hard rollover | Clarify the relationship between inactivity and post-event footage. Demonstrate playable parts within the 60-minute media cap, including pre/post-roll and A/V continuity, under actual keyframe constraints. |
| Native device mode and audio | Establish which formats the camera and microphone produce, the viable defaults and whether selected output meets compatibility, synchronization and resource goals. |
| Authorization and media delivery | Define sender/chat authorization, delivery destinations and API behavior. Resolve retention versus pending automatic uploads. |
| Queue/storage exhaustion | Specify observable behavior and limits during long outages and storage pressure while preserving local originals and protecting active files. |
| Runtime budgets | Confirm test protocol and observed performance before interpreting aspirational resource values as achieved or relaxing them. |

Use the [development workflow](../DEVELOPMENT.md#runner-workflow) to freeze
reviewed criteria. Preserve the supplied source unchanged when recording a
clarification.
