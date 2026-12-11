# Architecture

## Status

The dependency-free Rust library models offline control and lifecycle
transitions. The executable, storage, media and Telegram adapters are pending.
Target discovery has begun. Deployment and application performance remain
unverified. [Initial target discovery](NAS_DISCOVERY.md#initial-findings)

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

## Offline lifecycle

`Orchestrator` accepts restored desired intent at startup and requests
acquisition when it starts armed. It tracks desired intent, actual lifecycle
state and reported adapter availability independently. `ARM`, `DISARM` and
status share the same authorization policy for verified actor and route pairs.

The core returns a typed intent write for a state change. It allows one write
at a time and returns busy for another authorized `ARM` or `DISARM` while the
write is pending. Status remains available. A matching storage success applies
the new intent, produces an acknowledgement and returns any media effect due.
The storage adapter must preserve the previous stored value on failure.
Durable storage and the runtime that dispatches these effects are pending.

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

Device I/O, retry scheduling, output and event metadata, manual capture, media
lookup and event delivery contracts are pending. Recording operation identifiers
are local to an orchestrator instance. Durable event identity and playable media
remain recorder and storage work.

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
| Storage and state | Confirmed HDD/SSD mounts, ownership and isolation, durable state/queue choice, retention coordination and cleanup/recovery policy |
| Telegram delivery | Verified API limits for the chosen endpoint and method, retry/expiration behavior and playable upload segments |
| Deployable defaults | Validated resolution, capture cadence, detector calibration interval, camera and microphone fallback, and [resource measurements](MEASUREMENTS.md) |

Update this page as decisions are verified, retaining the rationale and links to
evidence. Operational acceptance follows [testing](TESTING.md).
