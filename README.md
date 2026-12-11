# NAS Surveillance

A lightweight Rust service under development for a USB camera on UGREEN
DXP8800 Plus. The planned service detects significant visual changes, records
events with synchronized audio on HDD, and sends a short preview and the
complete event through Telegram. The bot will control arming and offer
on-demand photos and clips.

The Rust library provides a [typed service coordinator](docs/ARCHITECTURE.md#service-coordinator)
for arming, disarming, status and media lifecycle. Its authorized control
port supports [event history and media handoff](docs/ARCHITECTURE.md#replaceable-interfaces)
and [manual photos and five-second clips](docs/ARCHITECTURE.md#manual-capture).
It uses SQLite for
[durable intent and event metadata](docs/ARCHITECTURE.md#durable-state-and-event-metadata)
and supervises [Linux capture](docs/ARCHITECTURE.md#capture-handoff).
The library includes a [recording monitor](docs/ARCHITECTURE.md#recording-monitor)
with bounded A/V history and [incident staging](docs/ARCHITECTURE.md#incident-staging)
for closed media units and [recoverable MP4 publication](docs/ARCHITECTURE.md#original-publication)
for local originals. The [hosted Telegram transport](docs/ARCHITECTURE.md#hosted-telegram-transport)
and [video preparation](docs/ARCHITECTURE.md#hosted-video-preparation) are
available for integration. The production entry point, recorder and archive
worker wiring, Telegram command and reply bridge, storage delivery integration,
and Compose deployment remain pending.

Capture combines the V4L2 timing and FFmpeg 8 input fixes with VA-API H.264
decode and encode. The supervising operator's physical Ubuntu 26.04
qualification of the accepted assembly and full-service acceptance remain
pending. [Capture component evidence](docs/NAS_DISCOVERY.md#va-api-decode-qualification)

Startup settings and secret loading are available in the library. See the
[configuration instructions](docs/ARCHITECTURE.md#startup-configuration).
Application performance measurements are pending.

- [Reviewed requirements](docs/product/REQUIREMENTS.md)
- [Supplied specification](docs/product/TECHNICAL_SPECIFICATION.md)
- [Documentation map](docs/README.md)
- [Contributor and agent instructions](AGENTS.md)
- [Development workflow](docs/DEVELOPMENT.md)

Run `CARGO_NET_OFFLINE=true just check` with the
[local gate prerequisites](docs/TESTING.md#local-gates) installed. The
[synthetic media gate](docs/TESTING.md#synthetic-media-gate) runs separately.
