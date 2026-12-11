# NAS Surveillance

A lightweight Rust service under development for a USB camera on UGREEN
DXP8800 Plus. The planned service detects significant visual changes, records
events with synchronized audio on HDD, and sends a short preview and the
complete event through Telegram. The bot will control arming and offer
on-demand photos and clips.

The Rust library implements offline arming, disarming, status,
and the media session and recording lifecycle. It includes a SQLite adapter
for [durable intent and event metadata](docs/ARCHITECTURE.md#durable-state-and-event-metadata).
The library also provides [supervised Linux capture](docs/ARCHITECTURE.md#capture-handoff)
and a [recording monitor with bounded A/V history](docs/ARCHITECTURE.md#recording-monitor).
The [hosted Telegram transport](docs/ARCHITECTURE.md#hosted-telegram-transport)
and [video preparation](docs/ARCHITECTURE.md#hosted-video-preparation) are
available for integration. Service composition, recording finalization,
Telegram command handling, storage lease and spool wiring, durable delivery,
and Compose deployment remain pending.

The library includes the V4L2 timing and FFmpeg 8 input fixes. The supervising
operator's NAS retest of the assembled Capture API and integrated service
acceptance remain pending.
[Capture component evidence](docs/NAS_DISCOVERY.md#capture-component-probe-and-timing-correction)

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
