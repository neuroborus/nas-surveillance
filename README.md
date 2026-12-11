# NAS Surveillance

A lightweight Rust service under development for a USB camera on UGREEN
DXP8800 Plus. The planned service detects significant visual changes, records
events with synchronized audio on HDD, and sends a short preview and the
complete event through Telegram. The bot will control arming and offer
on-demand photos and clips.

The Rust library implements offline arming, disarming, status,
and the media session and recording lifecycle. It includes a SQLite adapter
for [durable intent and event metadata](docs/ARCHITECTURE.md#durable-state-and-event-metadata).
The service executable, media and Telegram adapters, and Compose deployment
are pending. Startup settings and secret loading are available in the
library. See the [configuration instructions](docs/ARCHITECTURE.md#startup-configuration).
Initial target discovery is recorded.
Application performance measurements are pending.

- [Reviewed requirements](docs/product/REQUIREMENTS.md)
- [Supplied specification](docs/product/TECHNICAL_SPECIFICATION.md)
- [Documentation map](docs/README.md)
- [Contributor and agent instructions](AGENTS.md)
- [Development workflow](docs/DEVELOPMENT.md)

Run `CARGO_NET_OFFLINE=true just check` with the
[local gate prerequisites](docs/TESTING.md#local-gates) installed.
