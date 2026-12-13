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
for local originals.

Build the executable with the locked dependencies and select an invocation.

```bash
cargo build --release --locked
target/release/nas-surveillance --config config.local.toml
target/release/nas-surveillance --config config.local.toml --validate-config
target/release/nas-surveillance --diagnose-synthetic --output-dir "$diagnostic_parent"
```

Normal startup uses the checked store, joined runtime and shared Telegram
client. Validation checks configuration, credentials and storage without
opening SQLite. Set `diagnostic_parent` to an existing private absolute
directory for the synthetic diagnostic. Normal startup and the diagnostic
handle SIGINT and SIGTERM. Paired diagnostic acceptance and deployment
acceptance are pending. [Normal startup and shutdown](docs/ARCHITECTURE.md#normal-startup-and-shutdown)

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

## Telegram setup

For Compose, use [.env.example](.env.example) to set the host token file path.
Replace the example path with an absolute path to your protected token file.
[Compose file and permission requirements](docs/DEVELOPMENT.md#release-package-assets)

```dotenv
SURVEILLANCE_TOKEN_FILE=/etc/nas-surveillance/secrets/telegram_bot_token
```

Copy [config.example.toml](config.example.toml) to a private configuration file.
Under `[authorization]`, set `actor` to the Telegram `user_id` and `route` to
the private control `chat_id`. Add each private destination `chat_id` to
`delivery_routes`. Both lists start empty and must be populated before startup.
Replace these synthetic values with verified IDs in your private copy.

```toml
[authorization]
control = [{ actor = 1001, route = 2001 }]
delivery_routes = [3001]
```
