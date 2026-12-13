# NAS Surveillance

A Rust surveillance service for a USB camera on UGREEN DXP8800 Plus. It
detects significant visual changes, records synchronized audio and video on
HDD, and uses Telegram for previews, complete events and on-demand media.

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

Follow the [release operations guide](docs/OPERATIONS.md) for the locked
build, CLI invocations, deployment and supervisor acceptance. Full-service
acceptance remains pending. [Acceptance ledger](docs/TESTING.md#acceptance-evidence)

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
Under `[authorization]`, grant control to each exact pair of Telegram
`user_id` (`actor`) and private `chat_id` (`route`). List the private chats
for automatic delivery separately in `delivery_routes`. The app verifies
these delivery chats, and a delivery entry alone grants no control.
Both lists start empty and must be populated before startup. Replace these
synthetic values with verified IDs in your private copy.

```toml
[authorization]
control = [{ actor = 1001, route = 2001 }]
delivery_routes = [3001]
```

Use `/start` for the control keyboard and `/help` for command descriptions.
`/disarm` disables automatic surveillance and cancels active manual work.
Authorized users can still request `/status` and start a new `/snapshot` or
`/clip` while disarmed.
