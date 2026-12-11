# NAS Surveillance

A planned lightweight Rust service for a USB camera on UGREEN DXP8800 Plus. It
detects significant visual changes, records events with synchronized audio on
HDD, and sends a short preview and the complete event through Telegram. The
bot also controls arming and offers on-demand photos and clips.

This repository contains the specification, development workflows and local
repository checks. The application and Compose deployment are pending. Initial target discovery
is recorded. Application performance measurements are pending.

- [Reviewed requirements](docs/product/REQUIREMENTS.md)
- [Supplied specification](docs/product/TECHNICAL_SPECIFICATION.md)
- [Documentation map](docs/README.md)
- [Contributor and agent instructions](AGENTS.md)
- [Development workflow](docs/DEVELOPMENT.md)

Run `just check` with Python 3.9 or later and Git. Without Just, run
`python3 tools/check_repository.py` for the repository gate.
