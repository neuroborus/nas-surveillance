---
name: telegram-delivery
description: Implement Telegram command and callback authorization, notifications, preview uploads and durable recording delivery.
---

# Telegram Delivery

Read the [reviewed requirements](../../../docs/product/REQUIREMENTS.md) and
[Telegram interfaces](../../../docs/product/TECHNICAL_SPECIFICATION.md#45-telegram-bot).
Confirm endpoint and method limits against current official Bot API
documentation before assigning upload sizes or fallback behavior.

- Translate Bot API updates into transport-neutral commands and verified
  actor/route inputs. Core policy governs control, media access and delivery
  regardless of adapter, with a default deny on missing or invalid principal
  and route data. Treat numeric user and chat IDs as distinct principals. Fail closed for
  missing configuration and validate the sender and chat before processing
  commands or callbacks. Revalidate each durable job's destination before
  sending; callback content and requested event IDs confer no authority.
- Separate command handling, local recording and upload workers. Persist
  automatic delivery jobs before handoff and resume them after interruption.
  Bound workers, backlog and retry policy; honor rate limit instructions.
- Stream from bounded files. Segment independently playable transport units
  with audio when available. Preserve the HDD original. Coordinate retries,
  retention and expiry before releasing a job's referenced file.
- Use durable job and part identities to avoid avoidable duplicates. Test
  ambiguous delivery after the remote accepts a request but a local receipt
  is lost. Document that exactly-once Telegram delivery is unavailable.
- Use fake transports and synthetic media in development. Live polling,
  external test uploads and status reporting require separate authorization
  for the actor, credentials and destination.
