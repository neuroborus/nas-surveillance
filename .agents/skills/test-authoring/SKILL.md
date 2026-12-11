---
name: test-authoring
description: Design offline behavioral regression tests and distinguish local validation, target experiments and operational acceptance.
---

# Test Authoring

Read [testing](../../../docs/TESTING.md) and
[reviewed requirements](../../../docs/product/REQUIREMENTS.md) for the
affected behavior. Test observable outcomes at the narrowest boundary that
would fail on a regression.

- Use deterministic generated frames and audio, temporary directories, fake
  clocks, and substituted Telegram/device adapters where useful. Cover failure,
  restart or cancellation at durable or device boundaries. Prefer controlled
  time over sleeps.
- Drive core lifecycle, recording and storage with an offline substitute for
  Telegram. Exercise authorization with fake and Telegram adapters. Verify
  absent, invalid and unauthorized actors or routes cannot issue commands,
  access event media, or receive delivery. Assert the denied requests have no
  corresponding side effects.
- Exercise happy and failure paths through public entry points where behavior
  crosses modules. Retain the full-duration target test where simulated time
  cannot establish actual muxed duration, drift or continuity.
- Keep workstation validations runnable without hardware, live credentials
  or network side effects. Keep host or external tests explicitly scoped and
  independently reproducible.
- Use the [measurement method](../../../docs/MEASUREMENTS.md#method) for
  target benchmarks. Capture versioned commands, actual units and sanitized
  evidence. Report FAIL, BLOCKED or NOT RUN where applicable.
