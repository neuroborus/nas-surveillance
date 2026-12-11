---
name: media-pipeline
description: Design and verify camera and audio capture, visual detection, buffering, encoding and playable event recording.
---

# Media Pipeline

Read the [reviewed requirements](../../../docs/product/REQUIREMENTS.md),
[media decisions](../../../docs/ARCHITECTURE.md#decisions-requiring-evidence)
and [measurement method](../../../docs/MEASUREMENTS.md#method).

- Inventory safe device capabilities first. Compare native compressed video,
  measured hardware H.264 and software fallback under equivalent workload.
  Verify timestamps, stream compatibility and independent decoding before
  choosing pass-through. A listed hardware mode alone proves no encoding path.
- Keep detector input reduced grayscale and visual-only. Bound the sample rate
  and memory, reuse buffers and fixture-test global rapid brightness changes,
  gradual drift, noise and the adaptation path after a significant change.
- Bound pre-roll in elapsed time and bytes. Use a common monotonic clock and
  measure A/V drift. Keep audio degradation explicit; isolate slow muxing and
  delivery from acquisition.
- Account for **all** included media time in the local duration cap, including
  pre-roll and post-roll. Exercise sparse keyframes, actual playback of each
  part, sustained rollover continuity and interrupted mux recovery. Verify
  independently playable upload parts separately from original rollover.
- Make the preview ready promptly after its own capture window. Verify
  shared capture during events and resource release following disarm and
  disarmed manual requests.
- Use synthetic input for workstation tests. Follow
  [NAS operations](../nas-operations/SKILL.md) for any live probe.
