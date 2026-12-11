# Resource Measurements

The supervising operator measured the VA-API capture component.
Full-service benchmarks remain pending.

Use the [specification targets](product/TECHNICAL_SPECIFICATION.md#8-performance-requirements)
and the approved isolated pilot in [NAS discovery](NAS_DISCOVERY.md#isolated-pilot).

## Method

- Identify the revision, image digest, build profile, host/kernel/Compose
  versions, device modes, encoder settings, mounted volume classes, and
  mock or approved live Telegram endpoint. Record baseline load and logical
  CPU count of the NAS, container resource limits and sibling service state.
- Measure the complete service cgroup including any media subprocesses.
  Where cgroup v2 is available, sample `cpu.stat`, `memory.current`,
  `memory.peak` if supported, and `io.stat`. Record the actual sampling
  tool, units and its overhead. If using another backend, state what its
  metrics account for and whether they are comparable.
- Report total-NAS CPU percentage as
  `100 × change in CPU time / (elapsed wall time × NAS logical CPUs)` with
  both times in the same units. If a tool reports a percentage per core,
  disclose the conversion. Use MiB for memory and declare whether cache
  is included.
- Use scoped recording-path or HDD-side I/O evidence to distinguish zero
  idle HDD video writes from incidental log, state or SSD activity. Record
  start/end counters, initial warm-up, sampling interval and trial duration.
  Repeat with the same test scenes and settings.
- Mark controlled stimulus, detector trigger, first usable preview,
  delivery completion and original finalization on a common monotonic
  timeline. Report detection and preview-generation latency separately from
  network delivery. Check A/V sync and part durations from synthetic output.
- Compare native compression, hardware encoding and software encoding where
  available under equivalent capture and recording workload. Keep any
  mode that cannot be tested marked with the reason. Monitor long armed
  idle, sustained recording through rollover, and outage/recovery for
  growth in memory, descriptors, spool and durable queue.

## Required scenarios

| Scenario | Exercise |
| --- | --- |
| Disarmed idle | Bot available with media pipeline released |
| Armed idle | Representative static scene and zero video writes to HDD |
| Active recording | Representative visual changes with audio, then sustained change through rollover |
| Upload | Preview and finalized recording delivery, including file segmentation when needed |
| Manual photo | Armed and disarmed requests, including balance of setup and release |
| Manual five-second clip | Armed and disarmed requests with audio, plus concurrent recording |
| Outage and recovery | Local continuity, queue persistence across restart, bounded backlog and retries |

Record CPU, memory, disk writes and applicable latency for every scenario.
Use timestamps, units, sample counts, observed peaks and actual limitations
in reports. Retain sanitized reproduction commands and outcomes here or
link a maintained dated report as reproducible evidence becomes available.

## VA-API capture component

The exact reviewed source was
`9b7df10257788aff6733e0be4815af9749447c72`, built with Rust 1.100.1.
The non-root probes ran with H.264 at 1080p30 input, VA-API decode and encode
at 1080p15 output, grayscale sampling and simultaneous AAC capture.
CPU percentages are normalized to the whole NAS. Memory peaks are
container-lifetime cgroup readings.
[Device and cleanup evidence](NAS_DISCOVERY.md#va-api-decode-qualification)

The Bookworm FFmpeg 5.1.9 timing baseline `da417cbe` used CPU decode and
VA-API encode with simultaneous AAC. The short probe produced 150 video
frames, 182 AAC packets and 52 grayscale samples. It measured 6.619%
normalized NAS CPU over a five-second capture cgroup sample and a lifetime
peak of 95.461 MiB. An earlier standalone Bookworm VA-API decode and encode
trial measured 1.15% normalized NAS CPU for the FFmpeg process over 5.055
seconds.

| Probe | Capture and resource sample | Normalized CPU | Lifetime peak |
| --- | --- | --- | --- |
| Bookworm FFmpeg 5.1.9 short decode proof | 150 video frames, including three independently decoded units | 2.209% | 140.949 MiB, including the temporary proof decode |
| Bookworm FFmpeg 5.1.9 sustained capture | 340.057 seconds of capture, 310 cgroup samples over 322.93 seconds | 1.611% | 122.773 MiB |
| Ubuntu 26.04 FFmpeg 8.0.1, provisional wrapper-assisted result | 12.023 seconds, 150 video frames | 1.745% | 137.496 MiB |

During the sustained probe, the camera recovered after one retry while audio
stayed active. The early steady median was 113.523 MiB. Memory dipped around
the restart, then settled at a higher level. In the final minute the median
was 120.768 MiB and the peak was 121.195 MiB. The observation window leaves
longer-run memory behavior and full-service resource use open. Sampled
persistent-device write counters stayed flat across all three runs and
scratch returned to zero at stop.

The operator recorded the short proof under
`20261211T215328-01`, `20261211T215341-01` and `20261211T215343-01`,
the sustained probe under
`20261211T215401-01`, `20261211T215942-01` and `20261211T215943-01`,
and the wrapper-assisted run under
`20261211T220040-01`, `20261211T220053-01` and `20261211T220054-01`.
