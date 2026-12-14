# Resource Measurements

The supervising operator measured the VA-API capture component.
Full-service benchmarks remain pending.

Use the [approved CPU budget](product/REQUIREMENTS.md#approved-cpu-budget),
the remaining [specification targets](product/TECHNICAL_SPECIFICATION.md#8-performance-requirements)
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

Use distinct timed intervals for each scenario. On the reference NAS with
12 logical CPUs, measure sustained whole-container mean CPU, including FFmpeg
and normal adapter and preview work. Compare normal 1080p30 armed monitoring
and active recording separately with a ceiling of 1.5% of total NAS CPU in
each, and the state without capture with a separate target below 0.5%.
State the sampling interval and trial duration of each comparison. Keep
frame rate, quality, persistence and resource bounds unchanged, with no
Docker CPU quotas or budget-driven frame shedding. The specification's
original CPU figures of below 0.5%, 5% and 10% for disarmed idle, armed idle
and hardware recording remain historical context. Compare disarmed RAM with
30 MiB where practical and armed RAM with 150 MiB. Verify zero attributable
armed-idle HDD video writes and subsecond detection.

For the approved preview workload, record trigger, readiness, send start
and acknowledgement separately. Require readiness within seven seconds of
trigger, send start within two seconds of readiness and acknowledgement
within 15 seconds of readiness. Use an original upload already in flight,
an empty preview queue, no rate limit, at most 5 MB of preview payload and
at least 10 Mbit/s available bandwidth. Report outage, interrupted transfer
and rate-limit timings in separate intervals.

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

## Passive service sample

A 32.01-second passive sample of the service container on `b7796ec` ran
without FFmpeg. It measured 1.42% of total NAS CPU and 30.35–30.48 MiB of
memory including cache, with no charged block writes. No active-camera
sample was taken. A separate archive-preview observation measured about 7.6%
of one core. These observations do not establish attainment of the
[approved CPU budget](product/REQUIREMENTS.md#approved-cpu-budget), which
remains pending.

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


### Ubuntu 26.04 media assembly

On 2026-12-11 the supervisor tested exact source
`dae38b5dd537f318ecb041fb0a724178cfb4d728` with Ubuntu 26.04 and FFmpeg
`7:8.0.1-3ubuntu2`. The probe image OCI manifest SHA-256 was
`22ee2fe2a2a1ff6b67f570e49bfa4f4023d6d3588c6a79bcf4baf7a46dea6746`.
CPU percentages are normalized to 12 logical CPUs. These readings cover the
capture component and its subprocesses.

| Probe | Capture and resource sample | Normalized CPU | Lifetime peak |
| --- | --- | --- | --- |
| Physical capture and decode | 12.024 seconds of capture, 5.22-second cgroup sample and three independently decoded H.264 units | 2.308% | 167.227 MiB, including the proof decoder |
| Steady physical capture | 340.057 seconds of capture, 310 samples over 322.98 seconds | 1.723% | 135.109 MiB |

The steady run peaked at 134.926 MiB in sampled memory. Monitored block-device
write counters stayed at zero during sampling. Scratch peaked at 372,736 bytes
and was empty after stop. The supervisor retained the sampled series as
`capture-component-dae38b5-resolute-hwcheck-steady-20261211T225753-cgroup.json`.
[Device and cleanup evidence](NAS_DISCOVERY.md#va-api-decode-qualification)
