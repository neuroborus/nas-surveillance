# Resource Measurements

**Status** · No application benchmarks have been run.
[Initial host probes](NAS_DISCOVERY.md#initial-findings) established candidate
capabilities and limitations.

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
