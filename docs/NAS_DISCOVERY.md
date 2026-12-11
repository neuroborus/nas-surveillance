# NAS Discovery

**Status** · Initial inventory and host probes completed. Container pilot pending.

Read [NAS operations](../.agents/skills/nas-operations/SKILL.md) before
connecting. Follow [specification section 3](product/TECHNICAL_SPECIFICATION.md#3-environment-discovery).

## Read-only inventory

Use the existing SSH alias and installed tools. The following example collects
a baseline without acquiring camera or microphone media.

```bash
ssh -o BatchMode=yes nas 'uname -srmo && getconf _NPROCESSORS_ONLN'
ssh -o BatchMode=yes nas 'lsblk -o NAME,TYPE,ROTA,FSTYPE,MOUNTPOINTS && df -hT'
ssh -o BatchMode=yes nas 'sudo -n docker version && sudo -n docker compose version'
ssh -o BatchMode=yes nas 'sudo -n docker ps --format "{{.Names}} {{.Image}} {{.Status}}"'
```

Record UGOS version, kernel, CPU model and logical CPU count, memory, Docker
and Compose versions, mount type, free space and existing service/resource
conflicts. Use a scoped Docker inspect format for required mount or device
fields. A full container inspect can include secret-bearing environment
variables.

- Identify UVC/V4L2 nodes and stable names via `/dev/v4l/by-id/` when present.
  Record relevant metadata and check the selected node for existing holders.
  Where supported and safe, use `v4l2-ctl --list-devices` and
  `v4l2-ctl --device <verified-node> --list-formats-ext` to enumerate
  formats, discrete sizes and rates without starting a stream.
- Use `arecord -l` or installed equivalent to identify the webcam microphone
  or a compatible fallback, alongside device permissions and group IDs.
  Confirm audio format and sample rate in the isolated pilot if capability
  queries require opening a capture stream.
- Identify render nodes, their permissions and the installed acceleration
  tooling. Record declared VA-API / Intel Quick Sync / H.264 support
  separately from verified encoding.
- Identify candidate application mounts for HDD recordings and SSD
  state/spool. Verify filesystem, free space and applicable permissions,
  keeping existing service data and factory SSD outside candidate paths.

Missing hardware or tools are evidence. Record the exact missing capability and
the smallest proposed follow-up with its impact.

## Initial findings

Owner-side discovery verified the x86_64 Debian 12 UGOS base, kernel 6.18.15,
Intel Core i5-1235U with 12 logical CPUs, Docker 29.6.2 and Compose 5.1.3.
Existing Btrfs HDD and NVMe user volumes and Intel iHD render capability were
identified. Container device grants and service-path permissions remain open.

- For 1920 × 1080, the USB 2K HD Camera advertises 30 fps for both H.264
  and MJPEG. The supplied 1080p/15 fps default is not an advertised native
  mode. An H.264 request for 1080p/15 fps negotiated 30 fps and delivered
  89 frames in three seconds before the device was released.
- A 10-second host video-only copy probe through pipes with FFmpeg
  7.1.1-Jellyfin produced 298 timed H.264 packets and 23,131,008 bytes. The
  largest reported keyframe interval was 1.672 s. Startup produced unset or
  nonmonotonic DTS warnings. No media file, deployment or Telegram app test
  resulted from the probe. A separate generated-frame 1080p/15 fps host
  VA-API H.264 encode succeeded with the output discarded. Container
  passthrough and representative workload performance remain unverified.
- The USB microphone enumerates mono signed 16-bit little-endian at 16 kHz.
  Host FFmpeg has no ALSA input. Direct libasound raw and plug probes
  negotiated the format but returned EIO and zero frames, including with
  concurrent video. The service needs an explicit video-only degraded state
  when audio fails. A/V synchronization remains unverified.

## Isolated pilot

Plan the exact Compose project, image, mounts, node mapping, account and group
IDs, media interval and outputs, any external test destination, expected
writes, resource thresholds, cleanup, rollback and health checks for existing
services. Apply the authorization and change log rules from
[NAS operations](../.agents/skills/nas-operations/SKILL.md).

Validate target device passthrough with the selected service identity. Use
controlled test scenes and sound for capture, audio negotiation and A/V drift
checks. For available paths, compare compatible compressed pass-through,
hardware H.264 and software fallback under representative load. Verify end-to-end
playability and failure recovery along with resource use. If a probe requires
opening a stream, taking a device from another process, installing a tool,
starting a container or writing a file on the NAS, keep it in the authorized
pilot scope.

Record reported versus demonstrated capabilities, versioned commands, relevant
limits, unavailable modes and chosen fallback in [Architecture](ARCHITECTURE.md)
and [Measurements](MEASUREMENTS.md). Use sanitized summaries and no private media.
