# NAS Discovery

**Status** · Initial discovery and short isolated container probes completed.
The accepted media component passed physical capture and decode. The normal
application image and full-service target acceptance remain pending.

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
identified. Container device grants were established in the short
probe below. Service-path permissions remain to be verified.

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
  passthrough and workload performance were investigated in the short probe
  below.
- The USB microphone enumerates mono signed 16-bit little-endian at 16 kHz.
  Host FFmpeg has no ALSA input. Direct libasound raw and plug probes
  negotiated the format but returned EIO and zero frames, including with
  concurrent video. The service needs an explicit video-only degraded state
  when audio fails. A/V synchronization remains unverified.

## Stock NAS scratch compatibility

On 2026-12-12, disposable save/load trials on stock UGOS Docker Engine
29.6.2, Compose 5.1.3, overlay2, cgroups v2 and Linux 6.18.15 verified raw
receiving config bytes, ordered DiffIDs and receiving tag/container image
identity. The daemon rejected service-level tmpfs with `noswap` at start
(records `20261212T082659-01` through `20261212T082703-01`). Stock Docker
CLI and Compose then mounted an 8,388,608-byte local-driver tmpfs volume
with copy-up disabled, mode `0700`, UID/GID `65532:65532` and live
`noswap,noexec,nodev,nosuid` under a read-only root. Scratch was empty
after stop/start. The disposable resources were removed and the six-service
baseline matched.

| Component | Receiving records | Transfer tar SHA-256 | Raw config SHA-256 |
| --- | --- | --- | --- |
| Stock CLI | `20261212T082804-01` through `20261212T082810-01` | `c00aa2460b88a11765ec5c88e2e0a2c0701d6e9fb90942396e1c24a6c5758de5` | `ee74bdcb61e88ab7e3c204e252821c332c5bdd3c4a7b8be47d74051b3e72e02d` |
| Stock Compose | `20261212T083011-01` through `20261212T083017-01` | `944008881b0952e2ff9a1346ff4aef8dd941e9bb1acf1da4b2b211ae0851a87f` | `f8c6537204291bb354edea756660a010b923bddb78ac921a140832c7b321c492` |

The accepted Compose files resolved in all four variants under stock
Compose 5.1.3, using read-only configuration access and anonymous in-memory
definitions. The private component receipts are `nas-scratch-compatibility.md`
and `nas-compatible-scratch-stock-compose-four-variants.log`. Exact receiving
image, mounts, scratch and restart acceptance remain with the supervisor
under the separately authorized NAS pilot.
[Scratch delta and HOST evidence](TESTING.md#release-package-gates) ·
[Release handoff and scratch procedures](OPERATIONS.md#compose-and-scratch)

## Container probe evidence

The supervising operator ran a short isolated probe on 2026-12-11. The
Debian Bookworm container used FFmpeg 5.1.9 with Intel iHD and ALSA support.
It ran as UID/GID 65532 with supplemental groups 44, 29 and 105 and scoped
grants for the camera, microphone PCM/control and render nodes. It had a
read-only root filesystem, no network and no added capabilities.

- Native H.264 1080p30 and 320 × 180 grayscale at 5 fps ran for five seconds
  and produced about 19.9 Mb/s. Startup needed DTS correction. A concurrent
  native-copy and raw ALSA capture failed MPEG-TS muxing on a malformed H.264
  packet. Native copy still requires timestamp, framing and closed-cut
  qualification.
- The container successfully read mono S16_LE at 16 kHz via ALSA using
  period 640 and buffer 3200. FFmpeg also encoded AAC during concurrent
  video capture. The successful container configuration resolves the
  earlier host-only EIO result for that probe setup.
- A five-second VA-API pipeline encoded H.264 at 1080p15 with a 15-frame GOP
  and zero B-frames, sampled grayscale, and encoded mono AAC at 16 kHz.
  It produced 75 video packets including five keyframes, and 80 AAC packets.
  Audio started 64 ms earlier, matching one 1,024-sample AAC frame at that
  rate. The short probe measured 0.698 CPU seconds over 5.055 elapsed seconds
  with hardware decode and encode, and 3.557 CPU seconds over 5.130 elapsed
  seconds with CPU decode and VA-API encode. Process peak RSS was 139.0 MiB
  and 152.6 MiB respectively.

The operator verified release of the camera and microphone and removal of
the disposable container and image. The figures describe individual FFmpeg
runs. Stable device-mode qualification, long-run A/V synchronization and
complete service resource acceptance remain with the supervising operator
in a separately authorized target pilot.
[Measurement method](MEASUREMENTS.md#method)

### Capture component probe and timing correction

The separate probe of the imported capture component on the NAS used Debian
Bookworm FFmpeg 5.1.9. ALSA produced valid AAC. No camera or grayscale frames
cleared timestamp validation.

The later timestamp correction (`da417cb`) passed physical capture on Debian
Bookworm with FFmpeg 5.1.9 and Ubuntu 24.04 with FFmpeg 6.1.1. Each run
produced 150 video frames and 52 grayscale frames, with 182 and 183 AAC
packets respectively. Debian Trixie with FFmpeg 7.1.6 produced AAC but
accepted no video or grayscale and reached the 300 MiB memory ceiling.
The cause of that trial's video failure remains undetermined.

#### FFmpeg input option compatibility

The initial Ubuntu 26.04 run of `da417cb` with FFmpeg 8.0.1-3ubuntu2
produced 110 AAC packets and no video or grayscale. The camera reported
`ProcessExit` on startup and all three reopens. A diagnostic retry found
that FFmpeg 8 rejected the legacy decoder flag `-flags +drop_changed`.
The value-less `-drop_changed -version` probe exited 1 and selected the
legacy path. Both `-drop_changed 1 -version` and a one-frame synthetic
transcode with the explicit value succeeded. A temporary wrapper supplied
the value to the probe and camera input and produced 150 video frames,
183 AAC packets and 52 grayscale samples on the NAS.

The supervisor subsequently tested the exact reviewed correction
(`88c1e41255933f1513608d82741445ce48ba59f5`), built with Rust 1.100.1
and run without the wrapper. Both Ubuntu 26.04 (FFmpeg 8.0.1-3ubuntu2)
and Ubuntu 24.04 (FFmpeg 6.1.1-3ubuntu5) produced 150 encoded H.264 frames
and 183 AAC units, with 51 and 53 grayscale frames respectively. The
first three H.264 units decoded independently on Ubuntu 26.04. Both runs
released devices and returned scratch use to zero at stop. The disposable
resources were removed and all six existing services stayed running.

Official minimal Ubuntu 26.04 is preferred where verified. These short
hardware probes establish component behavior.
[Acceptance evidence](TESTING.md#acceptance-evidence)

### VA-API decode qualification

The supervising operator tested the reviewed VA-API decode component
`9b7df10257788aff6733e0be4815af9749447c72` built with Rust 1.100.1 in the
qualified non-root Bookworm FFmpeg 5.1.9 container. It used Intel iHD and
the scoped V4L2, ALSA PCM/control and render nodes with the non-root identity
and supplemental groups described above. The root filesystem was read-only
and the container used private temporary scratch and no network. Capture
used H.264 at 1080p30 input and 1080p15 output.

The short probe selected `VaapiDecodeEncode` in generation 1 and produced
150 frames in ten closed GOPs, 183 AAC units and 51 grayscale samples.
Three video units decoded independently. Over 340.057 seconds of capture,
the sustained probe produced 5,040 video frames, 5,308 AAC units and 1,585
grayscale samples. The camera process exited once and recovered after one
retry to `VaapiDecodeEncode` generation 2 while audio stayed active.

The same optimized source produced 150 video frames, 183 AAC units and
51 grayscale samples in 12.023 seconds under Ubuntu 26.04 with FFmpeg
8.0.1. It selected `VaapiDecodeEncode` in generation 1. A temporary wrapper
supplied the explicit FFmpeg argument value, so this hardware combination
remains provisional. Both Bookworm probes and the wrapper-assisted run
returned scratch use to zero at stop. Sampled persistent-device write
counters stayed flat. The operator released the camera and microphone and
removed the exact disposable resources. All six existing services stayed
running. [Resource observations](MEASUREMENTS.md#va-api-capture-component)

On 2026-12-11 the supervisor tested the exact accepted media assembly
`dae38b5dd537f318ecb041fb0a724178cfb4d728` on the NAS with official Ubuntu
26.04, FFmpeg `7:8.0.1-3ubuntu2` and Intel iHD `26.1.2+dfsg1-1`, built
with Rust 1.100.1. The source passed the modern FFmpeg decoder option value
directly. The probe selected `VaapiDecodeEncode` generation 1, and its
12.024-second run captured 150 H.264 frames and 183 AAC units and decoded
three separate H.264 units. The 340.057-second run captured 5,070 H.264
frames in 338 units, 5,308 AAC units and 1,601 analysis frames with no
reported restart. Both runs released the camera and microphone, retained
and transmitted zero footage, and left all six existing cloud services
healthy after cleanup. The supervisor removed both scoped containers and
their dedicated image tag.

The normal binary, production image and full-service target acceptance
remain pending.
[Resource observations](MEASUREMENTS.md#ubuntu-2604-media-assembly) ·
[Component evidence](TESTING.md#component-evidence)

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
