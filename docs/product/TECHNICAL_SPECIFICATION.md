# Lightweight Home Surveillance Service — Project Specification

## 1. Problem and objectives

Implement a lightweight, self-hosted home surveillance service on a UGREEN DXP8800 Plus NAS using a USB webcam. Detect significant visual changes, record events with synchronized audio locally, and deliver a five-second preview followed by the complete event video through a Telegram bot. Allow remote arming/disarming and on-demand photo or five-second video capture with audio.

**Lightweight operation is a primary requirement:** minimize CPU, RAM, disk activity, network traffic, dependencies and operational complexity. Preserve reliability and detection sensitivity. No AI, object recognition, or machine learning is required.

## 2. Technical constraints

- Primary language: Rust.
- Target: Linux / UGOS Pro / x86-64; Docker Compose deployment.
- USB camera via V4L2 and microphone via ALSA or a compatible Linux audio interface; local event recordings on HDD.
- Prefer a single container and modular monolith; no external database service, Redis, broker, mandatory web interface, or public inbound ports.
- No mandatory OpenCV dependency. FFmpeg, GStreamer or native libraries may be used where justified by measurable efficiency or compatibility.
- Prefer native compressed camera streams and hardware acceleration where beneficial.

## 3. Environment discovery

Before implementation, inspect the repository and NAS: OS/kernel, CPU, V4L2 devices, camera formats/resolutions/frame rates, microphone availability and supported audio formats, compressed stream support, VA-API/Intel Quick Sync availability, Docker device passthrough, persistent HDD/SSD volumes, and existing services/resource conflicts. Choose the simplest efficient compatible pipeline. Document decisions and limitations.

Do not modify existing services, storage pools, system partitions, unrelated containers, firewall or network configuration without explicit authorization.

## 4. Functional requirements

### 4.1 Surveillance lifecycle

States: `DISARMED`, `INITIALIZING`, `ARMED`, `RECORDING`, `ERROR`.

- Telegram bot remains available in all states.
- Persist desired armed/disarmed state across application and NAS restarts; distinguish desired state from actual operational status.
- Disarming stops acquisition, finalizes any active recording and releases camera, microphone, detector, encoders and audio/video buffers. Already queued event uploads may finish independently.
- Camera failures trigger bounded recovery attempts with backoff and notifications.
- Initialization must calibrate the background without unnecessary startup delay; document the calibration interval.

### 4.2 Significant visual change detection

Implement a deterministic, lightweight detector in Rust using reduced-resolution grayscale frames, frame differencing, adaptive background modeling, spatial noise filtering and temporal filtering. Use configurable change magnitude, affected area, confirmation and adaptation thresholds. Reuse preallocated buffers and avoid redundant copies.

| Event | Expected behavior |
|---|---|
| Gradual natural environmental changes, e.g. sunrise/sunset | Ignore |
| Minor sensor noise or exposure fluctuations | Ignore |
| Significant rapid illumination changes | Record |
| Moving objects or people | Record |
| Door opening/closing or object displacement | Record |
| Camera displacement or significant lens obstruction | Record |
| Camera disconnection | Notify |

These are examples, not separate classifiers. Do not explicitly suppress significant global brightness changes. The system detects relevant visual changes regardless of cause; prioritize sensitivity over aggressive false-positive suppression. No guarantee of perfect detection or physical distance estimation is assumed.

After a scene stabilizes, finish the event and allow the background to adapt, rather than recording indefinitely because the scene differs from its original state. Expose lightweight diagnostic metrics. Validate against representative fixtures.

### 4.3 Automatic event recording

While armed, maintain a bounded in-memory circular audio/video buffer. Do not continuously write video to HDD while idle.

1. On event detection, assign a unique event ID and start persistent recording, including available pre-event footage.
2. Capture and enqueue a preview containing the first five seconds following detection (or available footage if interrupted sooner).
3. Send the preview promptly, without waiting for the event to finish; network operations must not block acquisition or recording.
4. Continue recording while significant activity persists, merging short gaps into the same event.
5. Finalize after the configured inactivity interval or upon reaching the hard 60-minute recording limit, whichever occurs first; include the post-event interval only within that limit.
6. Store the complete original recording on HDD and enqueue it for Telegram delivery.
7. Return to armed monitoring.

Use a crash-resilient recording strategy, correct timestamps and keyframe handling. Interrupted recordings should remain recoverable whenever technically possible. No individual local recording may exceed 60 minutes, including pre-event and post-event footage. If activity continues at the limit, finalize and enqueue the current recording and immediately start a new recording without an intentional gap. Associate consecutive recordings with the same incident ID. Telegram upload segmentation is independent of this local recording limit. Handle keyframes and timestamps without exceeding the duration cap.

Record synchronized microphone audio in automatic recordings, pre-event buffers, Telegram previews, and manual five-second clips. Prefer the webcam microphone if available. Use a lightweight Telegram-compatible audio codec (e.g. AAC-LC mono). Audio does not trigger automatic recording; detection remains visual only. If the microphone is unavailable or fails, continue video recording and report the degraded state rather than silently omitting audio.

| Parameter | Initial default |
|---|---|
| Recording resolution | 1920 × 1080 |
| Recording frame rate | 15 FPS |
| Analysis resolution | 320 × 180 |
| Analysis frequency | 5 FPS |
| Pre-event buffer | 3 seconds |
| Preview | 5 seconds |
| Post-event inactivity interval | 10 seconds |
| Video | MP4 / H.264 |
| Audio | Enabled (AAC-LC mono) |
| Maximum individual recording duration | 60 minutes (hard limit) |

All parameters must be configurable within the hard 60-minute recording limit. Validate camera compatibility and document any fallback.

### 4.4 On-demand camera capture

Authorized users must be able to request a current photo or a five-second video independently of the surveillance state, through commands and inline buttons.

- `/snapshot`: capture and send a current photo.
- `/clip`: capture and send a five-second video with audio.
- When armed, reuse the existing camera pipeline; do not interrupt ongoing event recording.
- When disarmed, temporarily initialize the camera, allow necessary stabilization, capture the requested media and release camera, microphone and audio/video processing resources immediately after capture.
- Manual captures must not change the desired armed/disarmed state or activate automatic surveillance.
- Use configured capture resolution; send the result directly via Telegram.
- Avoid permanent HDD storage of manually requested media. Use bounded temporary storage or memory; release temporary resources after delivery or expiration.
- Serialize or bound concurrent capture requests; report capture failures clearly.

### 4.5 Telegram bot

Use long polling; no public inbound ports required. Restrict commands, callback queries and delivery destinations to explicitly authorized Telegram user/chat IDs. Never expose recordings to unauthorized users.

| Command | Purpose |
|---|---|
| `/start` | Main control menu |
| `/arm` | Enable surveillance |
| `/disarm` | Disable surveillance |
| `/status` | Current system status |
| `/snapshot` | On-demand photo |
| `/clip` | On-demand five-second video |
| `/events` | Recent recorded events |
| `/help` | Available commands |

Provide inline buttons for primary operations. Status includes surveillance state, camera and microphone availability, recording state, available storage, pending uploads, last event and uptime.

Event notifications include event ID, timestamp, preview, complete recording after finalization and total duration. Notify about camera or microphone disconnection/recovery, initialization or recording failure, insufficient storage, application restart and persistent delivery failure when connectivity permits.

### 4.6 Delivery reliability

- Isolate Telegram delivery from acquisition/detection/recording.
- Persistent queue for automatic event videos; recover pending jobs after restarts and network interruptions.
- Bounded concurrency, exponential backoff, configurable retry policy, rate-limit handling and duplicate-resistant delivery. Document that exactly-once Telegram delivery cannot be guaranteed.
- Respect actual Telegram API upload limits; split oversized videos into independently playable segments without degrading or deleting the local original.
- Stream file uploads rather than loading complete videos into RAM.
- Local recording must continue during internet outages.

### 4.7 Local storage and retention

Store complete automatic event recordings on the NAS HDD volume for **30 days** by default. Automatically delete expired recordings and associated metadata; retention may be configurable. Earlier deletion is permitted only to prevent storage exhaustion, with user notification and a documented cleanup policy. Do not delete unrelated files. Do not permanently retain separate preview files.

Use a configurable archive size ceiling (optional/unset by default so it does not unnecessarily shorten retention) and minimum free space. Perform periodic cleanup with minimal disk activity. Protect active recordings and coordinate cleanup with pending uploads; document expiration behavior.

Suggested layout:

```text
data/
├── recordings/YYYY/MM/DD/EVENT_ID_PART.mp4
├── state/surveillance.db
└── spool/
```

SQLite may store event metadata, desired surveillance state and delivery queue. Do not store video blobs in SQLite. Prefer an available SSD volume for frequently updated state and temporary spool; store complete event recordings on HDD. Do not use the internal UGOS system SSD for application data. Avoid unnecessary HDD access when idle.

## 5. Video pipeline and lightweight operation

Evaluate actual camera capabilities in this preference order:

1. Reuse compatible compressed camera video without unnecessary transcoding.
2. Use hardware-accelerated H.264 encoding if measurably beneficial.
3. Fall back to efficient software encoding when necessary.

Use compressed circular buffers when practical, bounded by duration and bytes. Avoid redundant decoding/encoding. Isolate processing stages using bounded queues and explicit backpressure/drop policies. Never silently lose recorded footage due to delivery congestion.

When disarmed, ideally only the lightweight Rust bot/control process remains running. No continuous camera or microphone acquisition, encoding, detection or audio/video buffers. Avoid busy waiting, unnecessary workers/subprocesses, excessive logs, frequent persistent writes and extra services. Prefer reusable buffers and existing streams. Do not add abstractions for hypothetical future requirements.

Measure the complete container, including subprocesses, not only the Rust process. Optimize measured bottlenecks rather than prematurely optimizing theoretical ones.

## 6. Configuration

Provide a documented TOML configuration and validate it at startup. Initial values below are proposed defaults to be tested on actual hardware, not fixed algorithm constants.

```toml
[camera]
device = "/dev/video0"
width = 1920
height = 1080
fps = 15

[detection]
width = 320
height = 180
fps = 5
pixel_difference_threshold = 20
motion_area_percent = 2.0
confirmation_frames = 2
background_adaptation_seconds = 30

[recording]
codec = "h264"
encoder = "auto"
bitrate_kbps = 2000
pre_event_seconds = 3
preview_seconds = 5
post_event_seconds = 10
max_recording_seconds = 3600
audio_enabled = true
audio_codec = "aac"
audio_channels = 1
audio_bitrate_kbps = 64

[storage]
recordings_path = "/data/recordings"
state_path = "/data/state"
retention_days = 30
# max_storage_gb = 50 # optional; disabled by default
min_free_space_gb = 10

[telegram]
allowed_user_ids = []
upload_max_size_mb = 45
max_concurrent_uploads = 1

[logging]
level = "info"
```

Telegram bot tokens must be supplied through environment variables or Docker secrets; never committed or logged. Include configuration for the microphone device, authorized delivery destinations, retry policies and bounded buffers. Reject recording duration values above 3600 seconds.

## 7. Architecture

Suggested modules: `config`, `camera`, `detection`, `encoding`, `buffer`, `recording`, `storage`, `telegram`, `delivery`, `diagnostics`, `orchestrator`.

Suggested technologies: Tokio, V4L2, FFmpeg/GStreamer if required, teloxide, Serde/TOML, SQLite, tracing. Alternatives are acceptable when justified by efficiency or simplicity.

Provide `Cargo.toml`, `Cargo.lock`, `Dockerfile`, `docker-compose.yml`, `config.example.toml`, `.env.example`, `README.md`, and automated tests/fixtures. Prefer a modular monolith with clear ownership and minimal dependencies.

## 8. Performance requirements

Initial targets for one camera on the actual NAS (not measured results):

| Metric | Target |
|---|---|
| Disarmed CPU | Below 0.5% of total NAS CPU |
| Disarmed RAM | Below 30 MiB where practical |
| Armed idle CPU | Below 5% of total NAS CPU |
| Recording CPU | Below 10% with hardware acceleration |
| Armed RAM | Below 150 MiB |
| Idle HDD video writes | Zero |
| Detection latency | Below 1 second |
| Preview generation | Shortly after first 5 seconds |
| Unbounded memory growth | None |

Benchmark disarmed, armed idle, active recording, upload, manual photo and manual five-second clip scenarios. Measure CPU, RAM, disk writes, latency, extended-operation memory stability, hardware/software encoding and network outage behavior. Clearly define CPU measurement normalization. Report actual results, limitations and optimizations; do not claim untested targets are achieved.

## 9. Security and privacy

- Numeric Telegram user/chat allowlist; fail closed if authorization is not configured.
- No public inbound ports or privileged container; grant only required camera/microphone/acceleration devices and filesystem access.
- Run as non-root where supported; protect secrets, state and recordings.
- Audio enabled by default for recordings and video clips; no audio capture while disarmed except during an explicitly authorized video capture. Document audio privacy implications.
- Camera and microphone released while disarmed except during explicitly authorized manual capture.
- No unsolicited new media capture while disarmed. Previously queued automatic event uploads may finish.
- Document that Telegram delivery transfers recordings outside local storage.

## 10. Testing

**Unit:** frame differencing, adaptive background, noise filtering, thresholds, event lifecycle, circular buffers, configuration validation, retention, authorization and state transitions.

**Integration:** camera initialization/disconnection/reconnection, recording finalization, synchronized audio, microphone failure and recovery, hard 60-minute rollover with sustained activity, preview extraction, manual photo/clip in both surveillance states, manual capture during active recording, network interruptions, persistent queue, restart during recording/upload, storage exhaustion, unauthorized commands.

**Visual fixtures:** static scenes, gradual environmental changes, sensor noise, abrupt illumination changes, moving objects, scene composition changes, displacement, obstruction and repeated activity with short gaps. Detector must be testable without a physical camera.

**Performance:** benchmark all scenarios in section 8 and document reproducible methodology. Test prolonged recording, idle operation and network outages.

## 11. Acceptance criteria

- [ ] Rust service runs on target NAS through Docker Compose.
- [ ] Camera accessible with least-privilege device passthrough.
- [ ] Telegram arming/disarming works and desired state survives restarts.
- [ ] Disarming releases camera, microphone and audio/video processing resources.
- [ ] Significant changes trigger recording; gradual insignificant changes do not routinely trigger it.
- [ ] Significant rapid global brightness changes trigger recording.
- [ ] First five seconds delivered promptly; complete event delivered after finalization.
- [ ] Complete original event recordings stored on HDD with 30-day default retention and automatic cleanup.
- [ ] Automatic recordings, previews and manual video clips contain synchronized audio when the microphone is available.
- [ ] No individual recording exceeds 60 minutes; sustained activity rolls over into consecutive recordings without an intentional gap.
- [ ] Oversized videos delivered as playable segments with audio.
- [ ] Manual photo and five-second clip available via commands and buttons in both armed and disarmed modes, without changing surveillance state or interrupting recording.
- [ ] Manual capture resources released; no unnecessary permanent copies.
- [ ] Recording continues during Telegram/network outages; pending automatic uploads survive restart.
- [ ] Camera failures detected, reported and automatically recovered where possible.
- [ ] No continuous HDD video writes during idle monitoring.
- [ ] Storage limits and retention work correctly.
- [ ] Unauthorized users cannot control or receive media from the bot.
- [ ] Resource consumption measured for every required scenario and documented.
- [ ] Deployment reproducible; existing NAS services unaffected.

## 12. Definition of Done

Production-ready Rust application; reproducible Docker image and Compose configuration; example configuration; automated tests; measured performance report; installation, Telegram setup, operation, troubleshooting and recovery documentation; successful isolated deployment and validation on target NAS; no committed credentials or undocumented system modifications.

## 13. Implementation workflow and boundaries

1. Inspect repository and NAS environment.
2. Identify optimal compatible video pipeline and document architectural decisions.
3. Implement camera acquisition, detection, buffering and recording.
4. Implement Telegram controls, manual capture and persistent delivery.
5. Implement retention, storage safeguards and recovery.
6. Add automated tests and fixtures.
7. Deploy an isolated test instance; measure and optimize resource consumption.
8. Validate acceptance criteria and prepare deployment documentation.

Do not introduce unrelated NAS changes. Do not push commits, create pull requests or perform destructive Git operations without explicit authorization. Report blockers, unsupported hardware, deviations, resource measurements and unresolved acceptance criteria.

## 14. Engineering principles

Reliability, lightweight operation and simplicity take precedence over additional features. Prioritize detection sensitivity, bounded resource consumption, local recording independent of connectivity, explicit failure handling, measurable efficiency and minimal operational dependencies. This is a visual change surveillance service, not an intelligent object recognition platform. Do not expand scope without approval.
