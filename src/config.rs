//! Startup configuration. Loading it opens only the TOML and optional secret file.

use std::{
    collections::HashSet,
    env,
    ffi::OsString,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::unix::{fs::OpenOptionsExt, fs::PermissionsExt},
    path::{Component, Path, PathBuf},
    time::Duration,
};

use serde::Deserialize;

use crate::{
    detection::DetectorConfig,
    orchestrator::{ActorId, RouteId},
};

const MAX_CONFIG_BYTES: usize = 64 * 1024;
const MAX_TOKEN_BYTES: usize = 256;
pub(crate) const PREVIEW_SECONDS: u32 = 5;
pub const MAX_RECORDING_SECONDS: u32 = 3_600;
pub const HOSTED_VIDEO_LIMIT_BYTES: u64 = 50_000_000;
pub(crate) const MAX_ARCHIVE_WORKERS: u32 = 8;
const MIN_VIDEO_CEILING_BYTES: u64 = 256_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    ReadSettings,
    InvalidToml,
    Invalid(&'static str),
    TokenSource,
    SecretFile,
    InvalidToken,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadSettings => formatter.write_str("cannot read bounded UTF-8 settings file"),
            Self::InvalidToml => formatter.write_str("invalid TOML or unexpected settings fields"),
            Self::Invalid(section) => write!(formatter, "invalid settings for {section}"),
            Self::TokenSource => formatter
                .write_str("set exactly one of TELEGRAM_BOT_TOKEN or TELEGRAM_BOT_TOKEN_FILE"),
            Self::SecretFile => formatter.write_str("cannot read protected bot token file"),
            Self::InvalidToken => formatter.write_str("invalid bot token"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Settings and credentials that passed the startup boundary.
pub struct StartupConfig {
    settings: Settings,
    telegram_token: BotToken,
}

impl StartupConfig {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let input = open_regular(path)
            .and_then(|file| read_bounded(file, MAX_CONFIG_BYTES))
            .map_err(|_| ConfigError::ReadSettings)?;
        let settings = Settings::parse(&input)?;
        let telegram_token = BotToken::from_sources(
            env::var_os("TELEGRAM_BOT_TOKEN"),
            env::var_os("TELEGRAM_BOT_TOKEN_FILE"),
        )?;
        Ok(Self {
            settings,
            telegram_token,
        })
    }

    pub(crate) fn into_parts(self) -> (Settings, BotToken) {
        (self.settings, self.telegram_token)
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    pub fn telegram_token(&self) -> &BotToken {
        &self.telegram_token
    }
}

pub struct BotToken(String);

impl BotToken {
    /// Expose the token only at the Telegram adapter boundary.
    pub fn expose(&self) -> &str {
        &self.0
    }

    fn from_sources(value: Option<OsString>, path: Option<OsString>) -> Result<Self, ConfigError> {
        let token = match (value, path) {
            (Some(value), None) => value.into_string().map_err(|_| ConfigError::InvalidToken)?,
            (None, Some(path)) => read_secret(Path::new(&path))?,
            _ => return Err(ConfigError::TokenSource),
        };
        let valid = token.split_once(':').is_some_and(|(id, key)| {
            id.bytes().all(|byte| byte.is_ascii_digit())
                && id.parse::<u64>().is_ok_and(|id| id > 0)
                && key.len() >= 20
                && key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        });
        if !valid || token.len() > MAX_TOKEN_BYTES {
            return Err(ConfigError::InvalidToken);
        }
        Ok(Self(token))
    }
}

impl fmt::Debug for BotToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BotToken([redacted])")
    }
}

fn open_regular(path: &Path) -> io::Result<File> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    Ok(file)
}

fn read_bounded(file: File, max_bytes: usize) -> io::Result<String> {
    let mut value = String::new();
    file.take(max_bytes as u64 + 1).read_to_string(&mut value)?;
    if value.len() > max_bytes {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    Ok(value)
}

fn read_secret(path: &Path) -> Result<String, ConfigError> {
    require_path(path, "token file").map_err(|_| ConfigError::SecretFile)?;
    let file = open_regular(path).map_err(|_| ConfigError::SecretFile)?;
    let metadata = file.metadata().map_err(|_| ConfigError::SecretFile)?;
    if !matches!(metadata.permissions().mode() & 0o7777, 0o400 | 0o600) {
        return Err(ConfigError::SecretFile);
    }
    let mut value = read_bounded(file, MAX_TOKEN_BYTES + 2).map_err(|_| ConfigError::SecretFile)?;
    if value.ends_with('\n') {
        value.pop();
        if value.ends_with('\r') {
            value.pop();
        }
    }
    Ok(value)
}

/// Service settings that have passed startup validation.
pub struct Settings(RawSettings);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSettings {
    camera: CameraSettings,
    audio: AudioSettings,
    detection: DetectionSettings,
    recording: RecordingSettings,
    storage: StorageSettings,
    delivery: DeliverySettings,
    authorization: Authorization,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CameraSettings {
    pub device: PathBuf,
    pub input_format: InputFormat,
    pub width: u32,
    pub height: u32,
    pub input_fps: u32,
    pub output_fps: u32,
    pub startup_timeout_seconds: u32,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputFormat {
    H264,
    Mjpeg,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AudioSettings {
    #[serde(default = "audio_enabled")]
    pub enabled: bool,
    pub device: String,
    pub sample_rate_hz: u32,
    pub bitrate_kbps: u32,
    #[serde(default)]
    pub gain_db: i32,
}

fn audio_enabled() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DetectionSettings {
    pub width: usize,
    pub height: usize,
    pub fps: u32,
    pub pixel_threshold: u8,
    pub min_changed_pixels: usize,
    pub confirmation_ms: u32,
    pub max_sample_gap_ms: u32,
    pub background_seconds: u32,
}

impl DetectionSettings {
    fn as_detector_config(&self, quiet_seconds: u32) -> DetectorConfig {
        DetectorConfig {
            width: self.width,
            height: self.height,
            pixel_threshold: self.pixel_threshold,
            min_changed_pixels: self.min_changed_pixels,
            min_sample_period: Duration::from_secs(1) / self.fps,
            max_sample_interval: Duration::from_millis(self.max_sample_gap_ms.into()),
            confirmation_time: Duration::from_millis(self.confirmation_ms.into()),
            stabilization_time: Duration::from_secs(quiet_seconds.into()),
            background_time_constant: Duration::from_secs(self.background_seconds.into()),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordingSettings {
    pub encoder: Encoder,
    pub render_device: Option<PathBuf>,
    pub bitrate_kbps: u32,
    pub pre_roll_seconds: u32,
    pub quiet_seconds: u32,
    pub max_recording_seconds: u32,
    pub segment_seconds: u32,
    pub max_segment_bytes: u64,
    pub pre_roll_bytes: u64,
    pub capture_queue_segments: u32,
    pub pending_parts: u32,
    pub finalize_workers: u32,
}

impl RecordingSettings {
    pub(crate) fn preview_source_bytes(&self) -> u64 {
        self.max_segment_bytes * u64::from(PREVIEW_SECONDS.div_ceil(self.segment_seconds) + 2)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encoder {
    Auto,
    Software,
    Vaapi,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageSettings {
    pub archive_path: PathBuf,
    pub state_path: PathBuf,
    pub spool_path: PathBuf,
    pub scratch_path: PathBuf,
    #[serde(default = "retention_days")]
    pub retention_days: u32,
    pub max_archive_bytes: Option<u64>,
    pub min_archive_free_bytes: u64,
    pub spool_bytes: u64,
    pub scratch_bytes: u64,
}

fn retention_days() -> u32 {
    30
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliverySettings {
    pub video_max_bytes: u64,
    pub pending_jobs: u32,
    pub archive_workers: u32,
    pub max_attempts: u32,
    pub retry_initial_seconds: u32,
    pub retry_max_seconds: u32,
    pub attempt_timeout_seconds: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Authorization {
    #[serde(deserialize_with = "deserialize_origins")]
    control: Vec<(ActorId, RouteId)>,
    #[serde(deserialize_with = "deserialize_destinations")]
    delivery_routes: Vec<RouteId>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    actor: u64,
    route: u64,
}

fn deserialize_origins<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<(ActorId, RouteId)>, D::Error> {
    Ok(Vec::<Origin>::deserialize(deserializer)?
        .into_iter()
        .map(|pair| (ActorId(pair.actor), RouteId(pair.route)))
        .collect())
}

fn deserialize_destinations<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<RouteId>, D::Error> {
    Ok(Vec::<u64>::deserialize(deserializer)?
        .into_iter()
        .map(RouteId)
        .collect())
}

impl Settings {
    /// Parse and validate an ordinary TOML document without consulting credentials.
    pub fn parse(input: &str) -> Result<Self, ConfigError> {
        if input.len() > MAX_CONFIG_BYTES {
            return Err(ConfigError::ReadSettings);
        }
        // TOML errors carry snippets of input, which can include private values.
        let settings: RawSettings = toml::from_str(input).map_err(|_| ConfigError::InvalidToml)?;
        settings.validate()?;
        Ok(Self(settings))
    }

    pub fn camera(&self) -> &CameraSettings {
        &self.0.camera
    }

    pub fn audio(&self) -> &AudioSettings {
        &self.0.audio
    }

    pub fn detection(&self) -> &DetectionSettings {
        &self.0.detection
    }

    pub fn recording(&self) -> &RecordingSettings {
        &self.0.recording
    }

    pub fn storage(&self) -> &StorageSettings {
        &self.0.storage
    }

    pub fn delivery(&self) -> &DeliverySettings {
        &self.0.delivery
    }

    pub fn control_origins(&self) -> &[(ActorId, RouteId)] {
        &self.0.authorization.control
    }

    pub fn delivery_routes(&self) -> &[RouteId] {
        &self.0.authorization.delivery_routes
    }

    pub fn detector_config(&self) -> DetectorConfig {
        self.detection()
            .as_detector_config(self.recording().quiet_seconds)
    }
}

impl RawSettings {
    fn validate(&self) -> Result<(), ConfigError> {
        validate_authorization(&self.authorization)?;
        let camera = &self.camera;
        require_device(&camera.device, "camera device")?;
        if !(2..=3840).contains(&camera.width)
            || !(2..=2160).contains(&camera.height)
            || !camera.width.is_multiple_of(2)
            || !camera.height.is_multiple_of(2)
            || !(1..=60).contains(&camera.input_fps)
            || !(1..=camera.input_fps).contains(&camera.output_fps)
            || !(1..=60).contains(&camera.startup_timeout_seconds)
        {
            return Err(ConfigError::Invalid("camera mode"));
        }
        let audio = &self.audio;
        if audio.device.is_empty()
            || audio.device.len() > 128
            || audio
                .device
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
            || audio.device.starts_with('-')
            || !matches!(audio.sample_rate_hz, 16_000 | 32_000 | 44_100 | 48_000)
            || !(16..=128).contains(&audio.bitrate_kbps)
        {
            return Err(ConfigError::Invalid("audio mode"));
        }
        if !(-24..=24).contains(&audio.gain_db) {
            return Err(ConfigError::Invalid("audio gain"));
        }

        validate_recording(&self.recording, audio)?;
        let detection = &self.detection;
        if !(1..=camera.output_fps).contains(&detection.fps)
            || detection.width > camera.width as usize
            || detection.height > camera.height as usize
            || !(1..=10_000).contains(&detection.max_sample_gap_ms)
            || !(1..=10_000).contains(&detection.confirmation_ms)
            || !(1..=3_600).contains(&detection.background_seconds)
        {
            return Err(ConfigError::Invalid("detection mode"));
        }
        detection
            .as_detector_config(self.recording.quiet_seconds)
            .validated_pixels()
            .map_err(|_| ConfigError::Invalid("detector thresholds or timing"))?;

        validate_delivery(
            &self.delivery,
            self.authorization.delivery_routes.len() as u32,
        )?;
        validate_storage(&self.storage, &self.recording, &self.delivery)?;
        Ok(())
    }
}

fn validate_authorization(authorization: &Authorization) -> Result<(), ConfigError> {
    let control = &authorization.control;
    let destinations = &authorization.delivery_routes;
    if !(1..=64).contains(&control.len()) || !(1..=64).contains(&destinations.len()) {
        return Err(ConfigError::Invalid("authorization lists"));
    }
    let mut pairs = HashSet::new();
    if control.iter().any(|&(ActorId(actor), RouteId(route))| {
        actor == 0 || route == 0 || !pairs.insert((actor, route))
    }) {
        return Err(ConfigError::Invalid("control actor/route pairs"));
    }
    let mut routes = HashSet::new();
    if destinations
        .iter()
        .any(|&RouteId(route)| route == 0 || !routes.insert(route))
    {
        return Err(ConfigError::Invalid("delivery routes"));
    }
    Ok(())
}

fn validate_recording(
    recording: &RecordingSettings,
    audio: &AudioSettings,
) -> Result<(), ConfigError> {
    if let Some(device) = &recording.render_device {
        require_device(device, "render device")?;
    }
    if matches!(recording.encoder, Encoder::Vaapi) && recording.render_device.is_none() {
        return Err(ConfigError::Invalid("VA-API render device"));
    }
    if !(1..=MAX_RECORDING_SECONDS).contains(&recording.max_recording_seconds)
        || !(1..=60).contains(&recording.quiet_seconds)
        || recording.pre_roll_seconds > 30
        || !(1..=2).contains(&recording.segment_seconds)
        || recording.pre_roll_seconds + recording.segment_seconds >= recording.max_recording_seconds
        || !(100..=50_000).contains(&recording.bitrate_kbps)
    {
        return Err(ConfigError::Invalid("recording duration or bitrate"));
    }
    let audio_kbps = if audio.enabled { audio.bitrate_kbps } else { 0 };
    // Size the segment budget above nominal combined rate. Runtime still needs
    // a hard byte limit for bursts and container overhead.
    let nominal_bytes =
        u64::from(recording.bitrate_kbps + audio_kbps) * 125 * u64::from(recording.segment_seconds);
    if recording.max_segment_bytes <= nominal_bytes
        || recording.max_segment_bytes > 32 * 1024 * 1024
        || (recording.pre_roll_seconds == 0 && recording.pre_roll_bytes != 0)
        || (recording.pre_roll_seconds != 0
            && recording.pre_roll_bytes < recording.max_segment_bytes)
        || !(1..=64).contains(&recording.capture_queue_segments)
        || !(1..=1024).contains(&recording.pending_parts)
        || !(1..=8.min(recording.pending_parts)).contains(&recording.finalize_workers)
    {
        return Err(ConfigError::Invalid(
            "recording buffers, backlog or workers",
        ));
    }
    Ok(())
}

fn validate_delivery(delivery: &DeliverySettings, destinations: u32) -> Result<(), ConfigError> {
    // At least one preview and one original obligation per destination.
    if !(2 * destinations..=100_000).contains(&delivery.pending_jobs)
        || !(1..=MAX_ARCHIVE_WORKERS).contains(&delivery.archive_workers)
        || delivery.archive_workers + 1 > delivery.pending_jobs
        || !(MIN_VIDEO_CEILING_BYTES..HOSTED_VIDEO_LIMIT_BYTES).contains(&delivery.video_max_bytes)
        || !(1..=32).contains(&delivery.max_attempts)
        || !(1..=86_400).contains(&delivery.retry_max_seconds)
        || !(1..=delivery.retry_max_seconds).contains(&delivery.retry_initial_seconds)
        || !(1..=3_600).contains(&delivery.attempt_timeout_seconds)
    {
        return Err(ConfigError::Invalid("delivery capacity or retries"));
    }
    Ok(())
}

fn validate_storage(
    storage: &StorageSettings,
    recording: &RecordingSettings,
    delivery: &DeliverySettings,
) -> Result<(), ConfigError> {
    let paths = [
        &storage.archive_path,
        &storage.state_path,
        &storage.spool_path,
        &storage.scratch_path,
    ];
    for (index, path) in paths.iter().enumerate() {
        require_path(path, "storage paths")?;
        if paths[..index]
            .iter()
            .any(|other| path.starts_with(other) || other.starts_with(path))
        {
            return Err(ConfigError::Invalid("overlapping storage paths"));
        }
    }

    // One segment is being written in addition to the queue and pre-roll.
    let capture_bytes =
        recording.max_segment_bytes * (u64::from(recording.capture_queue_segments) + 1);
    // Keep room for the preview window and its preceding decode segment.
    let preview_bytes = recording.preview_source_bytes();
    let transfer_bytes = delivery.video_max_bytes * (u64::from(delivery.archive_workers) + 1);
    if !(1..=3650).contains(&storage.retention_days)
        || storage.min_archive_free_bytes == 0
        || storage
            .max_archive_bytes
            .is_some_and(|cap| cap < recording.max_segment_bytes)
        || storage
            .scratch_bytes
            .checked_sub(capture_bytes)
            .is_none_or(|left| left < recording.pre_roll_bytes)
        || storage.spool_bytes < preview_bytes + transfer_bytes
        || [
            storage.min_archive_free_bytes,
            storage.max_archive_bytes.unwrap_or_default(),
            storage.scratch_bytes,
            storage.spool_bytes,
        ]
        .iter()
        .any(|&value| value > i64::MAX as u64)
    {
        return Err(ConfigError::Invalid("storage capacity or retention"));
    }
    Ok(())
}

fn require_path(path: &Path, field: &'static str) -> Result<(), ConfigError> {
    if !path.is_absolute()
        || path.file_name().is_none()
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
        || path.as_os_str().as_encoded_bytes().contains(&0)
    {
        return Err(ConfigError::Invalid(field));
    }
    Ok(())
}

fn require_device(path: &Path, field: &'static str) -> Result<(), ConfigError> {
    require_path(path, field)?;
    if path == Path::new("/dev") || !path.starts_with("/dev") {
        return Err(ConfigError::Invalid(field));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        os::unix::fs::symlink,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use super::*;
    use crate::orchestrator::{
        Command, ControlOrigin, ControlResult, Denial, DesiredState, Orchestrator,
    };

    const EXAMPLE: &str = include_str!("../config.example.toml");
    const TOKEN: &str = "123456:synthetic_token_material";

    fn authorized_example() -> String {
        EXAMPLE
            .replace(
                "control = []",
                "control = [{ actor = 1001, route = 2001 }, { actor = 1002, route = 2002 }]",
            )
            .replace("delivery_routes = []", "delivery_routes = [3001]")
    }

    #[test]
    fn config_authorization_uses_exact_pairs_and_explicit_destinations() {
        assert!(matches!(
            Settings::parse(EXAMPLE),
            Err(ConfigError::Invalid("authorization lists"))
        ));
        let settings = Settings::parse(&authorized_example()).unwrap();
        assert_eq!(settings.delivery_routes(), &[RouteId(3001)]);
        let (mut core, _) = Orchestrator::new(DesiredState::Disarmed, settings.control_origins());
        let origin = |route| ControlOrigin {
            actor: Some(ActorId(1001)),
            route: Some(RouteId(route)),
        };
        assert_eq!(
            core.request(origin(2002), Command::Arm),
            ControlResult::Denied(Denial::Unauthorized)
        );
        assert_eq!(
            core.request(origin(3001), Command::Arm),
            ControlResult::Denied(Denial::Unauthorized)
        );
        assert!(matches!(
            core.request(origin(2001), Command::Arm),
            ControlResult::WriteIntent(_)
        ));
        for (old, new) in [
            ("actor = 1001", "actor = 0"),
            ("route = 2001 },", "route = -2001 },"),
            ("actor = 1002, route = 2002", "actor = 1001, route = 2001"),
            ("delivery_routes = [3001]", "delivery_routes = [3001, 3001]"),
            ("delivery_routes = [3001]", "delivery_routes = [0]"),
            ("delivery_routes = [3001]", "delivery_routes = []"),
        ] {
            assert!(
                Settings::parse(&authorized_example().replace(old, new)).is_err(),
                "{new}"
            );
        }
    }

    #[test]
    fn config_audio_gain_defaults_to_zero_and_validates_signed_bounds() {
        let input = authorized_example();
        let omitted = input.replace("gain_db = 0", "");
        assert_eq!(Settings::parse(&omitted).unwrap().audio().gain_db, 0);
        for gain in [-24, 0, 24] {
            let input = input.replace("gain_db = 0", &format!("gain_db = {gain}"));
            assert_eq!(Settings::parse(&input).unwrap().audio().gain_db, gain);
        }
        for gain in [-25, 25] {
            let input = input.replace("gain_db = 0", &format!("gain_db = {gain}"));
            assert!(matches!(
                Settings::parse(&input),
                Err(ConfigError::Invalid("audio gain"))
            ));
        }
    }

    #[test]
    fn config_media_storage_and_work_limits_are_compatible() {
        let input = authorized_example()
            .replace("enabled = true", "")
            .replace("retention_days = 30", "");
        let settings = Settings::parse(&input).unwrap();
        assert!(settings.audio().enabled);
        assert_eq!(settings.storage().retention_days, 30);
        assert_eq!(settings.storage().max_archive_bytes, None);
        assert_eq!(
            (settings.camera().width, settings.camera().height),
            (1920, 1080)
        );
        assert_eq!(
            (settings.camera().input_fps, settings.camera().output_fps),
            (30, 30)
        );
        assert_eq!(settings.detection().fps, 5);
        assert_eq!(settings.recording().max_recording_seconds, 3600);
        assert_eq!(
            settings.detector_config().stabilization_time,
            Duration::from_secs(10)
        );

        for (old, new) in [
            (
                "max_recording_seconds = 3600",
                "max_recording_seconds = 3601",
            ),
            ("max_recording_seconds = 3600", "max_recording_seconds = 4"),
            ("output_fps = 30", "output_fps = 31"),
            ("input_format = \"h264\"", "input_format = \"raw\""),
            ("height = 1080", "height = 1079"),
            ("fps = 5", "fps = 0"),
            ("fps = 5", "fps = 31"),
            ("pixel_threshold = 20", "pixel_threshold = 0"),
            ("confirmation_ms = 200", "confirmation_ms = 199"),
            ("encoder = \"auto\"", "encoder = \"vaapi\""),
            ("sample_rate_hz = 16000", "sample_rate_hz = 1"),
            ("/data/spool", "/data/state/spool"),
            ("/data/spool", "/data/state/../spool"),
            ("/data/spool", "data/spool"),
            ("scratch_bytes = 33554432", "scratch_bytes = 1048576"),
            ("spool_bytes = 536870912", "spool_bytes = 1"),
            ("max_segment_bytes = 1048576", "max_segment_bytes = 1"),
            ("pre_roll_bytes = 4194304", "pre_roll_bytes = 0"),
            ("pending_parts = 16", "pending_parts = 0"),
            ("finalize_workers = 1", "finalize_workers = 17"),
            ("pending_jobs = 512", "pending_jobs = 1"),
            ("archive_workers = 1", "archive_workers = 0"),
            ("retry_initial_seconds = 5", "retry_initial_seconds = 901"),
            (
                "attempt_timeout_seconds = 120",
                "attempt_timeout_seconds = 0",
            ),
        ] {
            assert!(Settings::parse(&input.replace(old, new)).is_err(), "{new}");
        }
    }

    #[test]
    fn config_video_ceiling_leaves_room_for_playable_output() {
        let parse = |bytes| {
            Settings::parse(&authorized_example().replace(
                "video_max_bytes = 45000000",
                &format!("video_max_bytes = {bytes}"),
            ))
        };
        for bytes in [1, MIN_VIDEO_CEILING_BYTES - 1, HOSTED_VIDEO_LIMIT_BYTES] {
            assert!(matches!(
                parse(bytes),
                Err(ConfigError::Invalid("delivery capacity or retries"))
            ));
        }
        for bytes in [MIN_VIDEO_CEILING_BYTES, HOSTED_VIDEO_LIMIT_BYTES - 1] {
            assert_eq!(parse(bytes).unwrap().delivery().video_max_bytes, bytes);
        }
    }

    #[test]
    fn config_diagnostics_redact_malformed_values_and_credentials() {
        for input in [
            format!("[camera]\ninput_fps = \"{TOKEN}\""),
            format!("token = \"{TOKEN}\"\n{}", authorized_example()),
            format!("broken = \"{TOKEN}"),
        ] {
            let error = Settings::parse(&input).err().unwrap();
            assert_eq!(error, ConfigError::InvalidToml);
            assert!(!format!("{error} {error:?}").contains(TOKEN));
            assert!(std::error::Error::source(&error).is_none());
        }
        let token = BotToken::from_sources(Some(TOKEN.into()), None).unwrap();
        assert_eq!(token.expose(), TOKEN);
        assert_eq!(format!("{token:?}"), "BotToken([redacted])");
        for invalid in [
            "",
            "invalid private text",
            "0:synthetic_token_material",
            "123:a/b",
        ] {
            assert_eq!(
                BotToken::from_sources(Some(invalid.into()), None).unwrap_err(),
                ConfigError::InvalidToken
            );
        }
        assert_eq!(
            BotToken::from_sources(None, None).unwrap_err(),
            ConfigError::TokenSource
        );
        assert_eq!(
            BotToken::from_sources(Some(TOKEN.into()), Some("/secret".into())).unwrap_err(),
            ConfigError::TokenSource,
        );
    }

    #[test]
    fn config_secret_requires_a_bounded_private_regular_file() -> io::Result<()> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target)?;
        let dir = target.join(format!(
            "config-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::DirBuilder::new().create(&dir)?;
        let result = check_secret_file(&dir);
        fs::remove_dir_all(&dir)?;
        result
    }

    fn check_secret_file(dir: &Path) -> io::Result<()> {
        use std::io::Write;

        let config_path = dir.join("config.toml");
        fs::write(&config_path, EXAMPLE)?;
        assert!(matches!(
            StartupConfig::load(&config_path),
            Err(ConfigError::Invalid("authorization lists"))
        ));

        let path = dir.join("secret");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        writeln!(file, "{TOKEN}\r")?;
        let load = |path: &Path| BotToken::from_sources(None, Some(path.as_os_str().to_owned()));
        assert_eq!(load(&path).unwrap().expose(), TOKEN);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        assert_eq!(load(&path).unwrap_err(), ConfigError::SecretFile);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400))?;
        assert_eq!(load(&path).unwrap().expose(), TOKEN);
        let link = dir.join("link");
        symlink(&path, &link)?;
        assert_eq!(load(&link).unwrap_err(), ConfigError::SecretFile);
        assert_eq!(load(dir).unwrap_err(), ConfigError::SecretFile);
        file.write_all(&[b'x'; MAX_TOKEN_BYTES])?;
        assert_eq!(load(&path).unwrap_err(), ConfigError::SecretFile);
        Ok(())
    }
}
