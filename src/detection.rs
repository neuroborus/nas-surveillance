//! Significant visual change detection for reduced grayscale frames.

use std::time::Duration;

/// Maximum frame size in pixels. The image buffers use six bytes per pixel.
pub const MAX_PIXELS: usize = 640 * 480;

/// Calibration settings for a fixed frame shape and sampling cadence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DetectorConfig {
    pub width: usize,
    pub height: usize,
    /// Inclusive absolute difference in grayscale levels, from 1 to 255.
    pub pixel_threshold: u8,
    /// Inclusive number of changed pixels with changed orthogonal neighbors.
    /// Must be at least two and at most the frame size.
    pub min_changed_pixels: usize,
    /// Shortest accepted interval between samples. Must be positive.
    pub min_sample_period: Duration,
    /// Longest interval that preserves timing evidence.
    /// Must be at least the minimum sample period.
    pub max_sample_interval: Duration,
    /// Consecutive significant samples must span at least this duration.
    /// Must be at least the minimum sample period.
    pub confirmation_time: Duration,
    /// Consecutive samples must stay below the area threshold against both the
    /// stability reference and the preceding sample for at least this duration.
    /// Must be at least the minimum sample period.
    pub stabilization_time: Duration,
    /// Positive time constant for exponential background adaptation while idle.
    pub background_time_constant: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    InvalidDimensions,
    FrameTooLarge,
    InvalidPixelThreshold,
    InvalidAreaThreshold,
    InvalidSamplePeriod,
    InvalidSampleInterval,
    InvalidConfirmationTime,
    InvalidStabilizationTime,
    InvalidBackgroundTimeConstant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    InvalidLength { expected: usize, actual: usize },
    NonIncreasingTimestamp,
    SampleTooSoon,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transition {
    Activated,
    Stabilized,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Detection {
    /// Filtered changed-pixel count against the background before this sample updates it.
    pub changed_pixels: usize,
    /// Activity state after processing the sample.
    pub active: bool,
    /// A signal emitted once when activity starts or the scene stabilizes.
    pub transition: Option<Transition>,
}

enum State {
    Idle,
    Confirming { since: Duration },
    Active,
}

/// A stateful detector that reuses its image buffers for every sample.
pub struct Detector {
    config: DetectorConfig,
    background: Vec<f32>,
    stability_reference: Vec<u8>,
    previous_frame: Vec<u8>,
    last_sample: Option<Duration>,
    state: State,
    stable_since: Duration,
    qualification_started: Option<Duration>,
}

impl DetectorConfig {
    pub(crate) fn validated_pixels(self) -> Result<usize, ConfigError> {
        let config = self;
        if config.width == 0 || config.height == 0 {
            return Err(ConfigError::InvalidDimensions);
        }
        let pixels = config
            .width
            .checked_mul(config.height)
            .filter(|&pixels| pixels <= MAX_PIXELS)
            .ok_or(ConfigError::FrameTooLarge)?;
        if pixels < 2 {
            return Err(ConfigError::InvalidDimensions);
        }
        if config.pixel_threshold == 0 {
            return Err(ConfigError::InvalidPixelThreshold);
        }
        if !(2..=pixels).contains(&config.min_changed_pixels) {
            return Err(ConfigError::InvalidAreaThreshold);
        }
        if config.min_sample_period.is_zero() {
            return Err(ConfigError::InvalidSamplePeriod);
        }
        if config.max_sample_interval < config.min_sample_period {
            return Err(ConfigError::InvalidSampleInterval);
        }
        if config.confirmation_time < config.min_sample_period {
            return Err(ConfigError::InvalidConfirmationTime);
        }
        if config.stabilization_time < config.min_sample_period {
            return Err(ConfigError::InvalidStabilizationTime);
        }
        if config.background_time_constant.is_zero() {
            return Err(ConfigError::InvalidBackgroundTimeConstant);
        }

        Ok(pixels)
    }
}

impl Detector {
    /// Validates configuration and allocates all image storage.
    pub fn new(config: DetectorConfig) -> Result<Self, ConfigError> {
        let pixels = config.validated_pixels()?;
        Ok(Self {
            config,
            background: vec![0.0; pixels],
            stability_reference: vec![0; pixels],
            previous_frame: vec![0; pixels],
            last_sample: None,
            state: State::Idle,
            stable_since: Duration::ZERO,
            qualification_started: None,
        })
    }

    /// Processes a tightly packed row-major grayscale frame and a timestamp
    /// measured from a common monotonic clock origin chosen by the caller.
    ///
    /// The first sample seeds the background. After a gap longer than the
    /// maximum interval, the arriving sample starts fresh timing evidence.
    /// Invalid samples leave the detector unchanged.
    pub fn observe(&mut self, timestamp: Duration, frame: &[u8]) -> Result<Detection, FrameError> {
        self.observe_with_gap(timestamp, frame, false)
    }

    pub(crate) fn observe_with_gap(
        &mut self,
        timestamp: Duration,
        frame: &[u8],
        source_changed: bool,
    ) -> Result<Detection, FrameError> {
        self.observe_sample(timestamp, frame, source_changed, true, None)
    }

    pub(crate) fn observe_surveillance(
        &mut self,
        timestamp: Duration,
        frame: &[u8],
        source_changed: bool,
        accepted_at: Duration,
        startup_timeout: Duration,
        carry_activity: bool,
    ) -> Result<Detection, FrameError> {
        self.observe_sample(
            timestamp,
            frame,
            source_changed,
            carry_activity,
            Some((accepted_at, startup_timeout.min(Duration::from_secs(2)))),
        )
    }

    fn observe_sample(
        &mut self,
        timestamp: Duration,
        frame: &[u8],
        source_changed: bool,
        carry_activity: bool,
        qualification_clock: Option<(Duration, Duration)>,
    ) -> Result<Detection, FrameError> {
        let expected = self.background.len();
        if frame.len() != expected {
            return Err(FrameError::InvalidLength {
                expected,
                actual: frame.len(),
            });
        }

        let first = self.last_sample.is_none();
        let elapsed = if let Some(last_sample) = self.last_sample {
            let elapsed = timestamp
                .checked_sub(last_sample)
                .filter(|elapsed| !elapsed.is_zero())
                .ok_or(FrameError::NonIncreasingTimestamp)?;
            if elapsed < self.config.min_sample_period {
                return Err(FrameError::SampleTooSoon);
            }
            elapsed
        } else {
            Duration::ZERO
        };
        self.last_sample = Some(timestamp);

        if first {
            self.seed_background(frame);
        }
        let gap = first || source_changed || elapsed > self.config.max_sample_interval;
        if let Some((accepted_at, _)) = qualification_clock
            && (first || source_changed)
        {
            self.qualification_started = Some(accepted_at);
            if !carry_activity || matches!(self.state, State::Confirming { .. }) {
                self.state = State::Idle;
            }
        }

        let active = matches!(self.state, State::Active);
        if active || self.qualification_started.is_some() {
            if gap
                || self.has_significant_change(frame, &self.stability_reference)
                || self.has_significant_change(frame, &self.previous_frame)
            {
                self.stability_reference.copy_from_slice(frame);
                self.stable_since = timestamp;
            }
            self.previous_frame.copy_from_slice(frame);
        }

        if let Some((accepted_at, window)) = qualification_clock
            && let Some(started) = self.qualification_started
        {
            let waited = accepted_at.saturating_sub(started);
            if !gap
                && (waited >= window
                    || (waited >= window.min(Duration::from_millis(1400))
                        && timestamp - self.stable_since >= Duration::from_millis(400)))
            {
                self.qualification_started = None;
                self.seed_background(frame);
            }
            if !active {
                return Ok(Detection {
                    changed_pixels: 0,
                    active: false,
                    transition: None,
                });
            }
        }

        let threshold = f32::from(self.config.pixel_threshold);
        let changed_pixels = self.count_changed(|index| {
            (f32::from(frame[index]) - self.background[index]).abs() >= threshold
        });
        let transition = match self.state {
            State::Active => {
                if timestamp - self.stable_since >= self.config.stabilization_time {
                    self.seed_background(frame);
                    self.state = State::Idle;
                    Some(Transition::Stabilized)
                } else {
                    None
                }
            }
            _ if changed_pixels >= self.config.min_changed_pixels => {
                let since = match self.state {
                    State::Confirming { since } if !gap => since,
                    _ => timestamp,
                };
                if timestamp - since >= self.config.confirmation_time {
                    self.stability_reference.copy_from_slice(frame);
                    self.previous_frame.copy_from_slice(frame);
                    self.stable_since = timestamp;
                    self.state = State::Active;
                    Some(Transition::Activated)
                } else {
                    self.state = State::Confirming { since };
                    None
                }
            }
            _ => {
                self.state = State::Idle;
                if !gap {
                    self.adapt_background(frame, elapsed);
                }
                None
            }
        };

        Ok(Detection {
            changed_pixels,
            active: matches!(self.state, State::Active),
            transition,
        })
    }

    pub(crate) fn confirming_since(&self) -> Option<Duration> {
        match self.state {
            State::Confirming { since } => Some(since),
            _ => None,
        }
    }

    pub(crate) fn clear_activity(&mut self) {
        self.state = State::Idle;
    }

    fn has_significant_change(&self, frame: &[u8], reference: &[u8]) -> bool {
        self.count_changed(|index| {
            frame[index].abs_diff(reference[index]) >= self.config.pixel_threshold
        }) >= self.config.min_changed_pixels
    }

    fn count_changed(&self, differs: impl Fn(usize) -> bool) -> usize {
        let width = self.config.width;
        let pixels = self.background.len();
        (0..pixels)
            .filter(|&index| {
                if !differs(index) {
                    return false;
                }
                let column = index % width;
                (column > 0 && differs(index - 1))
                    || (column + 1 < width && differs(index + 1))
                    || (index >= width && differs(index - width))
                    || (index + width < pixels && differs(index + width))
            })
            .count()
    }

    fn seed_background(&mut self, frame: &[u8]) {
        for (background, &pixel) in self.background.iter_mut().zip(frame) {
            *background = f32::from(pixel);
        }
    }

    fn adapt_background(&mut self, frame: &[u8], elapsed: Duration) {
        let exponent = -elapsed.as_secs_f32() / self.config.background_time_constant.as_secs_f32();
        let weight = -exponent.exp_m1();
        for (background, &pixel) in self.background.iter_mut().zip(frame) {
            *background += weight * (f32::from(pixel) - *background);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detector() -> Detector {
        Detector::new(DetectorConfig {
            width: 2,
            height: 1,
            pixel_threshold: 20,
            min_changed_pixels: 2,
            min_sample_period: Duration::from_millis(200),
            max_sample_interval: Duration::from_millis(400),
            confirmation_time: Duration::from_millis(200),
            stabilization_time: Duration::from_secs(1),
            background_time_constant: Duration::from_secs(30),
        })
        .unwrap()
    }

    #[test]
    fn video_qualification_requires_the_full_minimum_wait() {
        for last_stable in [1399, 1400] {
            let mut detector = detector();
            let mut observe = |sample, pixels| {
                let time = Duration::from_millis(sample);
                detector
                    .observe_surveillance(
                        time,
                        &[pixels; 2],
                        false,
                        time,
                        Duration::from_secs(2),
                        true,
                    )
                    .unwrap()
            };
            for sample in (0..=1000).step_by(200).chain([last_stable]) {
                assert!(!observe(sample, 100).active);
            }
            assert!(!observe(last_stable + 200, 200).active);
            assert_eq!(
                observe(last_stable + 400, 200).transition,
                (last_stable == 1400).then_some(Transition::Activated),
                "last stable sample at {last_stable} ms"
            );
        }
    }

    #[test]
    fn video_qualification_restarts_stability_against_either_comparison() {
        // With a reference of 100 and a threshold of 20, each change at
        // 1200 ms exceeds exactly one of the two comparison thresholds.
        for (preceding, changed) in [(112, 124), (112, 88)] {
            for stable_after_change in [399, 400] {
                let mut detector = detector();
                let mut observe = |sample, pixels| {
                    let time = Duration::from_millis(sample);
                    detector
                        .observe_surveillance(
                            time,
                            &[pixels; 2],
                            false,
                            time,
                            Duration::from_secs(2),
                            true,
                        )
                        .unwrap()
                };
                for sample in (0..1000).step_by(200) {
                    assert!(!observe(sample, 100).active);
                }
                assert!(!observe(1000, preceding).active);
                for sample in [1200, 1200 + stable_after_change] {
                    assert!(!observe(sample, changed).active);
                }

                let motion = 1400 + stable_after_change;
                assert!(!observe(motion, 200).active);
                assert_eq!(
                    observe(motion + 200, 200).transition,
                    (stable_after_change == 400).then_some(Transition::Activated),
                    "change {preceding} to {changed}, stable for {stable_after_change} ms"
                );
            }
        }
    }

    #[test]
    fn video_qualification_short_window_waives_stability_at_its_deadline() {
        let mut detector = detector();
        let mut observe = |sample, pixels| {
            let time = Duration::from_millis(sample);
            detector
                .observe_surveillance(
                    time,
                    &[pixels; 2],
                    false,
                    time,
                    Duration::from_secs(1),
                    true,
                )
                .unwrap()
        };
        for time in (0..=1000).step_by(200) {
            assert!(!observe(time, if time % 400 == 0 { 0 } else { 80 }).active);
        }
        assert!(!observe(1200, 160).active);
        assert_eq!(observe(1400, 160).transition, Some(Transition::Activated));
    }

    #[test]
    fn video_qualification_deadline_needs_a_recent_pair_and_fresh_confirmation() {
        let ms = Duration::from_millis;
        let mut detector = detector();
        let mut observe = |sample, accepted, pixels| {
            detector.observe_surveillance(
                ms(sample),
                &[pixels; 2],
                false,
                ms(accepted),
                ms(1000),
                true,
            )
        };
        // Sample timestamps and acceptance times use the same clock, but the
        // initial queue delay cannot count toward the qualification window.
        assert!(!observe(0, 600, 0).unwrap().active);
        assert!(!observe(800, 800, 80).unwrap().active);
        assert!(!observe(1000, 1000, 120).unwrap().active);
        assert!(!observe(1200, 1200, 120).unwrap().active);
        assert_eq!(
            observe(1200, 1600, 0),
            Err(FrameError::NonIncreasingTimestamp)
        );
        // The deadline has passed, but the previous valid frame is too old.
        assert!(!observe(1800, 1800, 40).unwrap().active);
        assert!(!observe(2000, 2000, 120).unwrap().active);
        assert!(!observe(2200, 2200, 220).unwrap().active);
        assert_eq!(
            observe(2400, 2400, 220).unwrap().transition,
            Some(Transition::Activated)
        );
    }
}
