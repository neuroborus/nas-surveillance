use std::time::Duration;

use nas_surveillance::detection::{
    ConfigError, Detection, Detector, DetectorConfig, FrameError, MAX_PIXELS, Transition,
};

const WIDTH: usize = 6;
const HEIGHT: usize = 4;
const PIXELS: usize = WIDTH * HEIGHT;
const BASE: [u8; PIXELS] = [80; PIXELS];

const fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

fn config() -> DetectorConfig {
    DetectorConfig {
        width: WIDTH,
        height: HEIGHT,
        pixel_threshold: 20,
        min_changed_pixels: 4,
        min_sample_period: ms(100),
        max_sample_interval: ms(200),
        confirmation_time: ms(100),
        stabilization_time: ms(300),
        background_time_constant: ms(300),
    }
}

fn observe(detector: &mut Detector, time: u64, frame: &[u8]) -> Detection {
    detector.observe(ms(time), frame).unwrap()
}

fn patch(x: usize) -> [u8; PIXELS] {
    let mut scene = BASE;
    let (rows, _) = scene.as_chunks_mut::<WIDTH>();
    for row in rows.iter_mut().skip(1).take(2) {
        row[x..x + 2].fill(140);
    }
    scene
}

#[test]
fn filters_small_noise_isolated_spikes_and_row_wrap() {
    let mut detector = Detector::new(config()).unwrap();
    assert_eq!(
        observe(&mut detector, 0, &BASE),
        Detection {
            changed_pixels: 0,
            active: false,
            transition: None,
        }
    );
    assert_eq!(observe(&mut detector, 100, &BASE).changed_pixels, 0);

    let mut noise = [84; PIXELS];
    for index in [WIDTH - 1, WIDTH, 2 * WIDTH + 1, 3 * WIDTH] {
        noise[index] = 180;
    }
    for time in [200, 300] {
        let result = observe(&mut detector, time, &noise);
        assert_eq!(result.changed_pixels, 0);
        assert!(!result.active);
    }
}

#[test]
fn gradual_drift_adapts_and_rapid_global_illumination_confirms() {
    let mut detector = Detector::new(DetectorConfig {
        background_time_constant: ms(50),
        ..config()
    })
    .unwrap();
    for step in 0..=20 {
        let frame = [80 + 2 * step; PIXELS];
        let result = observe(&mut detector, 100 * u64::from(step), &frame);
        assert_eq!(result.changed_pixels, 0);
        assert!(!result.active);
    }

    let bright = [145; PIXELS];
    let pending = observe(&mut detector, 2100, &bright);
    assert_eq!(pending.changed_pixels, PIXELS);
    assert!(!pending.active);
    let confirmed = observe(&mut detector, 2200, &bright);
    assert_eq!(confirmed.changed_pixels, PIXELS);
    assert!(confirmed.active);
    assert_eq!(confirmed.transition, Some(Transition::Activated));
    assert_eq!(observe(&mut detector, 2300, &bright).changed_pixels, PIXELS);
}

#[test]
fn motion_survives_a_brief_quiet_interval_and_stabilizes_after_it_ends() {
    let mut detector = Detector::new(config()).unwrap();
    observe(&mut detector, 0, &BASE);
    let pending = observe(&mut detector, 100, &patch(0));
    assert_eq!(pending.changed_pixels, 4);
    assert!(!pending.active);
    assert_eq!(
        observe(&mut detector, 200, &patch(2)).transition,
        Some(Transition::Activated)
    );
    assert!(observe(&mut detector, 300, &patch(4)).active);

    let quiet = observe(&mut detector, 400, &BASE);
    assert_eq!(quiet.changed_pixels, 0);
    assert!(quiet.active);
    assert_eq!(quiet.transition, None);
    let resumed = observe(&mut detector, 500, &patch(2));
    assert!(resumed.active);
    assert_eq!(resumed.transition, None);

    for time in [600, 700, 800] {
        assert!(observe(&mut detector, time, &BASE).active);
    }
    let stopped = observe(&mut detector, 900, &BASE);
    assert!(!stopped.active);
    assert_eq!(stopped.transition, Some(Transition::Stabilized));
}

#[test]
fn stable_composition_becomes_the_background_and_the_scene_can_retrigger() {
    let mut detector = Detector::new(config()).unwrap();
    let open = patch(0);
    observe(&mut detector, 0, &BASE);
    observe(&mut detector, 100, &open);
    assert_eq!(
        observe(&mut detector, 200, &open).transition,
        Some(Transition::Activated)
    );
    for time in [300, 400] {
        let result = observe(&mut detector, time, &open);
        assert!(result.active);
        assert_eq!(result.changed_pixels, 4);
    }
    let stabilized = observe(&mut detector, 500, &open);
    assert_eq!(stabilized.transition, Some(Transition::Stabilized));
    assert_eq!(stabilized.changed_pixels, 4);
    let stable = observe(&mut detector, 600, &open);
    assert_eq!(stable.changed_pixels, 0);
    assert!(!stable.active);
    assert_eq!(stable.transition, None);

    assert_eq!(observe(&mut detector, 700, &BASE).changed_pixels, 4);
    assert_eq!(
        observe(&mut detector, 800, &BASE).transition,
        Some(Transition::Activated)
    );
}

#[test]
fn camera_displacement_and_lens_obstruction_each_trigger_activity() {
    let scene: [u8; PIXELS] =
        std::array::from_fn(|index| if index % WIDTH < WIDTH / 2 { 90 } else { 150 });
    let shifted = std::array::from_fn(|index| scene[(index + 2) % WIDTH]);
    let obstructed = [15; PIXELS];

    for (frame, changed_pixels) in [(shifted, 16), (obstructed, PIXELS)] {
        let mut detector = Detector::new(config()).unwrap();
        observe(&mut detector, 0, &scene);
        assert!(!observe(&mut detector, 100, &frame).active);
        let confirmed = observe(&mut detector, 200, &frame);
        assert_eq!(confirmed.transition, Some(Transition::Activated));
        assert_eq!(confirmed.changed_pixels, changed_pixels);
    }
}

#[test]
fn subthreshold_area_breaks_confirmation() {
    let mut detector = Detector::new(config()).unwrap();
    let mut small = BASE;
    small[..2].fill(140);
    let change = patch(2);

    observe(&mut detector, 0, &BASE);
    observe(&mut detector, 100, &change);
    let quiet = observe(&mut detector, 200, &small);
    assert_eq!(quiet.changed_pixels, 2);
    assert!(!quiet.active);
    assert!(!observe(&mut detector, 300, &change).active);
    assert_eq!(
        observe(&mut detector, 400, &change).transition,
        Some(Transition::Activated)
    );
}

#[test]
fn long_gaps_reset_confirmation_and_stabilization_evidence() {
    let mut detector = Detector::new(DetectorConfig {
        confirmation_time: ms(200),
        ..config()
    })
    .unwrap();
    let changed = [140; PIXELS];
    observe(&mut detector, 0, &BASE);
    for time in [100, 400, 500] {
        let result = observe(&mut detector, time, &changed);
        assert_eq!(result.changed_pixels, PIXELS);
        assert!(!result.active);
    }
    assert_eq!(
        observe(&mut detector, 600, &changed).transition,
        Some(Transition::Activated)
    );
    for time in [700, 1000, 1100] {
        let result = observe(&mut detector, time, &changed);
        assert!(result.active);
        assert_eq!(result.transition, None);
    }
    assert_eq!(
        observe(&mut detector, 1300, &changed).transition,
        Some(Transition::Stabilized)
    );
}

#[test]
fn cumulative_change_against_the_stability_reference_restarts_the_timer() {
    let mut detector = Detector::new(config()).unwrap();
    observe(&mut detector, 0, &BASE);
    observe(&mut detector, 100, &[120; PIXELS]);
    assert_eq!(
        observe(&mut detector, 200, &[120; PIXELS]).transition,
        Some(Transition::Activated)
    );
    assert!(observe(&mut detector, 300, &[130; PIXELS]).active);
    // Each step is below the magnitude threshold, but together they reach it.
    for time in [400, 500, 600] {
        assert!(observe(&mut detector, time, &[140; PIXELS]).active);
    }
    assert_eq!(
        observe(&mut detector, 700, &[140; PIXELS]).transition,
        Some(Transition::Stabilized)
    );
}

#[test]
fn significant_changes_between_frames_keep_the_detector_active() {
    let mut detector = Detector::new(config()).unwrap();
    let low = [101; PIXELS];
    let high = [139; PIXELS];
    observe(&mut detector, 0, &BASE);
    observe(&mut detector, 100, &[120; PIXELS]);
    assert_eq!(
        observe(&mut detector, 200, &[120; PIXELS]).transition,
        Some(Transition::Activated)
    );

    // Both frames are within the initial stability reference's threshold.
    for (time, frame) in [(300, &low), (400, &high), (500, &low), (600, &high)] {
        let result = observe(&mut detector, time, frame);
        assert!(result.active, "activity cleared at {time} ms");
        assert_eq!(result.transition, None);
    }

    for time in [700, 800] {
        assert!(observe(&mut detector, time, &high).active);
    }
    let stabilized = observe(&mut detector, 900, &high);
    assert!(!stabilized.active);
    assert_eq!(stabilized.transition, Some(Transition::Stabilized));
    assert_eq!(observe(&mut detector, 1000, &high).changed_pixels, 0);
}

#[test]
fn invalid_frames_and_timestamps_leave_timing_and_images_intact() {
    let mut detector = Detector::new(config()).unwrap();
    let changed = [140; PIXELS];
    assert_eq!(
        detector.observe(ms(900), &[]),
        Err(FrameError::InvalidLength {
            expected: PIXELS,
            actual: 0,
        })
    );
    observe(&mut detector, 0, &BASE);
    assert!(!observe(&mut detector, 100, &changed).active);
    for (time, error) in [
        (99, FrameError::NonIncreasingTimestamp),
        (100, FrameError::NonIncreasingTimestamp),
        (199, FrameError::SampleTooSoon),
    ] {
        assert_eq!(detector.observe(ms(time), &BASE), Err(error));
    }
    assert_eq!(
        detector.observe(ms(300), &[80; PIXELS + 1]),
        Err(FrameError::InvalidLength {
            expected: PIXELS,
            actual: PIXELS + 1,
        })
    );
    let confirmed = observe(&mut detector, 200, &changed);
    assert_eq!(confirmed.transition, Some(Transition::Activated));
    assert_eq!(confirmed.changed_pixels, PIXELS);

    assert_eq!(
        detector.observe(ms(250), &BASE),
        Err(FrameError::SampleTooSoon)
    );
    assert!(observe(&mut detector, 300, &changed).active);
    assert_eq!(
        observe(&mut detector, 500, &changed).transition,
        Some(Transition::Stabilized)
    );
    assert_eq!(observe(&mut detector, 600, &changed).changed_pixels, 0);
}

#[test]
fn rejects_invalid_configuration_before_allocating() {
    let base = config();
    for (invalid, error) in [
        (
            DetectorConfig { width: 0, ..base },
            ConfigError::InvalidDimensions,
        ),
        (
            DetectorConfig { height: 0, ..base },
            ConfigError::InvalidDimensions,
        ),
        (
            DetectorConfig {
                width: 1,
                height: 1,
                ..base
            },
            ConfigError::InvalidDimensions,
        ),
        (
            DetectorConfig {
                width: usize::MAX,
                ..base
            },
            ConfigError::FrameTooLarge,
        ),
        (
            DetectorConfig {
                width: MAX_PIXELS + 1,
                height: 1,
                ..base
            },
            ConfigError::FrameTooLarge,
        ),
        (
            DetectorConfig {
                pixel_threshold: 0,
                ..base
            },
            ConfigError::InvalidPixelThreshold,
        ),
        (
            DetectorConfig {
                min_changed_pixels: 1,
                ..base
            },
            ConfigError::InvalidAreaThreshold,
        ),
        (
            DetectorConfig {
                min_changed_pixels: PIXELS + 1,
                ..base
            },
            ConfigError::InvalidAreaThreshold,
        ),
        (
            DetectorConfig {
                min_sample_period: Duration::ZERO,
                ..base
            },
            ConfigError::InvalidSamplePeriod,
        ),
        (
            DetectorConfig {
                max_sample_interval: ms(99),
                ..base
            },
            ConfigError::InvalidSampleInterval,
        ),
        (
            DetectorConfig {
                confirmation_time: ms(99),
                ..base
            },
            ConfigError::InvalidConfirmationTime,
        ),
        (
            DetectorConfig {
                stabilization_time: ms(99),
                ..base
            },
            ConfigError::InvalidStabilizationTime,
        ),
        (
            DetectorConfig {
                background_time_constant: Duration::ZERO,
                ..base
            },
            ConfigError::InvalidBackgroundTimeConstant,
        ),
    ] {
        assert_eq!(Detector::new(invalid).err(), Some(error));
    }
}

#[test]
fn accepts_inclusive_area_magnitude_size_and_time_limits() {
    assert!(
        Detector::new(DetectorConfig {
            width: MAX_PIXELS,
            height: 1,
            ..config()
        })
        .is_ok()
    );

    for (width, height) in [(1, 2), (2, 1)] {
        let mut detector = Detector::new(DetectorConfig {
            width,
            height,
            pixel_threshold: 255,
            min_changed_pixels: 2,
            max_sample_interval: ms(100),
            ..config()
        })
        .unwrap();
        detector.observe(Duration::MAX - ms(200), &[0, 0]).unwrap();
        let pending = detector
            .observe(Duration::MAX - ms(100), &[255, 255])
            .unwrap();
        assert_eq!(pending.changed_pixels, 2);
        assert!(!pending.active);
        let confirmed = detector.observe(Duration::MAX, &[255, 255]).unwrap();
        assert_eq!(confirmed.transition, Some(Transition::Activated));
    }
}
