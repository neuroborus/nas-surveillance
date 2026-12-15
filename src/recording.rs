//! Session-scoped detection and compressed media history for event recording.

use std::{collections::VecDeque, ops::Range, sync::Arc, time::Duration};

use crate::{
    camera::{
        CaptureError, CaptureEvent, CaptureSession, Codec, EventKind, GraySample, MediaLease,
        Source, UnitInfo,
    },
    config::Settings,
    detection::{Detection, Detector, DetectorConfig, FrameError},
    orchestrator::SessionId,
};

pub(crate) mod mp4;
mod publication;
pub(crate) use publication::resolve_archive;
pub use publication::{
    ArchivePublication, ArchivePublicationError, OriginalPublisher, Publication, PublicationError,
    PublicationLoss, PublicationReport, PublicationTicket, preview_engine, publish_archive,
};

mod rollover;
mod staging;

#[cfg(test)]
pub(crate) use publication::publish_rollover;
pub(crate) use publication::{
    ArchiveCoverage, ArchiveServicePublication, HandoffProgress, RolloverReplay,
    prepare_preview_rollover_turn, publish_archive_service_turn, publish_rollover_turn,
};
pub(crate) use rollover::CutPlanner;
pub(crate) use staging::{
    ArchiveClosure, ArchiveIngress, ArchiveLinkReply, PendingArchiveSeal, PreviewCollection,
};
pub use staging::{
    ArchiveStageError, ArchiveStageRequest, PartReservation, PartStager, SealedPart, StageError,
    StageLoss, StageLossReason,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleError {
    Shape,
    Frame(FrameError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation {
    /// Capture timestamp of the sample, including activation and stabilization.
    pub at: Duration,
    pub generation: u64,
    pub detection: Result<Detection, SampleError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LossReason {
    HistoryExpired,
    HistoryBytes,
    LateUnit,
    Revoked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoverageLoss {
    pub unit: UnitInfo,
    pub reason: LossReason,
}

pub struct MonitorUpdate {
    pub session: SessionId,
    pub observation: Option<Observation>,
    pub active: bool,
    /// Capture notices, including source loss and discontinuities. Their
    /// timestamps describe when the notice occurred, not missing media spans.
    pub events: VecDeque<CaptureEvent>,
    pub losses: Vec<CoverageLoss>,
    /// End of the settled prefix on the signed session media clock.
    /// Wait only for coverage beyond this point. Whole units may straddle it.
    pub settled_through_ns: i64,
}

/// Owns the consumer side of one capture session. Compressed bytes remain in
/// capture scratch. Poll regularly and consume selected leases before eviction.
pub struct RecordingMonitor {
    session: SessionId,
    capture: MonitorCapture,
    history: History,
    closed_at: Option<Duration>,
}

// A service-owned source supplies leases without transferring ownership of
// capture or revocation to the recorder.
struct MonitorCapture(Option<(CaptureSession, VisualMonitor)>);

impl MonitorCapture {
    fn leases_revoked(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|(capture, _)| capture.leases_revoked())
    }
}

impl RecordingMonitor {
    /// Use the same validated settings that opened the capture session.
    pub fn new(session: SessionId, capture: CaptureSession, settings: &Settings) -> Self {
        let mut monitor = Self::for_ingress(session, settings, capture.video_publication_wait());
        monitor.capture = MonitorCapture(Some((
            capture,
            VisualMonitor::new(settings.detector_config()),
        )));
        monitor
    }

    /// Attach the shared history to a service that owns capture and detection.
    pub(crate) fn for_ingress(
        session: SessionId,
        settings: &Settings,
        video_wait: Duration,
    ) -> Self {
        let config = settings.recording();
        let gop = Duration::from_secs(config.segment_seconds.into());
        let pre_roll = Duration::from_secs(config.pre_roll_seconds.into());
        let limit = if pre_roll.is_zero() {
            config.max_segment_bytes
        } else {
            config.pre_roll_bytes
        };
        let history = History::new(gop, pre_roll, video_wait, settings.audio().enabled, limit);
        Self {
            session,
            capture: MonitorCapture(None),
            history,
            closed_at: None,
        }
    }

    pub(crate) fn retain_ingress(&mut self, lease: MediaLease, now: Duration) {
        self.history.retain(lease, ns(now), &mut Vec::new());
    }

    pub(crate) fn settle_ingress(
        &mut self,
        now: Duration,
        interrupted: bool,
        rollover_boundaries: &[Range<i64>],
    ) {
        let now = ns(now);
        if !interrupted {
            self.history
                .expire_with_boundaries(now, rollover_boundaries, &mut Vec::new());
        }
        self.history.advance(now, interrupted);
    }

    /// Read the latest grayscale sample, coalesced events and the units queued
    /// when this poll began draining. The detector alone decides when activity
    /// stabilizes. Media waiting for the other track does not delay detection.
    pub fn poll(&mut self) -> MonitorUpdate {
        let (capture, visual) = self.capture.0.as_mut().expect("standalone monitor");
        let mut losses = Vec::new();
        let events = capture.take_events();
        let revoked = capture.leases_revoked();
        if self.closed_at.is_none() {
            self.closed_at = events
                .iter()
                .find(|event| {
                    event.source == Source::Camera && event.kind == EventKind::RetryExhausted
                })
                .map(|event| event.at);
            if revoked {
                self.closed_at.get_or_insert_with(|| capture.elapsed());
            }
        }
        let now = ns(self.closed_at.unwrap_or_else(|| capture.elapsed()));
        let observation = if self.closed_at.is_none() {
            capture.take_gray().map(|sample| visual.observe(sample))
        } else {
            None
        };
        if revoked {
            self.history.revoke(&mut losses);
        } else {
            self.history.expire(now, &mut losses);
            for _ in 0..capture.pending_units() {
                let Some(lease) = capture.take_unit() else {
                    break;
                };
                self.history.retain(lease, now, &mut losses);
            }
        }
        self.history.advance(now, self.closed_at.is_some());
        MonitorUpdate {
            session: self.session,
            observation,
            active: self.closed_at.is_none() && visual.active,
            events,
            losses,
            settled_through_ns: self.history.settled_through_ns,
        }
    }

    /// Retained whole units in presentation order. Use the timestamps to
    /// select pre-roll and closed IDRs. AAC units keep their original priming
    /// and padding metadata, including units with no playable samples.
    pub fn units(&self) -> impl Iterator<Item = &MediaLease> {
        self.retained().map(|unit| unit.lease.as_ref())
    }

    fn retained(&self) -> impl Iterator<Item = &RetainedUnit> {
        let [video, audio] = &self.history.tracks;
        let mut video = video.iter().peekable();
        let mut audio = audio.iter().peekable();
        std::iter::from_fn(move || {
            if self.capture.leases_revoked() {
                None
            } else if video_first(
                video.peek().map(|unit| unit.lease.as_ref()),
                audio.peek().map(|unit| unit.lease.as_ref()),
            ) {
                video.next()
            } else {
                audio.next()
            }
        })
    }

    /// Page-rounded scratch bytes of readable history.
    pub fn retained_bytes(&self) -> u64 {
        if self.capture.leases_revoked() {
            0
        } else {
            self.history.bytes
        }
    }

    /// Requested pre-trigger window. Whole units may straddle its endpoints.
    pub fn pre_roll_window(&self, trigger: Duration) -> Range<i64> {
        let end = ns(trigger);
        (end - self.history.pre_roll_ns).max(0)..end
    }

    /// Intervals absent from retained history within the settled portion of
    /// a selected window. An unsettled tail remains pending. A late unit
    /// adds coverage only after the boundary already settled on arrival.
    /// AAC priming covers no playable samples.
    pub fn missing(&self, source: Source, window: Range<i64>) -> Vec<Range<i64>> {
        let end = window.end.min(self.history.settled_through_ns);
        if self.capture.leases_revoked() {
            return missing(std::iter::empty(), window.start..end);
        }
        missing(
            self.history.tracks[source.index()]
                .iter()
                .filter_map(|unit| unit.coverage.clone()),
            window.start..end,
        )
    }

    /// Stop acquisition and revoke the retained capture leases. Poll once
    /// more to collect revocation reports.
    pub fn stop_capture(&mut self) -> Result<(), CaptureError> {
        let (capture, _) = self.capture.0.as_mut().expect("standalone monitor");
        self.closed_at.get_or_insert_with(|| capture.elapsed());
        capture.stop()
    }
}

struct VisualMonitor {
    detector: Detector,
    config: DetectorConfig,
    generation: Option<u64>,
    active: bool,
}

impl VisualMonitor {
    fn new(config: DetectorConfig) -> Self {
        Self {
            detector: Detector::new(config).expect("validated detector settings"),
            config,
            generation: None,
            active: false,
        }
    }

    fn observe(&mut self, sample: GraySample) -> Observation {
        let detection = if (sample.width, sample.height) == (self.config.width, self.config.height)
        {
            self.detector
                .observe_with_gap(
                    sample.timestamp,
                    &sample.pixels,
                    self.generation
                        .is_some_and(|generation| generation != sample.generation),
                )
                .map_err(SampleError::Frame)
        } else {
            Err(SampleError::Shape)
        };
        if let Ok(result) = detection {
            self.generation = Some(sample.generation);
            self.active = result.active;
        }
        Observation {
            at: sample.timestamp,
            generation: sample.generation,
            detection,
        }
    }
}

struct RetainedUnit {
    lease: Arc<MediaLease>,
    coverage: Option<Range<i64>>,
}

struct History {
    tracks: [VecDeque<RetainedUnit>; 2],
    ends: [Option<i64>; 2],
    audio: bool,
    pre_roll_ns: i64,
    lookahead_ns: [i64; 2],
    history_ns: i64,
    settled_through_ns: i64,
    bytes: u64,
    limit: u64,
}

impl History {
    fn new(
        gop: Duration,
        pre_roll: Duration,
        video_wait: Duration,
        audio: bool,
        limit: u64,
    ) -> Self {
        let audio_wait = if audio { 2 * gop } else { Duration::ZERO };
        Self {
            tracks: Default::default(),
            ends: [None, None],
            audio,
            pre_roll_ns: ns(pre_roll),
            lookahead_ns: [ns(video_wait), ns(audio_wait)],
            // Keep one GOP of consumption margin behind the lookahead.
            history_ns: ns(pre_roll + video_wait.max(audio_wait) + gop),
            settled_through_ns: i64::MIN,
            bytes: 0,
            limit,
        }
    }

    fn advance(&mut self, now: i64, closed: bool) {
        let through = |source: Source| {
            let index = source.index();
            let deadline = if closed {
                now
            } else {
                now - self.lookahead_ns[index]
            };
            self.ends[index].map_or(deadline, |end| end.max(deadline))
        };
        let mut settled = through(Source::Camera);
        if self.audio {
            settled = settled.min(through(Source::Microphone));
        }
        self.settled_through_ns = self.settled_through_ns.max(settled);
    }

    fn retain(&mut self, lease: MediaLease, now: i64, losses: &mut Vec<CoverageLoss>) {
        let unit = lease.info();
        let pts = unit.timing.presentation_ns;
        let source = match unit.codec {
            Codec::H264 { .. } => Source::Camera,
            Codec::AacLc { .. } => Source::Microphone,
        };
        if let Some(reason) = self.arrival_loss(unit, now) {
            losses.push(CoverageLoss { unit, reason });
            return;
        }
        let index = source.index();
        let coverage = self.arrival_coverage(source, unit);
        if let Some(span) = &coverage {
            self.ends[index] = Some(span.end);
        }
        if lease.scratch_bytes() > self.limit {
            losses.push(CoverageLoss {
                unit,
                reason: LossReason::HistoryBytes,
            });
            return;
        }
        self.bytes += lease.scratch_bytes();
        let track = &mut self.tracks[index];
        // Priming on reopen may precede the previous generation's tail.
        let index = track.partition_point(|old| old.lease.info().timing.presentation_ns <= pts);
        track.insert(
            index,
            RetainedUnit {
                lease: Arc::new(lease),
                coverage,
            },
        );
        while self.bytes > self.limit {
            // Keep at least one usable video fragment under audio pressure.
            let video = self.tracks[1].is_empty()
                || (self.tracks[0].len() > 1
                    && video_first(
                        self.tracks[0].front().map(|unit| unit.lease.as_ref()),
                        self.tracks[1].front().map(|unit| unit.lease.as_ref()),
                    ));
            self.remove(usize::from(!video), LossReason::HistoryBytes, losses);
        }
    }

    fn arrival_loss(&self, unit: UnitInfo, now: i64) -> Option<LossReason> {
        let end = playable_end(unit);
        if end <= now - self.history_ns {
            Some(LossReason::HistoryExpired)
        } else if !unit.timing.playable_duration.is_zero() && end <= self.settled_through_ns {
            Some(LossReason::LateUnit)
        } else {
            None
        }
    }

    fn arrival_coverage(&self, source: Source, unit: UnitInfo) -> Option<Range<i64>> {
        if unit.timing.playable_duration.is_zero() {
            return None;
        }
        let start = unit.timing.presentation_ns;
        // Independently rounded starts and durations can differ by one ns.
        let start = self.ends[source.index()]
            .filter(|&end| end.checked_add(1) == Some(start))
            .unwrap_or(start)
            .max(self.settled_through_ns);
        Some(start..playable_end(unit))
    }

    fn expire(&mut self, now: i64, losses: &mut Vec<CoverageLoss>) {
        self.expire_with_boundaries(now, &[], losses);
    }

    fn expire_with_boundaries(
        &mut self,
        now: i64,
        boundaries: &[Range<i64>],
        losses: &mut Vec<CoverageLoss>,
    ) {
        let cutoff = now - self.history_ns;
        if boundaries.iter().any(|window| window.start < cutoff) {
            for track in &mut self.tracks {
                track.retain(|unit| {
                    let info = unit.lease.info();
                    let end = playable_end(info);
                    let keep = end > cutoff
                        || boundaries.iter().any(|window| {
                            end > window.start && info.timing.presentation_ns < window.end
                        });
                    if !keep {
                        self.bytes -= unit.lease.scratch_bytes();
                        losses.push(CoverageLoss {
                            unit: info,
                            reason: LossReason::HistoryExpired,
                        });
                    }
                    keep
                });
            }
            return;
        }
        for index in 0..self.tracks.len() {
            while self.tracks[index]
                .front()
                .is_some_and(|unit| playable_end(unit.lease.info()) <= cutoff)
            {
                self.remove(index, LossReason::HistoryExpired, losses);
            }
        }
    }

    fn revoke(&mut self, losses: &mut Vec<CoverageLoss>) {
        for index in 0..self.tracks.len() {
            while !self.tracks[index].is_empty() {
                self.remove(index, LossReason::Revoked, losses);
            }
        }
    }

    fn remove(&mut self, index: usize, reason: LossReason, losses: &mut Vec<CoverageLoss>) {
        let lease = self.tracks[index]
            .pop_front()
            .expect("nonempty track")
            .lease;
        self.bytes -= lease.scratch_bytes();
        losses.push(CoverageLoss {
            unit: lease.info(),
            reason,
        });
    }
}

fn video_first(video: Option<&MediaLease>, audio: Option<&MediaLease>) -> bool {
    video.is_some_and(|video| {
        audio.is_none_or(|audio| {
            video.info().timing.presentation_ns <= audio.info().timing.presentation_ns
        })
    })
}

fn ns(time: Duration) -> i64 {
    i64::try_from(time.as_nanos()).unwrap_or(i64::MAX)
}

fn playable_end(unit: UnitInfo) -> i64 {
    unit.timing
        .presentation_ns
        .saturating_add(ns(unit.timing.playable_duration))
}

fn missing(spans: impl Iterator<Item = Range<i64>>, window: Range<i64>) -> Vec<Range<i64>> {
    let mut gaps = Vec::new();
    let mut covered = window.start;
    for span in spans {
        if covered >= window.end || span.start >= window.end {
            break;
        }
        if span.start > covered {
            gaps.push(covered..span.start);
        }
        covered = covered.max(span.end);
    }
    if covered < window.end {
        gaps.push(covered..window.end);
    }
    gaps
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        camera::{AudioFormat, RandomAccess, Timing, VideoFormat},
        detection::Transition,
    };

    #[test]
    fn sample_time_drives_calibration_and_the_only_quiet_window() {
        let mut visual = VisualMonitor::new(DetectorConfig {
            width: 4,
            height: 4,
            pixel_threshold: 20,
            min_changed_pixels: 4,
            min_sample_period: Duration::from_millis(100),
            max_sample_interval: Duration::from_millis(400),
            confirmation_time: Duration::from_millis(200),
            stabilization_time: Duration::from_millis(600),
            background_time_constant: Duration::from_millis(200),
        });
        let mut observe = |ms, generation, pixels| {
            let at = Duration::from_millis(ms);
            let observation = visual.observe(GraySample {
                generation,
                timestamp: at,
                width: 4,
                height: 4,
                pixels,
            });
            assert_eq!(observation.at, at);
            assert_eq!(observation.generation, generation);
            observation.detection.unwrap()
        };

        // Calibration, one-pixel noise and a slow drift through more than
        // the change threshold never start an incident.
        assert!(!observe(0, 1, vec![80; 16]).active);
        for step in 1..=35 {
            let mut frame = vec![80 + step as u8; 16];
            frame[0] = 155;
            assert!(!observe(step * 100, 1, frame).active);
        }

        // Rapid full-frame illumination qualifies after confirmation.
        assert!(!observe(3600, 1, vec![180; 16]).active);
        assert!(observe(3700, 1, vec![180; 16]).transition.is_none());
        assert_eq!(
            observe(3800, 1, vec![180; 16]).transition,
            Some(Transition::Activated)
        );
        assert!(observe(4100, 1, vec![180; 16]).active);
        // Renewed activity during quiet, a sample gap and a generation
        // change each reset the quiet interval.
        assert!(observe(4200, 1, vec![60; 16]).active);
        assert!(observe(4500, 1, vec![60; 16]).active);
        assert!(observe(5200, 1, vec![60; 16]).active);
        assert!(observe(5500, 1, vec![60; 16]).active);
        assert!(observe(5800, 2, vec![60; 16]).active);
        assert!(observe(6100, 2, vec![60; 16]).active);
        assert_eq!(
            observe(6400, 2, vec![60; 16]).transition,
            Some(Transition::Stabilized)
        );
        assert!(!observe(6500, 2, vec![0; 16]).active);
        assert!(!observe(6600, 2, vec![0; 16]).active);
        assert_eq!(
            observe(6700, 2, vec![0; 16]).transition,
            Some(Transition::Activated)
        );
    }

    #[test]
    fn history_retains_disjoint_preview_and_rollover_boundaries_within_budget() {
        let second = Duration::from_secs(1);
        let mut history = History::new(second, Duration::ZERO, Duration::ZERO, false, 3);
        let mut losses = Vec::new();
        for at in [1, 3, 5] {
            let at = at * second;
            history.retain(MediaLease::history_fixture(at), ns(at), &mut losses);
        }
        let preview = ns(second)..ns(2 * second);
        let rollover = ns(5 * second)..ns(6 * second);
        history.expire_with_boundaries(
            ns(8 * second),
            &[preview.clone(), rollover.clone()],
            &mut losses,
        );
        assert_eq!(losses.len(), 1);
        assert_eq!(losses[0].reason, LossReason::HistoryExpired);
        assert_eq!(losses[0].unit.timing.presentation_ns, ns(3 * second));
        assert_eq!(history.bytes, 2);

        for at in [8, 9] {
            let at = at * second;
            history.retain(MediaLease::history_fixture(at), ns(at), &mut losses);
        }
        assert_eq!(losses.len(), 2);
        assert_eq!(losses[1].reason, LossReason::HistoryBytes);
        assert_eq!(losses[1].unit.timing.presentation_ns, preview.start);
        assert_eq!(history.bytes, history.limit);

        history.expire_with_boundaries(ns(11 * second), &[rollover], &mut losses);
        assert_eq!(history.bytes, 1);
        history.expire(ns(11 * second), &mut losses);
        assert_eq!(history.bytes, 0);
    }

    #[test]
    fn settlement_waits_for_both_tracks_up_to_the_deadline() {
        let mut history = History::new(
            Duration::from_secs(1),
            Duration::ZERO,
            Duration::from_secs(6),
            true,
            64,
        );
        history.ends = [Some(1_000_000_000), None];
        history.advance(1_900_000_000, false);
        assert!(history.settled_through_ns < 0);
        history.ends[1] = Some(750_000_000);
        history.advance(2_000_000_000, false);
        assert_eq!(history.settled_through_ns, 750_000_000);
        history.advance(3_200_000_000, false);
        assert_eq!(history.settled_through_ns, 1_000_000_000);
        history.advance(7_500_000_000, false);
        assert_eq!(history.settled_through_ns, 1_500_000_000);
        history.advance(7_600_000_000, true);
        assert_eq!(history.settled_through_ns, 7_600_000_000);
    }

    #[test]
    fn late_video_keeps_a_whole_gop_without_filling_a_settled_gap() {
        let mut history = History::new(
            Duration::from_secs(1),
            Duration::ZERO,
            Duration::from_secs(6),
            false,
            64,
        );
        let unit = UnitInfo {
            timing: Timing {
                generation: 1,
                presentation_ns: 1_000_000_000,
                decode_ns: 1_000_000_000,
                playable_duration: Duration::from_secs(1),
            },
            codec: Codec::H264 {
                format: VideoFormat {
                    width: 160,
                    height: 90,
                    frames_per_second: 1,
                },
                boundary: RandomAccess::ClosedIdr,
                frames: 1,
            },
            bytes: 42,
        };
        history.advance(7_500_000_000, false);
        assert_eq!(history.settled_through_ns, 1_500_000_000);
        let settled_window = 1_000_000_000..history.settled_through_ns;
        let before = missing(std::iter::empty(), settled_window.clone());
        assert_eq!(before.as_slice(), std::slice::from_ref(&settled_window));

        assert_eq!(history.arrival_loss(unit, 7_500_000_000), None);
        let coverage = history.arrival_coverage(Source::Camera, unit);
        assert_eq!(coverage, Some(1_500_000_000..2_000_000_000));
        assert_eq!(
            missing(coverage.clone().into_iter(), settled_window),
            before
        );
        let gaps = missing(coverage.into_iter(), 1_000_000_000..2_000_000_000);
        assert_eq!(gaps, before);

        history.advance(8_000_000_000, false);
        assert_eq!(
            history.arrival_loss(unit, 8_000_000_000),
            Some(LossReason::LateUnit)
        );
    }

    #[test]
    fn selected_coverage_ignores_priming_and_padding() {
        let audio = |start, playable, priming, padding| UnitInfo {
            timing: Timing {
                generation: 1,
                presentation_ns: start,
                decode_ns: start,
                playable_duration: Duration::from_nanos(playable),
            },
            codec: Codec::AacLc {
                format: AudioFormat {
                    sample_rate_hz: 16_000,
                },
                samples: 1024,
                priming,
                padding,
            },
            bytes: 42,
        };
        let units = [
            audio(-32_000_000, 0, 1024, 0),
            audio(32_000_000, 64_000_000, 0, 0),
            audio(96_000_001, 32_000_000, 0, 512),
            audio(160_000_000, 64_000_000, 0, 0),
        ];
        let mut history = History::new(
            Duration::from_secs(1),
            Duration::ZERO,
            Duration::from_secs(6),
            true,
            64,
        );
        let spans = units.map(|unit| {
            let span = history.arrival_coverage(Source::Microphone, unit);
            if let Some(span) = &span {
                history.ends[Source::Microphone.index()] = Some(span.end);
            }
            span
        });
        assert_eq!(
            missing(spans.iter().flatten().cloned(), 0..192_000_000),
            vec![0..32_000_000, 128_000_001..160_000_000]
        );
        let gaps = missing(spans.into_iter().flatten(), 120_000_000..150_000_000);
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0], 128_000_001..150_000_000);
    }
}
