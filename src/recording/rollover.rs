//! Settled closed-GOP cuts for the archive recorder.

use std::time::Duration;

use super::{RecordingMonitor, mp4, playable_end};
use crate::camera::Codec;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PartCut {
    pub at: Duration,
    pub audio_changed: bool,
}

#[derive(Default)]
pub(crate) struct CutPlanner {
    origin: Option<i64>,
    last_end: i64,
    scanned_through: i64,
    audio: Option<u64>,
}

impl CutPlanner {
    pub(crate) fn plan(
        &mut self,
        monitor: &RecordingMonitor,
        through: i64,
        floor: i64,
        strict: bool,
        cap: i64,
    ) -> Option<PartCut> {
        let mut pending = None;
        let settled = through.min(monitor.history.settled_through_ns);
        let mut units = monitor.retained().map(|unit| unit.lease.info());
        let mut audio = monitor
            .retained()
            .map(|unit| unit.lease.info())
            .filter(|unit| {
                matches!(
                    unit.codec,
                    Codec::AacLc {
                        priming: 0,
                        padding: 0,
                        ..
                    }
                )
            })
            .filter(|unit| playable_end(*unit) > floor)
            .peekable();
        while pending.is_none() {
            let Some(video) = units.find(|unit| {
                let Codec::H264 { format, .. } = unit.codec else {
                    return false;
                };
                let start = unit.timing.presentation_ns;
                start >= self.scanned_through
                    && if strict {
                        mp4::gop_at_or_after(start, format.frames_per_second, floor)
                    } else {
                        playable_end(*unit) > floor
                    }
            }) else {
                break;
            };
            let Codec::H264 { format, frames, .. } = video.codec else {
                unreachable!()
            };
            let start = video.timing.presentation_ns;
            let end = mp4::gop_end(start, format.frames_per_second, frames);
            if end > settled {
                break;
            }
            // Match selection's cap accounting when leading audio is
            // separated from the first video by a capture gap.
            if self.origin.is_none() {
                while audio.peek().is_some_and(|unit| {
                    let origin = unit.timing.presentation_ns;
                    origin < start
                        && !mp4::gop_fits(origin, cap, start, format.frames_per_second, frames)
                }) {
                    audio.next();
                }
            }
            // The first complete AAC unit may lead the first picture.
            let origin = audio
                .peek()
                .map_or(start, |unit| unit.timing.presentation_ns.min(start));
            while audio
                .peek()
                .is_some_and(|unit| playable_end(*unit) <= start)
            {
                audio.next();
            }
            let audio_generation = audio
                .peek()
                .filter(|unit| unit.timing.presentation_ns < end)
                .map(|unit| unit.timing.generation);
            pending = self.observe(
                cap,
                origin,
                start,
                format.frames_per_second,
                frames,
                audio_generation,
            );
        }
        if pending.is_none()
            && let Some(origin) = self.origin
            && settled >= origin + cap
            && through > self.last_end
        {
            pending = Some(PartCut {
                at: Duration::from_nanos(self.last_end as u64),
                audio_changed: false,
            });
        }

        pending
    }

    pub(crate) fn safe_end(&self) -> Option<i64> {
        self.origin.map(|_| self.last_end)
    }

    fn observe(
        &mut self,
        cap: i64,
        origin: i64,
        start: i64,
        fps: u32,
        frames: u32,
        audio: Option<u64>,
    ) -> Option<PartCut> {
        let end = mp4::gop_end(start, fps, frames);
        if self.origin.is_some() && !mp4::gop_at_or_after(start, fps, self.last_end) {
            self.scanned_through = start + 1;
            return None;
        }
        let first = self.origin.is_none();
        let base = *self.origin.get_or_insert(origin);
        let fits = mp4::gop_fits(base, cap, start, fps, frames);
        let audio_changed = !first && self.audio != audio;
        let cut = if !first && !fits {
            self.last_end
        } else if audio_changed {
            start
        } else {
            self.last_end = end;
            self.scanned_through = start + 1;
            self.audio = audio;
            return None;
        };
        Some(PartCut {
            at: Duration::from_nanos(cut as u64),
            audio_changed: fits && audio_changed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recording::ns;

    const SECOND: i64 = 1_000_000_000;

    #[test]
    fn rolling_cut_counts_pre_roll_at_exactly_one_hour() {
        let start = 25 * SECOND;
        let cap = 3600 * SECOND;
        let trigger = start + 3 * SECOND;
        let mut planner = CutPlanner::default();
        for offset in 0..3600 {
            assert_eq!(
                planner.observe(cap, start, start + offset * SECOND, 15, 15, Some(1)),
                None
            );
        }
        let cut = planner
            .observe(cap, start, start + cap, 15, 15, Some(1))
            .unwrap();
        assert_eq!(ns(cut.at), start + cap);
        assert_eq!(ns(cut.at) - trigger, 3597 * SECOND);
        assert!(!cut.audio_changed);
    }

    #[test]
    fn rolling_cut_counts_adjacent_gops_with_transport_rounding() {
        let mut planner = CutPlanner::default();
        let first = 100_000_000;
        let cap = 2 * SECOND;
        assert_eq!(planner.observe(cap, first, first, 10, 10, None), None);
        assert_eq!(
            planner.observe(cap, first, first + SECOND - 4_166, 10, 10, None),
            None
        );
        assert_eq!(planner.safe_end(), Some(first + cap));
    }

    #[test]
    fn sparse_gops_and_leading_audio_move_the_cut_to_the_last_safe_end() {
        let mut planner = CutPlanner::default();
        let cap = 4 * SECOND;
        assert_eq!(planner.observe(cap, 0, SECOND, 13, 13, Some(1)), None);
        // No usable IDR between 2 and 3 seconds, and the next GOP
        // crosses the true cap when the leading AAC is included.
        let cut = planner
            .observe(cap, 0, 3 * SECOND, 13, 26, Some(1))
            .unwrap();
        assert_eq!(ns(cut.at), 2 * SECOND);
        assert!(!cut.audio_changed);
    }
}
