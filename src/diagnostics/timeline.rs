use std::{ops::Range, sync::Mutex, time::Duration};

use crate::{
    camera::{
        DIAGNOSTIC_FIRST_FLASH_NS as FIRST_FLASH, DIAGNOSTIC_FLASH_COUNT as FLASH_COUNT,
        DIAGNOSTIC_FLASH_PERIOD_NS as FLASH_PERIOD, DIAGNOSTIC_FLASH_WIDTH_NS as FLASH_WIDTH,
        Source, UnitInfo,
    },
    config::PREVIEW_SECONDS,
    encoding::nanos,
    orchestrator::SessionId,
    recording::preview_engine::Request,
    service::{EventMedia, EventMediaKind},
    storage::{IncidentId, MediaId, RecordingAllocation},
};

use super::{DiagnosticError, phase};

const SECOND: i64 = 1_000_000_000;
const FPS: i64 = 15;
const FRAME: i64 = SECOND / FPS;
const AUDIO_RATE: i64 = 16_000;
const AUDIO_PACKET: i64 = 64_000_000;
const HOST_GUARD: i64 = 140_000_000;
const PREVIEW: i64 = PREVIEW_SECONDS as i64 * SECOND;
const MAX_FRAGMENTS: usize = 2048;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Crop {
    pub video: Range<i64>,
    pub audio: Range<i64>,
}

#[derive(Clone, Debug)]
pub(crate) struct PreviewCrop {
    pub crop: Crop,
    pub generation: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Trigger {
    session: SessionId,
    generation: u64,
    at: i64,
}

pub(super) struct Recording {
    pub incident: IncidentId,
    pub media: MediaId,
    trigger: Trigger,
    minimum_end: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Schedule {
    pub flashes: Vec<Duration>,
    pub tones: Vec<Duration>,
    pub crop: Crop,
}

#[derive(Default)]
pub(crate) struct Trace(Mutex<Observations>);

struct PreviewObservation {
    media: MediaId,
    generation: u64,
    request: Request,
    crop: PreviewCrop,
    ready: bool,
}

#[derive(Default)]
struct Observations {
    detector: Option<(Trigger, i64)>,
    recorder: Option<(Trigger, RecordingAllocation)>,
    prefix: Vec<(MediaId, u64, Source, Range<i64>)>,
    original: Option<(MediaId, Crop)>,
    preview: Option<PreviewObservation>,
    #[cfg(test)]
    original_export_started: bool,
    #[cfg(test)]
    original_decode_started: bool,
    #[cfg(test)]
    schedules: Option<[Vec<Duration>; 2]>,
    #[cfg(test)]
    withhold_preview: bool,
    #[cfg(test)]
    preview_withheld: bool,
    #[cfg(test)]
    acknowledgements: usize,
}

impl Trace {
    pub(crate) fn activated(
        &self,
        session: SessionId,
        generation: u64,
        since: Duration,
        at: Duration,
    ) {
        self.0.lock().unwrap().detector.get_or_insert((
            Trigger {
                session,
                generation,
                at: ns(at),
            },
            ns(since),
        ));
    }

    pub(crate) fn allocated(
        &self,
        session: SessionId,
        generation: u64,
        at: Duration,
        allocation: RecordingAllocation,
    ) {
        self.0.lock().unwrap().recorder.get_or_insert((
            Trigger {
                session,
                generation,
                at: ns(at),
            },
            allocation,
        ));
    }

    pub(crate) fn committed(
        &self,
        allocation: RecordingAllocation,
        info: UnitInfo,
        coverage: Range<i64>,
    ) {
        let mut observed = self.0.lock().unwrap();
        if observed.prefix.len() < MAX_FRAGMENTS && !coverage.is_empty() {
            observed.prefix.push((
                allocation.media,
                info.timing.generation,
                info.codec.source(),
                coverage,
            ));
        }
    }

    pub(crate) fn original(&self, media: MediaId, crop: Crop) {
        let mut observed = self.0.lock().unwrap();
        if observed
            .recorder
            .is_some_and(|(_, allocation)| allocation.media == media)
        {
            observed.original = Some((media, crop));
        }
    }

    pub(crate) fn preview(
        &self,
        media: MediaId,
        generation: u64,
        request: Request,
        crop: PreviewCrop,
    ) {
        self.0.lock().unwrap().preview = Some(PreviewObservation {
            media,
            generation,
            request,
            crop,
            ready: false,
        });
    }

    pub(crate) fn preview_ready(&self, media: MediaId, generation: Option<u64>) {
        if let Some(observation) = self.0.lock().unwrap().preview.as_mut()
            && observation.media == media
            && Some(observation.generation) == generation
        {
            observation.ready = true;
        }
    }

    pub(crate) fn invalidate_preview(&self, media: MediaId) {
        let mut observed = self.0.lock().unwrap();
        if observed
            .preview
            .as_ref()
            .is_some_and(|observation| observation.media == media)
        {
            observed.preview = None;
        }
    }

    pub(super) fn recording(&self) -> Result<Option<Recording>, DiagnosticError> {
        let observed = self.0.lock().unwrap();
        let (Some((detector, since)), Some((trigger, allocation))) =
            (observed.detector, observed.recorder)
        else {
            return Ok(None);
        };
        // The detector only retains its confirmation start while successive
        // samples are significant and satisfy the sample-gap bound.
        if detector != trigger
            || !(FIRST_FLASH..FIRST_FLASH + FLASH_WIDTH).contains(&since)
            || !(since + 100_000_000..FIRST_FLASH + FLASH_WIDTH).contains(&trigger.at)
        {
            return Err(phase(
                "detector confirmation",
                "activation was outside the first flash or capture generation",
            ));
        }

        // Leave whole AAC packets after the five-second trigger window.
        let minimum_end = trigger.at + PREVIEW + 3 * AUDIO_PACKET;
        Ok(Some(Recording {
            incident: allocation.part.incident,
            media: allocation.media,
            trigger,
            minimum_end,
        }))
    }

    pub(super) fn covered(&self, recording: &Recording) -> bool {
        let observed = self.0.lock().unwrap();
        [Source::Camera, Source::Microphone]
            .into_iter()
            .all(|track| {
                observed.coverage_end(recording, track) >= recording.minimum_end + AUDIO_PACKET
            })
    }

    pub(super) fn original_schedule(
        &self,
        recording: &Recording,
    ) -> Result<Option<(EventMedia, Schedule)>, DiagnosticError> {
        let observed = self.0.lock().unwrap();
        let Some((id, crop)) = &observed.original else {
            return Ok(None);
        };
        let trigger = recording.trigger.at;
        // The publish request is an upper bound. Each MP4 track ends at
        // its last playable unit, which is the cut checked here.
        if *id != recording.media
            || crop.video.start > trigger
            || crop.audio.start > trigger
            || crop.video.end.min(crop.audio.end) < recording.minimum_end
            || observed.coverage_end(recording, Source::Camera) < crop.video.end
            || observed.coverage_end(recording, Source::Microphone) < crop.audio.end
        {
            return Err(phase(
                "original crop",
                "archive selection does not cover the committed window",
            ));
        }
        let media = EventMedia {
            event: recording.incident,
            kind: EventMediaKind::Recording,
            revision: id.revision(),
        };
        Ok(Some((media, marker_schedule(crop, "original crop")?)))
    }

    pub(crate) fn observed_preview(
        &self,
        revision: u64,
        output_generation: Option<u64>,
    ) -> Option<(Request, PreviewCrop)> {
        self.0
            .lock()
            .unwrap()
            .preview
            .as_ref()
            .filter(|observation| {
                observation.ready
                    && observation.media.revision() == revision
                    && Some(observation.generation) == output_generation
            })
            .map(|observation| (observation.request, observation.crop.clone()))
    }

    pub(super) fn preview_schedule(
        &self,
        recording: &Recording,
        media: EventMedia,
        output_generation: Option<u64>,
    ) -> Result<Schedule, DiagnosticError> {
        let (request, crop) = self
            .observed_preview(media.revision, output_generation)
            .ok_or_else(|| {
                phase(
                    "preview crop",
                    "published crop evidence is absent for the playback generation",
                )
            })?;
        if media.event != recording.incident
            || media.kind != EventMediaKind::Preview
            || request.part.incident != recording.incident
            || request.epoch != recording.trigger.session
            || request.trigger_ns != recording.trigger.at
            || request.end_ns != request.trigger_ns + PREVIEW
            || crop.generation != recording.trigger.generation
        {
            return Err(phase(
                "preview crop",
                "request does not match the recorded trigger",
            ));
        }
        verify_preview_crop(recording.trigger.at, &crop.crop)?;
        marker_schedule(&crop.crop, "preview crop")
    }

    #[cfg(test)]
    pub(super) fn with_preview_withheld() -> Self {
        Self(Mutex::new(Observations {
            withhold_preview: true,
            ..Observations::default()
        }))
    }

    #[cfg(test)]
    pub(crate) fn withholds_preview(&self) -> bool {
        self.0.lock().unwrap().withhold_preview
    }

    #[cfg(test)]
    pub(crate) fn mark_preview_withheld(&self) {
        self.0.lock().unwrap().preview_withheld = true;
    }

    #[cfg(test)]
    pub(super) fn preview_withheld(&self) -> bool {
        self.0.lock().unwrap().preview_withheld
    }

    #[cfg(test)]
    pub(super) fn original_export_started(&self) {
        self.0.lock().unwrap().original_export_started = true;
    }

    #[cfg(test)]
    pub(super) fn original_decode_started(&self) {
        self.0.lock().unwrap().original_decode_started = true;
    }

    #[cfg(test)]
    pub(super) fn decoding_original(&self) -> bool {
        self.0.lock().unwrap().original_decode_started
    }

    #[cfg(test)]
    pub(super) fn decoded_pair(&self, original: Vec<Duration>, preview: Vec<Duration>) {
        self.0.lock().unwrap().schedules = Some([original, preview]);
    }

    #[cfg(test)]
    pub(super) fn acknowledged(&self) {
        self.0.lock().unwrap().acknowledgements += 1;
    }

    #[cfg(test)]
    pub(super) fn acknowledgements(&self) -> usize {
        self.0.lock().unwrap().acknowledgements
    }

    #[cfg(test)]
    pub(super) fn capturing(&self) -> bool {
        self.0.lock().unwrap().recorder.is_some()
    }

    #[cfg(test)]
    pub(super) fn decoded(&self) -> bool {
        self.0.lock().unwrap().schedules.is_some()
    }

    #[cfg(test)]
    pub(super) fn schedules(&self) -> Option<[Vec<Duration>; 2]> {
        self.0.lock().unwrap().schedules.clone()
    }

    #[cfg(test)]
    pub(super) fn original_exported(&self) -> bool {
        self.0.lock().unwrap().original_export_started
    }
}

impl Observations {
    fn coverage_end(&self, recording: &Recording, track: Source) -> i64 {
        let mut end = recording.trigger.at;
        for (media, generation, source, span) in &self.prefix {
            if *media == recording.media
                && *generation == recording.trigger.generation
                && *source == track
                && span.start <= end
            {
                end = end.max(span.end);
            }
        }
        end
    }
}

fn ns(time: Duration) -> i64 {
    i64::try_from(time.as_nanos()).unwrap_or(i64::MAX)
}

fn verify_preview_crop(trigger: i64, crop: &Crop) -> Result<(), DiagnosticError> {
    // Match the source frame grid, microsecond MP4 edits and the encoder's
    // ceil-to-first-sample plus floor-of-duration PCM selection.
    let first_video = trigger + (frame_at_or_after(trigger) - trigger) / 1_000 * 1_000;
    let first_audio = (trigger * AUDIO_RATE + SECOND - 1) / SECOND;
    let expected = Crop {
        video: first_video..trigger + PREVIEW,
        audio: nanos(first_audio, AUDIO_RATE)
            ..nanos(first_audio + PREVIEW * AUDIO_RATE / SECOND, AUDIO_RATE),
    };
    if *crop != expected || (crop.video.end - crop.video.start - PREVIEW).abs() > HOST_GUARD {
        return Err(phase(
            "preview crop",
            "published audio or video endpoints differ from the five-second trigger window",
        ));
    }
    Ok(())
}

fn frame_at_or_after(at: i64) -> i64 {
    let frame = at * FPS / SECOND;
    nanos(frame + i64::from(nanos(frame, FPS) < at), FPS)
}

fn marker_schedule(crop: &Crop, stage: &'static str) -> Result<Schedule, DiagnosticError> {
    if crop.video.is_empty()
        || crop.audio.is_empty()
        || crop.video.start < 0
        || crop.video.end > 60 * SECOND
        || crop.audio.end > 60 * SECOND
    {
        return Err(phase(stage, "invalid source timeline"));
    }
    // The guard is evaluated against frame onsets. Use the actual video
    // cadence and the maximum AAC frame duration to leave room for the audio
    // guard's last timestamp. An uncertain interior boundary is a failure.
    let last_offset = ((crop.video.end - crop.video.start) * FPS - 1) / SECOND;
    let last_video = crop.video.start + nanos(last_offset, FPS);
    let interior_start = crop.video.start.max(crop.audio.start) + HOST_GUARD;
    let latest_end = last_video.min(crop.audio.end) - HOST_GUARD;
    let earliest_end = last_video.min(crop.audio.end - AUDIO_PACKET) - HOST_GUARD;
    let mut flashes = Vec::new();
    let mut tones = Vec::new();
    let first_output_flash = frame_at_or_after(FIRST_FLASH);
    if first_output_flash - FLASH_PERIOD + FRAME >= interior_start {
        return Err(phase(stage, "crop includes the stable detector prelude"));
    }
    // Both muxers keep the source cadence. Subtract frame indices before
    // converting to nanoseconds so independent endpoint rounding cannot add
    // or remove a tick at the decode verifier's tolerance boundary.
    let frame_index = |time| (time * FPS + SECOND / 2) / SECOND;
    let first_frame = frame_index(crop.video.start);
    for flash in (first_output_flash..crop.video.end)
        .step_by(FLASH_PERIOD as usize)
        .take(FLASH_COUNT)
    {
        if flash + FRAME < interior_start || flash > latest_end {
            continue;
        }
        if flash < interior_start || flash + FRAME > earliest_end {
            return Err(phase(stage, "marker lacks clearance at an interior guard"));
        }
        let relative = nanos(frame_index(flash) - first_frame, FPS);
        flashes.push(Duration::from_nanos(relative as u64));
        let tone = FIRST_FLASH + flash - first_output_flash;
        let first_sample = (tone * AUDIO_RATE + SECOND - 1) / SECOND;
        tones.push(Duration::from_nanos(
            (nanos(first_sample, AUDIO_RATE) - crop.video.start) as u64,
        ));
    }
    if flashes.len() < 2 {
        return Err(phase(stage, "fewer than two interior source markers"));
    }
    Ok(Schedule {
        flashes,
        tones,
        crop: crop.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exact_preview() -> (i64, Crop) {
        let trigger = nanos(39, FPS);
        (
            trigger,
            Crop {
                video: trigger..trigger + PREVIEW,
                audio: trigger..trigger + PREVIEW,
            },
        )
    }

    #[test]
    fn derives_ordered_source_markers_relative_to_first_video_frame() {
        let (trigger, crop) = exact_preview();
        verify_preview_crop(trigger, &crop).unwrap();
        assert_eq!(
            marker_schedule(&crop, "preview").unwrap().flashes,
            [866_666_666, 1_866_666_666, 2_866_666_666, 3_866_666_666].map(Duration::from_nanos),
        );
        assert_eq!(
            marker_schedule(&crop, "preview").unwrap().tones,
            [820, 1820, 2820, 3820].map(Duration::from_millis),
        );
    }

    #[test]
    fn rejects_guard_ambiguity_and_missing_markers() {
        for crop in [
            Crop {
                video: 0..2 * SECOND,
                audio: 0..2 * SECOND,
            },
            Crop {
                video: 2_350_000_000..6 * SECOND,
                audio: 2_350_000_000..6 * SECOND,
            },
        ] {
            assert!(marker_schedule(&crop, "preview").is_err());
        }
    }

    #[test]
    fn exact_preview_endpoints_are_required_even_with_matching_markers() {
        let (trigger, exact) = exact_preview();
        let markers = marker_schedule(&exact, "preview").unwrap();
        for bad in [
            Crop {
                video: exact.video.start..exact.video.end - 10_000_000,
                audio: exact.audio.clone(),
            },
            Crop {
                video: exact.video.clone(),
                audio: exact.audio.start + 9_000_000..exact.audio.end + 9_000_000,
            },
        ] {
            assert_eq!(
                marker_schedule(&bad, "preview").unwrap().flashes,
                markers.flashes
            );
            assert!(verify_preview_crop(trigger, &bad).is_err());
        }
    }
}
