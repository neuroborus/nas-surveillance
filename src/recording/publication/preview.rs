//! Independent bounded preparation over caller-owned recording descriptors.

pub mod descriptor;
mod encode;
mod workspace;

const PREVIEW_AUDIO_WORK_BYTES: u64 = 4 * 1024 * 1024;
const FRAGMENTS: usize = 640;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreviewFailure {
    NoPlayablePrefix,
    IncompleteWindow,
    PreparationLimit,
    Encoding,
}
