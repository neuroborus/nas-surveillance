set shell := ["bash", "-eu", "-o", "pipefail", "-c"]

default:
    @just --list

check-repo:
    python3 tools/check_repository.py

check-rust:
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps
    cargo test --locked --workspace

check: check-repo
    if test -f Cargo.toml; then just check-rust; else printf '%s\n' 'Rust gate is inapplicable until the application crate exists.'; fi

check-media:
    command -v ffmpeg
    command -v ffprobe
    cargo test --locked --lib camera::tests::v4l2_ -- --ignored
    cargo test --locked --lib service::tests:: -- --ignored --skip hosted_manual_media_
    cargo test --locked --test media_capture --test media_recording -- --ignored
    cargo test --locked --lib hosted_manual_media_ -- --ignored --test-threads=1
    cargo test --locked --test transfer -- --ignored --test-threads=1
    cargo test --locked --lib diagnostic_media::tests:: -- --ignored
    cargo test --locked --lib diagnostics::tests:: -- --ignored --test-threads=1
    cargo test --locked --test cli_entrypoint shutdown::binary_diagnostic_ -- --ignored --test-threads=1
    cargo test --locked --lib adapters::telegram::tests::automatic_delivery:: -- --ignored --test-threads=1

[positional-arguments]
check-container *args:
    python3 tools/check_container.py "$@"
