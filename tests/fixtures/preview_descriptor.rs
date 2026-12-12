use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    sync::atomic::AtomicBool,
};

use nas_surveillance::recording::{
    StageLossReason,
    preview_engine::{
        Grant, Identity, Prefix, PrepareError, PreparedPreview, ReadClaim, Request, Seal,
        WriteClaim, prepare,
    },
};

use super::*;

pub(super) struct Claims {
    spool: File,
    lock: File,
    source: PathBuf,
    journal: PathBuf,
    seal: Option<Seal>,
    pub(super) output: PathBuf,
    request: Request,
}

impl Claims {
    pub(super) fn new(fixture: &Fixture, request: Request) -> Self {
        let stage = fixture.stage();
        let lock_path = fixture.directory.join("descriptor-owner");
        if !lock_path.exists() {
            File::create(&lock_path).unwrap();
        }
        let lock = File::open(lock_path).unwrap();
        assert_eq!(lock_op(&lock), 0);
        Self {
            spool: File::open(fixture.spool()).unwrap(),
            lock,
            source: stage.join("media"),
            journal: stage.join("journal"),
            seal: fs::read_to_string(stage.join("seal")).ok().map(|seal| {
                let mut fields = seal.split_ascii_whitespace();
                assert_eq!(fields.next(), Some("end"));
                let end_ns = fields.next().unwrap().parse().unwrap();
                let loss =
                    seal.lines()
                        .nth(1)
                        .map(|line| match line.split_ascii_whitespace().nth(1) {
                            Some("queue-full") => StageLossReason::QueueFull,
                            Some("reservation-full") => StageLossReason::ReservationFull,
                            Some("revoked") => StageLossReason::Revoked,
                            Some("read") => StageLossReason::Read,
                            Some("write") => StageLossReason::Write,
                            other => panic!("unexpected staging loss {other:?}"),
                        });
                Seal { end_ns, loss }
            }),
            output: fixture.spool().join("descriptor.mp4"),
            request,
        }
    }

    fn grant(&self, request: Request) -> Grant<'_> {
        let source = read_claim(&self.source);
        let journal = read_claim(&self.journal);
        let records = fs::read(&self.journal).unwrap();
        let start = records.iter().position(|&b| b == b'\n').unwrap() as u64 + 1;
        let output = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&self.output)
            .unwrap();
        Grant {
            request,
            spool: &self.spool,
            owner_lock: &self.lock,
            prefix: Prefix {
                source_len: committed_len(&records[start as usize..]),
                journal_records: start..records.len() as u64,
                seal: self.seal,
            },
            source,
            journal,
            output: WriteClaim {
                identity: Identity::of(&output).unwrap(),
                file: output,
            },
            transient_bytes: request.transient_charge(&self.spool).unwrap(),
        }
    }

    pub(super) fn prepare(&self) -> Result<PreparedPreview, PrepareError> {
        let output = prepare(
            self.request,
            self.grant(self.request),
            Instant::now() + seconds(30.0),
            &AtomicBool::new(false),
        )?;
        let expected = fs::read(&self.output).unwrap();
        let mut read = Vec::new();
        assert_eq!(
            output.reader().unwrap().read_to_end(&mut read).unwrap() as u64,
            output.len()
        );
        assert_eq!(read, expected);
        assert_eq!(
            output.identity,
            Identity::of(&File::open(&self.output).unwrap()).unwrap()
        );
        Ok(output)
    }

    pub(super) fn assert_exact_ceiling(&self, bytes: u64) {
        fs::remove_file(&self.output).unwrap();
        let request = Request {
            output_bytes: bytes,
            ..self.request
        };
        let mut grant = self.grant(request);
        grant.output.file = OpenOptions::new().write(true).open(&self.output).unwrap();
        let claimed = grant.output.identity;
        let displaced = self.output.with_extension("claimed");
        fs::rename(&self.output, &displaced).unwrap();
        fs::write(&self.output, b"foreign").unwrap();
        let output = prepare(
            request,
            grant,
            Instant::now() + seconds(30.0),
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(output.len(), bytes);
        assert_eq!(output.identity, claimed);
        assert_eq!(fs::metadata(&displaced).unwrap().len(), bytes);
        assert_eq!(fs::read(&self.output).unwrap(), b"foreign");
        fs::remove_file(displaced).unwrap();
        fs::remove_file(&self.output).unwrap();
        let request = Request {
            output_bytes: bytes - 1,
            ..request
        };
        assert!(matches!(
            prepare(
                request,
                self.grant(request),
                Instant::now() + seconds(30.0),
                &AtomicBool::new(false)
            ),
            Err(PrepareError::Failed(PreviewFailure::PreparationLimit))
        ));
        assert_eq!(fs::metadata(&self.output).unwrap().len(), bytes - 1);
    }

    fn assert_sealed_replay(&self, selected: Range<i64>) {
        let run = |grant| {
            prepare(
                self.request,
                grant,
                Instant::now() + seconds(30.0),
                &AtomicBool::new(false),
            )
        };
        for loss in [StageLossReason::QueueFull, StageLossReason::ReservationFull] {
            let mut grant = self.grant(self.request);
            grant.prefix.seal = Some(Seal {
                end_ns: selected.end,
                loss: Some(loss),
            });
            assert!(matches!(
                run(grant),
                Err(PrepareError::Failed(PreviewFailure::PreparationLimit))
            ));
            assert_eq!(fs::metadata(&self.output).unwrap().len(), 0);
            fs::remove_file(&self.output).unwrap();
        }

        let mut grant = self.grant(self.request);
        let mut journal = fs::read(&self.journal).unwrap();
        let through_last_commit = journal
            .split_inclusive(|&byte| byte == b'\n')
            .scan(0, |offset, line| {
                *offset += line.len();
                Some((*offset, line))
            })
            .filter(|(_, line)| line.starts_with(b"commit ") && line.ends_with(b"\n"))
            .map(|(offset, _)| offset)
            .last()
            .unwrap();
        journal.truncate(through_last_commit);
        let offset = grant.prefix.source_len;
        writeln!(
            journal,
            "intent {offset} 1 1 {} {} 66666666 0 0 h264-idr 160 90 15 1",
            selected.end, selected.end
        )
        .unwrap();
        let path = self.output.with_extension("journal");
        fs::write(&path, &journal).unwrap();
        grant.journal = read_claim(&path);
        grant.prefix.journal_records.end = journal.len() as u64;
        grant.prefix.seal = Some(Seal {
            end_ns: selected.end,
            loss: Some(StageLossReason::Write),
        });
        let recovered = run(grant).unwrap();
        assert_eq!(recovered.selected_ns, selected);
        assert!(recovered.audio);
        fs::remove_file(path).unwrap();
        fs::remove_file(&self.output).unwrap();
    }

    fn assert_bad_grants(&self) {
        let mut grant = self.grant(self.request);
        grant.transient_bytes -= 1;
        let run = |grant| {
            prepare(
                self.request,
                grant,
                Instant::now() + seconds(30.0),
                &AtomicBool::new(false),
            )
        };
        assert!(matches!(
            run(grant),
            Err(PrepareError::Failed(PreviewFailure::PreparationLimit))
        ));
        assert_eq!(fs::metadata(&self.output).unwrap().len(), 0);
        fs::remove_file(&self.output).unwrap();

        let mut grant = self.grant(self.request);
        let displaced = self.output.with_extension("claimed");
        fs::rename(&self.output, &displaced).unwrap();
        let mut other = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&self.output)
            .unwrap();
        grant.output.file = other.try_clone().unwrap();
        assert!(matches!(
            run(grant),
            Err(PrepareError::Retry(PublicationError::Conflict))
        ));
        assert_eq!(other.metadata().unwrap().len(), 0);
        other.write_all(b"foreign").unwrap();
        fs::remove_file(displaced).unwrap();
        fs::remove_file(&self.output).unwrap();

        let mut grant = self.grant(self.request);
        grant.prefix.source_len = 1;
        assert!(matches!(
            run(grant),
            Err(PrepareError::Retry(PublicationError::InvalidJournal))
        ));
        fs::remove_file(&self.output).unwrap();

        let mut grant = self.grant(self.request);
        let invalid = self.output.with_extension("journal");
        fs::write(&invalid, b"intent invalid record\n").unwrap();
        grant.journal = read_claim(&invalid);
        grant.prefix.journal_records = 0..fs::metadata(&invalid).unwrap().len();
        assert!(matches!(
            run(grant),
            Err(PrepareError::Retry(PublicationError::InvalidJournal))
        ));
        fs::remove_file(invalid).unwrap();
        fs::remove_file(&self.output).unwrap();

        let mut grant = self.grant(self.request);
        let invalid = self.output.with_extension("source");
        File::create(&invalid)
            .unwrap()
            .set_len(grant.prefix.source_len)
            .unwrap();
        grant.source = read_claim(&invalid);
        assert!(matches!(
            run(grant),
            Err(PrepareError::Failed(PreviewFailure::Encoding))
        ));
        assert_eq!(fs::metadata(&self.output).unwrap().len(), 0);
        fs::remove_file(invalid).unwrap();
        fs::remove_file(&self.output).unwrap();

        let mut grant = self.grant(self.request);
        grant.prefix.journal_records.end = grant.prefix.journal_records.start;
        assert!(matches!(
            run(grant),
            Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))
        ));
        fs::remove_file(&self.output).unwrap();
    }
}

pub(super) fn checked_offsets(path: &Path) -> (u64, Range<u64>) {
    let journal = fs::read(path).unwrap();
    let start = journal.iter().position(|&b| b == b'\n').unwrap() + 1;
    let end = journal.iter().rposition(|&b| b == b'\n').unwrap() + 1;
    (
        committed_len(&journal[start..end]),
        start as u64..end as u64,
    )
}

fn committed_len(records: &[u8]) -> u64 {
    let mut lines = records.split_inclusive(|&byte| byte == b'\n');
    let mut end = 0;
    while let (Some(intent), Some(commit)) = (lines.next(), lines.next()) {
        if !commit.ends_with(b"\n") {
            break;
        }
        let mut intent = std::str::from_utf8(intent)
            .unwrap()
            .split_ascii_whitespace();
        assert_eq!(intent.next(), Some("intent"));
        assert_eq!(intent.next().unwrap().parse::<u64>().unwrap(), end);
        assert_eq!(commit, format!("commit {end}\n").as_bytes());
        end += intent.next().unwrap().parse::<u64>().unwrap();
    }
    end
}

fn read_claim(path: &Path) -> ReadClaim {
    let file = File::open(path).unwrap();
    ReadClaim {
        identity: Identity::of(&file).unwrap(),
        file,
    }
}

fn lock_op(file: &File) -> i32 {
    // SAFETY: the fixture owns the live lock descriptor.
    unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) }
}

pub(super) fn epoch(fixture: &Fixture) -> SessionId {
    let (_, Some(MediaEffect::Acquire(epoch))) =
        Orchestrator::new(DesiredState::Armed, fixture.settings.control_origins())
    else {
        panic!("initial capture epoch");
    };
    epoch
}

pub(super) fn assert_faststart(output: &PreparedPreview) {
    let mut bytes = Vec::new();
    output.reader().unwrap().read_to_end(&mut bytes).unwrap();
    let mut top_level = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() {
        let size = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        assert!(size >= 8 && size <= bytes.len() - offset);
        top_level.push(&bytes[offset + 4..offset + 8]);
        offset += size;
    }
    let moov = top_level.iter().position(|name| *name == b"moov").unwrap();
    let mdat = top_level.iter().position(|name| *name == b"mdat").unwrap();
    assert!(moov < mdat);
}

pub(super) fn interruptible_worker(fixture: &Fixture, request: Request, phase: &str) {
    const INHERITED_LIMIT: u64 = 512 * 1024;
    if phase == "pool" {
        assert_archive_can_write_with_paused_preview(fixture, request);
        return;
    }
    let claims = Claims::new(fixture, request);
    let cancel = AtomicBool::new(false);
    let deadline = Instant::now() + seconds(if phase == "timeout" { 3.0 } else { 15.0 });
    let signal = fixture.directory.join("descriptor-cancel");
    if matches!(phase, "short" | "signal" | "inherited-short") {
        let inherited = phase == "inherited-short";
        if inherited {
            let limit = libc::rlimit {
                rlim_cur: INHERITED_LIMIT,
                rlim_max: INHERITED_LIMIT,
            };
            // SAFETY: this dedicated fixture subprocess owns its limit.
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limit) }, 0);
        }
        let request = Request {
            output_bytes: if inherited { 2 * INHERITED_LIMIT } else { 16 },
            ..claims.request
        };
        let result = prepare(request, claims.grant(request), deadline, &cancel);
        assert!(
            matches!(
                result,
                Err(PrepareError::Failed(PreviewFailure::PreparationLimit))
            ),
            "{result:?}"
        );
        assert_eq!(
            fs::metadata(&claims.output).unwrap().len(),
            if inherited { INHERITED_LIMIT } else { 16 }
        );
        return;
    }
    let result = thread::scope(|scope| {
        let watch = scope.spawn(|| {
            while !signal.exists() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            if signal.exists() {
                cancel.store(true, Ordering::Release);
            }
        });
        let result = prepare(
            claims.request,
            claims.grant(claims.request),
            deadline,
            &cancel,
        );
        fs::write(&signal, b"").unwrap();
        watch.join().unwrap();
        result
    });
    if phase == "timeout" {
        assert!(
            matches!(
                result,
                Err(PrepareError::Failed(PreviewFailure::PreparationLimit))
            ),
            "{result:?}"
        );
    } else {
        assert!(matches!(result, Err(PrepareError::Cancelled)), "{result:?}");
    }
}

fn assert_archive_can_write_with_paused_preview(fixture: &Fixture, request: Request) {
    use nas_surveillance::storage::{
        MediaError, MediaProducer, MediaStorage, OwnedPreviewInput, OwnedPreviewRequest,
        PreviewCustody,
    };
    use std::sync::Mutex;

    let state = fixture.directory.join("pool-state");
    let archive = fixture.directory.join("pool-archive");
    let spool = fixture.directory.join("pool-spool");
    let settings = settings(&[
        ("/data/state", state.to_str().unwrap()),
        ("/data/recordings", archive.to_str().unwrap()),
        ("/data/spool", spool.to_str().unwrap()),
        ("10000000000", "1"),
    ]);
    let mut store = MediaStorage::open_for_owned_previews(&settings).unwrap();
    let part = store
        .start_owned_preview_incident(OwnedPreviewRequest {
            epoch: request.epoch,
            trigger_ns: request.trigger_ns,
            end_ns: request.end_ns,
            clock_ns: request.trigger_ns,
            clock_ms: 10_000,
            source_bytes: request.source_bytes,
            journal_bytes: request.journal_bytes,
            output_bytes: request.output_bytes,
            custody: PreviewCustody::Independent,
        })
        .unwrap();
    store
        .close_owned_preview(part.incident, request.epoch, request.end_ns)
        .unwrap();
    let archive_media = store.begin_archive(part).unwrap();
    let mut writer = store.grow(archive_media, 4096, 4096).unwrap().source;
    let store = Mutex::new(store);
    let cancel = AtomicBool::new(false);
    let stage = fixture.stage();
    let source = File::open(stage.join("media")).unwrap();
    let journal = File::open(stage.join("journal")).unwrap();
    let (source_end, journal_records) = checked_offsets(&stage.join("journal"));
    let checkpoint = fixture.directory.join("descriptor-checkpoint");
    let deadline = Instant::now() + seconds(10.0);
    thread::scope(|scope| {
        let preview = scope.spawn(|| {
            MediaProducer::new(&store).produce_owned_preview(
                part.incident,
                Some(OwnedPreviewInput {
                    request: Request { part, ..request },
                    source: &source,
                    journal: &journal,
                    source_end,
                    journal_records,
                    coverage_end_ns: request.end_ns,
                    interrupted: true,
                }),
                20_000,
                deadline,
                &cancel,
            )
        });
        let child_pid = loop {
            if let Ok(record) = fs::read_to_string(&checkpoint)
                && let Some((pid, bytes, requested)) = write_checkpoint(&record)
            {
                assert!(bytes > 0 && bytes == requested);
                break pid;
            }
            assert!(!preview.is_finished() && Instant::now() < deadline);
            thread::sleep(Duration::from_millis(5));
        };
        writer
            .write_all(b"archive append during paused encoding")
            .unwrap();
        assert!(!preview.is_finished());
        assert!(Path::new(&format!("/proc/{child_pid}")).exists());
        cancel.store(true, Ordering::Release);
        assert_eq!(preview.join().unwrap(), Err(MediaError::Unavailable));
        assert!(!Path::new(&format!("/proc/{child_pid}")).exists());
    });
}

pub(super) fn exercise_recovery(
    fixture: &Fixture,
    request: Request,
    test: &str,
    role_var: &str,
    directory_var: &str,
) -> i64 {
    // A killed capture can leave an incomplete journal line and source bytes
    // outside the owner's committed prefix.
    let stage = fixture.stage();
    for (name, tail) in [("journal", &b"intent "[..]), ("media", b"uncommitted")] {
        OpenOptions::new()
            .append(true)
            .open(stage.join(name))
            .unwrap()
            .write_all(tail)
            .unwrap();
    }
    let wrapper_dir = fixture.directory.join("descriptor-bin");
    fs::create_dir(&wrapper_dir).unwrap();
    let hook = wrapper_dir.join("checkpoint.so");
    assert!(
        ProcessCommand::new("cc")
            .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror"])
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/fixtures/preview_write_checkpoint.c")
            )
            .arg("-o")
            .arg(&hook)
            .env("TMPDIR", &wrapper_dir)
            .status()
            .unwrap()
            .success()
    );
    let wrapper = wrapper_dir.join("ffmpeg");
    fs::write(
        &wrapper,
        r#"#!/bin/sh
set -eu
for arg do
    case "$arg" in
      +faststart) operation=encode ;;
      rawvideo) operation=decode ;;
      /proc/self/fd/*) output=$arg ;;
    esac
done
program=${0##*/}
if [ "$program" = ffprobe ]; then
    operation=probe
fi
case "${operation:-}:$DESCRIPTOR_PAUSE" in
    encode:encode|encode:timeout|encode:abrupt|encode:pool|encode:short|encode:signal|encode:inherited-short|decode:decode)
        export DESCRIPTOR_WRITE_TARGET="$output" LD_PRELOAD="$DESCRIPTOR_HOOK"
        ;;
    probe:probe)
        export DESCRIPTOR_REPORT=1 LD_PRELOAD="$DESCRIPTOR_HOOK"
        ;;
esac
PATH="$DESCRIPTOR_ORIGINAL_PATH" exec "$program" "$@"
"#,
    )
    .unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    std::os::unix::fs::symlink("ffmpeg", wrapper_dir.join("ffprobe")).unwrap();
    let path = std::env::var_os("PATH").unwrap();
    let wrapped_path =
        std::env::join_paths(std::iter::once(wrapper_dir).chain(std::env::split_paths(&path)))
            .unwrap();
    let checkpoint = fixture.directory.join("descriptor-checkpoint");
    let signal = fixture.directory.join("descriptor-cancel");
    let output = fixture.spool().join("descriptor.mp4");
    let owner = fixture.directory.join("descriptor-owner");
    let launch = |phase: &str| FixtureChild {
        worker: ProcessCommand::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--ignored", "--nocapture"])
            .env(role_var, format!("descriptor-{phase}"))
            .env(directory_var, &fixture.directory)
            .env("DESCRIPTOR_PAUSE", phase)
            .env("DESCRIPTOR_CHECKPOINT", &checkpoint)
            .env("DESCRIPTOR_HOOK", &hook)
            .env("DESCRIPTOR_ORIGINAL_PATH", &path)
            .env("PATH", &wrapped_path)
            .process_group(0)
            .spawn()
            .unwrap(),
        cleanup_group: true,
    };
    for phase in ["short", "signal", "inherited-short"] {
        let mut child = launch(phase);
        assert!(child.worker.wait().unwrap().success(), "{phase}");
        let record = fs::read_to_string(&checkpoint).unwrap();
        let (_, written, requested) = write_checkpoint(&record).unwrap();
        assert_eq!(written, 16);
        assert!(requested > written);
        child.cleanup_group = false;
        fs::remove_file(&checkpoint).unwrap();
        fs::remove_file(&output).unwrap();
    }
    for phase in ["encode", "decode", "probe", "timeout", "abrupt"] {
        let verification = matches!(phase, "decode" | "probe");
        let mut child = launch(phase);
        let deadline = Instant::now() + seconds(10.0);
        let pid = loop {
            if let Ok(pid) = fs::read_to_string(&checkpoint)
                && let Some((pid, written, requested)) = write_checkpoint(&pid)
            {
                assert!(written > 0 && written == requested);
                break pid;
            }
            assert!(
                child.worker.try_wait().unwrap().is_none(),
                "{phase} exited before checkpoint"
            );
            assert!(Instant::now() < deadline, "{phase} checkpoint timed out");
            thread::sleep(Duration::from_millis(5));
        };
        let contender = File::open(&owner).unwrap();
        assert_eq!(lock_op(&contender), -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EWOULDBLOCK)
        );
        let limits = fs::read_to_string(format!("/proc/{pid}/limits")).unwrap();
        let size_limit = limits
            .lines()
            .find_map(|line| line.strip_prefix("Max file size"))
            .unwrap();
        let limit = match phase {
            "decode" => 2 * 1024 * 1024,
            "probe" => 4096,
            _ => 512 * 1024,
        };
        let mut size_limit = size_limit.split_ascii_whitespace();
        assert_eq!(size_limit.next().unwrap().parse::<u64>().unwrap(), limit);
        assert_eq!(size_limit.next().unwrap().parse::<u64>().unwrap(), limit);
        let argv = fs::read(format!("/proc/{pid}/cmdline")).unwrap();
        let aliases: Vec<_> = argv
            .split(|&byte| byte == 0)
            .filter_map(|arg| {
                let marker = b"/proc/self/fd/";
                arg.windows(marker.len())
                    .position(|window| window == marker)
                    .map(|index| &arg[index + marker.len()..])
            })
            .collect();
        let fds = PathBuf::from(format!("/proc/{pid}/fd"));
        let mut scratch = Vec::new();
        let mut saw_output = false;
        let mut saw_lock = false;
        for entry in fs::read_dir(&fds).unwrap() {
            let entry = entry.unwrap();
            let Ok(path) = fs::read_link(entry.path()) else {
                continue;
            };
            let fd = entry.file_name();
            // Count the passed aliases separately from the tool's own
            // reopens of those inodes.
            let passed =
                aliases.contains(&fd.as_encoded_bytes()) || (phase == "probe" && fd == "1");
            if path == owner || passed {
                let info = fs::read_to_string(fds.with_file_name("fdinfo").join(entry.file_name()))
                    .unwrap();
                let flags = info
                    .lines()
                    .find_map(|line| line.strip_prefix("flags:\t"))
                    .unwrap();
                let access = i32::from_str_radix(flags, 8).unwrap() & libc::O_ACCMODE;
                if path == output {
                    saw_output = true;
                    let bytes = fs::metadata(entry.path()).unwrap().len();
                    assert!(bytes > 0);
                    if verification {
                        let bounded = format!(
                            "subfile,,start,0,end,{bytes},,:/proc/self/fd/{}",
                            fd.to_str().unwrap()
                        );
                        assert!(
                            argv.split(|&byte| byte == 0)
                                .any(|arg| arg == bounded.as_bytes())
                        );
                    }
                    assert_eq!(
                        access,
                        if verification {
                            libc::O_RDONLY
                        } else {
                            libc::O_RDWR
                        }
                    );
                } else if path == owner {
                    saw_lock = true;
                    assert!(
                        info.lines()
                            .any(|line| line.contains("FLOCK") && line.contains("WRITE"))
                    );
                } else {
                    let meta = fs::metadata(entry.path()).unwrap();
                    assert_eq!(meta.nlink(), 0);
                    assert_eq!(meta.mode() & 0o777, 0o600);
                    assert!(meta.is_file());
                    if phase == "probe" {
                        assert!(meta.len() > 0);
                    }
                    scratch.push(access);
                }
            }
        }
        assert!(saw_output && saw_lock);
        let expected = match phase {
            "decode" => &[libc::O_RDWR, libc::O_RDWR][..],
            "probe" => &[libc::O_RDWR],
            _ => &[libc::O_RDONLY, libc::O_RDONLY],
        };
        assert_eq!(scratch, expected);
        // The stage and admitted final output are the only named entries.
        assert_eq!(fs::read_dir(fixture.spool()).unwrap().count(), 2);
        if phase == "abrupt" {
            child.worker.kill().unwrap();
        } else if phase != "timeout" {
            fs::write(&signal, b"").unwrap();
        }
        let status = child.worker.wait().unwrap();
        if phase == "abrupt" {
            assert_eq!(status.signal(), Some(libc::SIGKILL));
        } else {
            assert!(status.success(), "{phase}: {status}");
        }
        let deadline = Instant::now() + seconds(2.0);
        loop {
            // A killed orphan can briefly remain as a zombie. It has no fds
            // and cannot keep the owner lock or any unnamed blocks alive.
            let closed = match fs::read_to_string(format!("/proc/{pid}/stat")) {
                Ok(stat) => {
                    let state = stat.rsplit_once(") ").unwrap().1.as_bytes()[0];
                    phase == "abrupt" && matches!(state, b'Z' | b'X')
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
                Err(error) => panic!("read writer state: {error}"),
            };
            if closed && lock_op(&contender) == 0 {
                child.cleanup_group = false;
                break;
            }
            assert!(Instant::now() < deadline, "{phase} writer retained custody");
            thread::sleep(Duration::from_millis(5));
        }
        fs::remove_file(&checkpoint).unwrap();
        if signal.exists() {
            fs::remove_file(&signal).unwrap();
        }
        fs::remove_file(&output).unwrap();
    }

    let mut child = launch("pool");
    let status = child.worker.wait().unwrap();
    child.cleanup_group = false;
    assert!(status.success());
    fs::remove_file(&checkpoint).unwrap();

    let claims = Claims::new(fixture, request);
    claims.assert_bad_grants();
    let prepared = claims.prepare().unwrap();
    assert!(prepared.audio);
    let duration = prepared.selected_ns.end - prepared.selected_ns.start;
    assert_prefix_timing(&claims.output, duration);
    assert_faststart(&prepared);
    drop(prepared);
    fs::remove_file(&claims.output).unwrap();
    claims.assert_sealed_replay(claims.request.trigger_ns..claims.request.trigger_ns + duration);
    duration
}

fn write_checkpoint(record: &str) -> Option<(i32, u64, u64)> {
    let mut fields = record.strip_suffix('\n')?.split_ascii_whitespace();
    Some((
        fields.next()?.parse().ok()?,
        fields.next()?.parse().ok()?,
        fields.next()?.parse().ok()?,
    ))
}

pub(super) struct FixtureChild {
    pub(super) worker: std::process::Child,
    cleanup_group: bool,
}

impl FixtureChild {
    pub(super) fn kill_and_reap_group(&mut self) -> std::io::Result<std::process::ExitStatus> {
        // SAFETY: the live worker leads the isolated group this fixture owns.
        if unsafe { libc::kill(-(self.worker.id() as libc::pid_t), libc::SIGKILL) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let status = self.worker.wait()?;
        self.cleanup_group = false;
        Ok(status)
    }

    pub(super) fn launch(
        test: &str,
        role_var: &str,
        role: &str,
        directory_var: &str,
        root: &Path,
    ) -> Self {
        let worker = ProcessCommand::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--ignored", "--nocapture"])
            .env(role_var, role)
            .env(directory_var, root)
            .process_group(0)
            .spawn()
            .unwrap();
        Self {
            worker,
            cleanup_group: true,
        }
    }
}

impl Drop for FixtureChild {
    fn drop(&mut self) {
        if self.cleanup_group {
            // SAFETY: the fixture spawned the worker as the leader of this
            // isolated group. This also reaches a stopped media descendant
            // if the worker has already exited.
            unsafe { libc::kill(-(self.worker.id() as libc::pid_t), libc::SIGKILL) };
        }
        let _ = self.worker.wait();
    }
}
