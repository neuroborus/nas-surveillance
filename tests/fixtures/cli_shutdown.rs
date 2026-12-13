use std::{
    ffi::OsStr,
    fs::{self, DirBuilder, File, TryLockError},
    io,
    mem::MaybeUninit,
    os::unix::{ffi::OsStrExt, fs::DirBuilderExt, process::CommandExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use rusqlite::Connection;

use super::{CONFIG, ConfigCase, DIAGNOSE, Fixture, OUTPUT_DIR, filter_sockets, inventory};

const STARTUP: Duration = Duration::from_secs(15);
const SHUTDOWN: Duration = Duration::from_secs(10);
const CLEANUP: Duration = Duration::from_secs(2);
const HELPER_TIMEOUT: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(20);
const SUBREAPER_CASE: &str = "NAS_SURVEILLANCE_TEST_CLI_SUBREAPER";
const WORKSPACE: &str = "NAS_SURVEILLANCE_TEST_CLI_WORKSPACE";

fn isolated(test: &str, media: bool, timeout: Duration, run: impl FnOnce(&Path)) {
    match std::env::var(SUBREAPER_CASE).as_deref() {
        Ok("helper") => {
            become_subreaper();
            run(Path::new(&std::env::var_os(WORKSPACE).unwrap()));
        }
        Ok("supervisor") => {
            become_subreaper();
            supervise(
                test,
                media,
                timeout,
                Path::new(&std::env::var_os(WORKSPACE).unwrap()),
            );
        }
        _ => {
            let fixture = Fixture::new();
            let status = test_command(test, media, "supervisor", &fixture.0)
                .status()
                .unwrap();
            assert!(status.success(), "isolated supervisor for {test}: {status}");
        }
    }
}

fn become_subreaper() {
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
}

fn test_command(test: &str, media: bool, role: &str, workspace: &Path) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", &format!("shutdown::{test}"), "--nocapture"])
        .env(SUBREAPER_CASE, role)
        .env(WORKSPACE, workspace);
    if media {
        command.arg("--ignored");
    }
    command
}

fn supervise(test: &str, media: bool, timeout: Duration, workspace: &Path) {
    let stdout = workspace.join("helper-stdout");
    let stderr = workspace.join("helper-stderr");
    // Files let the outer test report a timeout even when descendants still
    // hold inherited output descriptors.
    let mut helper = test_command(test, media, "helper", workspace)
        .stdin(Stdio::null())
        .stdout(File::create(&stdout).unwrap())
        .stderr(File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let status = wait_until(&mut helper, timeout);
    if status.is_none() {
        let _ = helper.kill();
    }
    // The supervisor adopts the application tree when the helper exits,
    // including descendants that started a new process group or session.
    let cleaned = cleanup_children();
    let status = status.unwrap_or_else(|| {
        panic!("isolated {test} exceeded {timeout:?} (cleanup complete: {cleaned})")
    });
    assert!(cleaned, "isolated {test} descendants exceeded {CLEANUP:?}");
    let stdout = fs::read_to_string(stdout).unwrap();
    assert!(
        status.success() && stdout.contains("test result: ok. 1 passed;"),
        "isolated {test}: {status}\n{stdout}\n{}",
        fs::read_to_string(stderr).unwrap()
    );
    for measurement in stdout
        .lines()
        .filter(|line| line.starts_with("shutdown_seconds = "))
    {
        println!("{measurement}");
    }
}

fn wait_until(child: &mut Child, timeout: Duration) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        thread::sleep(POLL);
    }
    None
}

struct App {
    child: Child,
    logs: [PathBuf; 2],
    cleanup_group: bool,
}

impl App {
    fn spawn(mut command: Command, root: &Path) -> Self {
        let logs = [root.join("stdout"), root.join("stderr")];
        let child = command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(File::create(&logs[0]).unwrap())
            .stderr(File::create(&logs[1]).unwrap())
            .spawn()
            .unwrap();
        Self {
            child,
            logs,
            cleanup_group: true,
        }
    }

    fn pid(&self) -> libc::pid_t {
        self.child.id().try_into().unwrap()
    }

    fn exited(&self) -> bool {
        loop {
            let mut info = MaybeUninit::<libc::siginfo_t>::zeroed();
            // WNOWAIT retains the leader's PID and process group ID until
            // assertions and any failure cleanup are finished.
            let result = unsafe {
                libc::waitid(
                    libc::P_PID,
                    self.child.id(),
                    info.as_mut_ptr(),
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if result == 0 {
                return unsafe { info.assume_init().si_pid() } != 0;
            }
            let error = io::Error::last_os_error();
            assert_eq!(
                error.kind(),
                io::ErrorKind::Interrupted,
                "observe application exit: {error}"
            );
        }
    }

    fn ready<T>(&self, observe: impl FnMut(libc::pid_t) -> Option<T>) -> T {
        self.ready_before(Instant::now() + STARTUP, observe)
    }

    fn ready_before<T>(
        &self,
        deadline: Instant,
        mut observe: impl FnMut(libc::pid_t) -> Option<T>,
    ) -> T {
        loop {
            assert!(
                !self.exited(),
                "application exited before readiness: {}",
                self.stderr()
            );
            assert!(
                Instant::now() < deadline,
                "application startup timed out: {}",
                self.stderr()
            );
            if let Some(ready) = observe(self.pid()) {
                return ready;
            }
            thread::sleep(POLL);
        }
    }

    fn finish(&self, signal: libc::c_int) -> Duration {
        let started = Instant::now();
        // The direct child is still owned and has not been waited on.
        assert_eq!(unsafe { libc::kill(self.pid(), signal) }, 0);
        self.await_exit(SHUTDOWN);
        started.elapsed()
    }

    fn await_exit(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let exited = self.exited();
            assert!(
                Instant::now() < deadline,
                "application exit exceeded {timeout:?}: {}",
                self.stderr()
            );
            if exited {
                return;
            }
            thread::sleep(POLL);
        }
    }

    fn assert_clean_exit(&mut self) {
        self.assert_exit(0, b"", b"");
    }

    fn assert_exit(&mut self, code: i32, stdout: &[u8], stderr: &[u8]) {
        let group = self.pid();
        let subreaper = libc::pid_t::try_from(std::process::id()).unwrap();
        assert!(
            processes().all(|(pid, stat)| {
                pid == group || (stat.group != group && stat.parent != subreaper)
            }),
            "application left descendants at exit"
        );
        let status = self.child.wait().unwrap();
        self.cleanup_group = false;
        assert_eq!(status.code(), Some(code), "{}", self.stderr());
        assert_eq!(fs::read(&self.logs[0]).unwrap(), stdout);
        assert_eq!(fs::read(&self.logs[1]).unwrap(), stderr);
    }

    fn stderr(&self) -> String {
        String::from_utf8_lossy(&fs::read(&self.logs[1]).unwrap()).into_owned()
    }
}

impl Drop for App {
    fn drop(&mut self) {
        if self.cleanup_group {
            // The test created this group for the application and its tools.
            unsafe { libc::kill(-self.pid(), libc::SIGKILL) };
            cleanup_children();
        }
    }
}

fn cleanup_children() -> bool {
    let deadline = Instant::now() + CLEANUP;
    let subreaper = libc::pid_t::try_from(std::process::id()).unwrap();
    while Instant::now() < deadline {
        let result = unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) };
        if result < 0 {
            match io::Error::last_os_error().raw_os_error() {
                Some(libc::ECHILD) => return true,
                Some(libc::EINTR) => continue,
                _ => return false,
            }
        }
        for (pid, _) in processes().filter(|(_, stat)| stat.parent == subreaper) {
            // A zero return verifies a live child. The isolated test has no
            // other waiter, so a child exiting before kill still pins its PID.
            if unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) } == 0 {
                unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        }
        thread::sleep(POLL);
    }
    false
}

fn tasks(pid: libc::pid_t) -> impl Iterator<Item = PathBuf> {
    fs::read_dir(format!("/proc/{pid}/task"))
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
}

#[test]
fn binary_normal_startup_admits_state_and_stops_cleanly() {
    isolated(
        "binary_normal_startup_admits_state_and_stops_cleanly",
        false,
        HELPER_TIMEOUT,
        normal_startup,
    );
}

fn normal_startup(workspace: &Path) {
    const MENU_WARNING: &str = "Telegram private command menu setup failed: \
                                retryable Telegram failure (Connect)\n";

    let fixture = Fixture::in_directory(workspace);
    let token = fixture.0.join("private-token");
    assert_eq!(ConfigCase::Valid.set_up(&fixture, &token, false), None);
    let state = fixture.0.join("state");
    let directory = File::open(&state).unwrap();

    let mut command = fixture.binary_command(
        &[OsStr::new(CONFIG), OsStr::new("private-config.toml")],
        Some(&token),
    );
    // Let the hosted worker stay available for shutdown while denying all
    // socket and connect syscalls inside the process.
    unsafe { command.pre_exec(|| filter_sockets(libc::SECCOMP_RET_ERRNO | libc::EACCES as u32)) };
    let mut app = App::spawn(command, &fixture.0);
    app.ready(|pid| {
        let polling = tasks(pid)
            .any(|task| fs::read(task.join("comm")).is_ok_and(|name| name == b"telegram-poll\n"));
        (polling && app.stderr().starts_with(MENU_WARNING)).then_some(())
    });
    assert!(matches!(
        directory.try_lock(),
        Err(TryLockError::WouldBlock)
    ));

    app.finish(libc::SIGTERM);
    app.assert_exit(0, b"", MENU_WARNING.as_bytes());

    directory.try_lock().unwrap();
    let db = Connection::open_with_flags(
        state.join("surveillance.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let schema: i64 = db
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(schema, 12);
    assert!(!fixture.0.join("unexpected-media").exists());
}

#[derive(Clone, Copy, Debug)]
struct Source {
    pid: libc::pid_t,
    start: u64,
    cpu: u64,
    active: bool,
}

struct ProcessStat {
    state: u8,
    parent: libc::pid_t,
    group: libc::pid_t,
    start: u64,
    cpu: u64,
}

impl ProcessStat {
    fn live(&self) -> bool {
        !matches!(self.state, b'Z' | b'X')
    }
}

fn process_stat(pid: libc::pid_t) -> Option<ProcessStat> {
    let stat = match fs::read(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat,
        Err(error)
            if error.raw_os_error() == Some(libc::ESRCH)
                || matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) =>
        {
            return None;
        }
        Err(error) => panic!("read process {pid} status: {error}"),
    };
    let stat = String::from_utf8_lossy(&stat);
    // comm can contain spaces and parentheses. The remaining fields start at state.
    let fields = stat
        .rsplit_once(") ")
        .unwrap()
        .1
        .split_ascii_whitespace()
        .collect::<Vec<_>>();
    let ticks = |field: usize| fields[field].parse::<u64>().unwrap();
    Some(ProcessStat {
        state: fields[0].as_bytes()[0],
        parent: fields[1].parse().unwrap(),
        group: fields[2].parse().unwrap(),
        start: ticks(19),
        cpu: ticks(11) + ticks(12),
    })
}

fn processes() -> impl Iterator<Item = (libc::pid_t, ProcessStat)> {
    fs::read_dir("/proc")
        .unwrap()
        .filter_map(|entry| entry.unwrap().file_name().to_str()?.parse().ok())
        .filter_map(|pid| process_stat(pid).map(|stat| (pid, stat)))
}

fn live_sources(app: libc::pid_t, previous: [Option<Source>; 2]) -> [Option<Source>; 2] {
    let mut sources = [None; 2];
    for (pid, stat) in processes().filter(|(_, stat)| stat.parent == app && stat.live()) {
        let Ok(cmdline) = fs::read(format!("/proc/{pid}/cmdline")) else {
            continue;
        };
        let argv = cmdline.split(|&byte| byte == 0).collect::<Vec<_>>();
        let [program, ..] = &argv[..] else { continue };
        if Path::new(OsStr::from_bytes(program)).file_name() != Some(OsStr::new("ffmpeg")) {
            continue;
        }
        if !argv
            .windows(3)
            .any(|args| args == [b"-f", b"mpegts".as_slice(), b"pipe:1"])
        {
            continue;
        }
        let Some(input) = argv
            .windows(4)
            .find(|args| args[..3] == [b"-f", b"lavfi".as_slice(), b"-i"])
        else {
            continue;
        };
        let index = if input[3].starts_with(b"color=c=black:") {
            0
        } else if input[3].starts_with(b"aevalsrc=") {
            1
        } else {
            continue;
        };
        sources[index] = Some(Source {
            pid,
            start: stat.start,
            cpu: stat.cpu,
            active: previous[index].is_some_and(|old| {
                old.pid == pid && old.start == stat.start && (old.active || stat.cpu > old.cpu)
            }),
        });
    }
    sources
}

fn signal_live_diagnostic(workspace: &Path, signal: libc::c_int) {
    let fixture = Fixture::in_directory(workspace);
    let output = fixture.0.join("exports");
    DirBuilder::new().mode(0o700).create(&output).unwrap();
    let prior = output.join("prior-run");
    fs::create_dir(&prior).unwrap();
    fs::write(prior.join("original.mp4"), b"previous original").unwrap();
    fs::write(prior.join("preview.mp4"), b"previous preview").unwrap();
    fs::write(output.join("unrelated"), b"do not remove").unwrap();
    let before = inventory(&output);

    let mut command = fixture.command(
        &[
            OsStr::new(DIAGNOSE),
            OsStr::new(OUTPUT_DIR),
            output.as_os_str(),
        ],
        None,
    );
    command.env("PATH", std::env::var_os("PATH").unwrap());
    let mut app = App::spawn(command, &fixture.0);
    let mut sources = [None; 2];
    let [video, audio] = app.ready(|pid| {
        sources = live_sources(pid, sources);
        match sources {
            [Some(video), Some(audio)] if video.active && audio.active => Some([video, audio]),
            _ => None,
        }
    });
    let run = fs::read_dir(&output)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| !before.contains_key(path))
        .expect("private diagnostic run was not created");
    for name in ["original.mp4", "preview.mp4"] {
        assert!(
            fs::symlink_metadata(run.join(name)).unwrap().is_file(),
            "reserved export {name} is not a regular file"
        );
    }

    for source in [video, audio] {
        assert!(
            process_stat(source.pid).is_some_and(|stat| {
                stat.parent == app.pid() && stat.start == source.start && stat.live()
            }),
            "source disappeared before signal: {source:?}"
        );
    }
    let shutdown = app.finish(signal);
    for source in [video, audio] {
        assert!(
            process_stat(source.pid).is_none_or(|stat| stat.start != source.start),
            "application left an unreaped source: {source:?}"
        );
    }
    app.assert_clean_exit();
    assert_eq!(inventory(&output), before);
    if signal == libc::SIGTERM {
        println!("shutdown_seconds = {:.6}", shutdown.as_secs_f64());
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn binary_diagnostic_retains_only_the_verified_pair() {
    isolated(
        "binary_diagnostic_retains_only_the_verified_pair",
        true,
        Duration::from_secs(70),
        |workspace| {
            let fixture = Fixture::in_directory(workspace);
            let output = fixture.0.join("exports");
            DirBuilder::new().mode(0o700).create(&output).unwrap();
            let prior = output.join("prior");
            fs::write(&prior, b"preserve").unwrap();
            let before = inventory(&output);
            let mut command = fixture.command(
                &[
                    OsStr::new(DIAGNOSE),
                    OsStr::new(OUTPUT_DIR),
                    output.as_os_str(),
                ],
                None,
            );
            command.env("PATH", std::env::var_os("PATH").unwrap());
            let mut app = App::spawn(command, &fixture.0);
            app.await_exit(Duration::from_secs(65));
            app.assert_exit(0, b"synthetic diagnostic complete\n", b"");

            assert_eq!(inventory(&output).get(&prior), before.get(&prior));
            let [run] = fs::read_dir(&output)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| *path != prior)
                .collect::<Vec<_>>()
                .try_into()
                .expect("one new run directory");
            let [original, preview] = ["original.mp4", "preview.mp4"].map(|name| run.join(name));
            assert_eq!(fs::read_dir(run).unwrap().count(), 2);
            for path in [original, preview] {
                let metadata = fs::symlink_metadata(path).unwrap();
                assert!(metadata.is_file() && metadata.len() > 0);
            }
        },
    );
}

#[test]
#[ignore = "requires FFmpeg, FFprobe and a C compiler"]
fn binary_diagnostic_sigterm_after_decode_before_receipts() {
    isolated(
        "binary_diagnostic_sigterm_after_decode_before_receipts",
        true,
        Duration::from_secs(75),
        signal_before_receipts,
    );
}

fn signal_before_receipts(workspace: &Path) {
    let fixture = Fixture::in_directory(workspace);
    let output = fixture.0.join("exports");
    DirBuilder::new().mode(0o700).create(&output).unwrap();
    fs::write(output.join("prior"), b"preserve").unwrap();
    let before = inventory(&output);
    let hook = fixture.0.join("checkpoint.so");
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/diagnostic_settlement_checkpoint.c");
    assert!(
        Command::new("cc")
            .args(["-shared", "-fPIC"])
            .arg(source)
            .arg("-o")
            .arg(&hook)
            .arg("-ldl")
            .status()
            .unwrap()
            .success()
    );

    let mut command = fixture.command(
        &[
            OsStr::new(DIAGNOSE),
            OsStr::new(OUTPUT_DIR),
            output.as_os_str(),
        ],
        None,
    );
    let receipts = fixture.0.join("before-receipts");
    let disposal = fixture.0.join("before-db-removal");
    command
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("LD_PRELOAD", hook)
        .env("DIAGNOSTIC_BEFORE_RECEIPTS", &receipts)
        .env("DIAGNOSTIC_BEFORE_DB_REMOVAL", &disposal);
    let mut app = App::spawn(command, &fixture.0);
    let stopped_at = |path: &Path, pid| {
        (path.is_file() && process_stat(pid).is_some_and(|stat| stat.state == b'T')).then_some(())
    };
    // This is the first content recheck on the copied original descriptor.
    // The executable has joined both decoders and holds the preview offer.
    app.ready_before(Instant::now() + Duration::from_secs(60), |pid| {
        stopped_at(&receipts, pid)
    });
    let state = fs::read_dir(&output)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| !before.contains_key(path))
        .unwrap()
        .join("state");
    let connect = || {
        Connection::open_with_flags(
            state.join("surveillance.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    };
    let count = |db: &Connection, sql| db.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
    let db = connect();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM delivery_attempts a JOIN media_jobs j ON j.id = a.job WHERE j.kind = 'preview' AND a.dispatched_ms IS NOT NULL AND a.outcome IS NULL"
        ),
        1
    );
    drop(db);

    let signal = |kind| assert_eq!(unsafe { libc::kill(app.pid(), kind) }, 0);
    let deadline = Instant::now() + SHUTDOWN;
    signal(libc::SIGTERM);
    signal(libc::SIGCONT);
    app.ready_before(deadline, |pid| stopped_at(&disposal, pid));
    // Disposal follows joined runtime shutdown. The former state owner is
    // unlocked and durable storage remains readable until the unlink resumes.
    let directory = File::open(&state).unwrap();
    directory.try_lock().unwrap();
    let run = state.parent().unwrap();
    let media_roles = [run.join("archive"), run.join("spool"), run.join("scratch")];
    let descriptors = fs::read_dir(format!("/proc/{}/fd", app.pid())).unwrap();
    for entry in descriptors {
        let target = fs::read_link(entry.unwrap().path()).unwrap();
        assert!(
            !media_roles
                .iter()
                .any(|role| target != *role && target.starts_with(role)),
            "runtime held media during disposal: {target:?}"
        );
    }
    let db = connect();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM delivery_parts WHERE receipt IS NOT NULL"
        ),
        0
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM delivery_attempts WHERE outcome = 'accepted'"
        ),
        0
    );
    drop((db, directory));
    signal(libc::SIGCONT);
    app.await_exit(deadline.saturating_duration_since(Instant::now()));
    app.assert_clean_exit();
    assert_eq!(inventory(&output), before);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn binary_diagnostic_sigint_reaps_live_sources() {
    isolated(
        "binary_diagnostic_sigint_reaps_live_sources",
        true,
        HELPER_TIMEOUT,
        |workspace| {
            signal_live_diagnostic(workspace, libc::SIGINT);
        },
    );
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn binary_diagnostic_sigterm_reaps_live_sources() {
    isolated(
        "binary_diagnostic_sigterm_reaps_live_sources",
        true,
        HELPER_TIMEOUT,
        |workspace| {
            signal_live_diagnostic(workspace, libc::SIGTERM);
        },
    );
}
