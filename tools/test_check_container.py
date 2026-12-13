"""Offline regressions for the supervisor container gate."""

from contextlib import nullcontext, redirect_stdout
from io import BytesIO, StringIO
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Event as ThreadEvent, Thread
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from check_container import (APP, CONFIG, SCRATCH, TRACE_DIR, TRACE_FILE, TRACE_TARGET, Gate, GateError,
                             attach, bound_mount, scratch_trial)
from container_trace import Custody, Event, Trace, TraceError


class ScratchTrialTests(unittest.TestCase):
    def test_restart_rejects_replacement_after_stopped_inspection(self):
        identity = "a" * 64
        replacement = "b" * 64
        name = "fixture-trial"
        size = 8 * 1024 * 1024
        gate = Mock(image_id="verified-image")
        gate.trial.return_value = nullcontext(identity)
        stopped = {"Id": identity, "Image": gate.image_id, "State": {"Status": "exited"}}
        mountinfo = (
            f"700 65532 65532\n4096 2048\n"
            f"31 27 0:27 / {SCRATCH} rw,nosuid,nodev,noexec - tmpfs tmpfs rw,noswap\n"
        ).encode()
        replaced = False
        operations = []

        def inspect(resource, target):
            nonlocal replaced
            self.assertEqual((resource, target), ("container", identity))
            self.assertEqual(operations, [(operation, identity)
                                          for operation in ("start", "exec", "exec", "stop")])
            replaced = True
            return stopped

        def call(resource, operation, *args, **kwargs):
            self.assertEqual(resource, "container")
            target = args[-1] if operation == "stop" else args[0]
            operations.append((operation, target))
            if target == name:
                target = replacement if replaced else identity
            if replaced and target == identity:
                raise GateError("original container no longer exists")
            return SimpleNamespace(stdout=mountinfo)

        gate.docker.inspect.side_effect = inspect
        gate.docker.call.side_effect = call
        output = StringIO()
        with patch("check_container.bound_scratch"), redirect_stdout(output):
            with self.assertRaisesRegex(GateError, "original container no longer exists"):
                scratch_trial(gate, SimpleNamespace(size=size))
        self.assertEqual(operations[-1], ("start", identity))
        self.assertEqual(output.getvalue(), "")


class ContainerCleanupTests(unittest.TestCase):
    def test_cleanup_removes_original_after_name_reuse(self):
        for bound in (False, True):
            with self.subTest(id_recorded_at_creation=bound):
                docker = Mock()
                gate = Gate(docker, None, None, None)
                name = gate.name + "-trial"
                identity = "a" * 64
                replacement = "b" * 64
                observed = {"Id": identity, "Config": {
                    "Labels": {"org.nas-surveillance.gate": gate.name}}}
                gate.containers[name] = None
                if bound:
                    gate.bind_container(name, observed)
                containers = {identity: name}

                def reuse_name():
                    containers[identity] = "renamed-trial"
                    containers[replacement] = name

                def inspect(resource, target):
                    self.assertEqual((resource, target), ("container", name))
                    reuse_name()
                    return observed

                def call(resource, operation, *args, **kwargs):
                    self.assertEqual(resource, "container")
                    if operation == "rm":
                        target = args[-1]
                        self.assertEqual(target, identity)
                        del containers[target]
                        return SimpleNamespace(stdout=b"")
                    self.assertEqual(operation, "ls")
                    selector = args[args.index("--filter") + 1]
                    if selector == f"name=^/{name}$":
                        self.assertFalse(bound)
                        matches = [label for label in containers.values() if label == name]
                    else:
                        self.assertEqual(selector, f"id={identity}")
                        self.assertIn("--no-trunc", args)
                        matches = [identity] if identity in containers else []
                    return SimpleNamespace(stdout="\n".join(matches).encode())

                docker.inspect.side_effect = inspect
                docker.call.side_effect = call
                if bound:
                    reuse_name()
                gate.remove_container(name)
                self.assertEqual(docker.inspect.call_count, 0 if bound else 1)
                self.assertEqual(containers, {replacement: name})
                self.assertEqual(gate.containers, {})


class TracerLauncherTests(unittest.TestCase):
    def test_trial_uses_image_loader_and_separate_read_only_fifo(self):
        docker = Mock()
        docker.call.return_value = SimpleNamespace(stdout=b"")
        gate = Gate(docker, None, None, None)
        with TemporaryDirectory() as directory:
            gate.work = Path(directory)
            gate.image_env = {}
            bundle = gate.work / "tracer-bundle"
            bundle.mkdir()
            fixture = Mock(size=8388608)
            fixture.binds.return_value = []
            gate.compose = Mock(return_value=SimpleNamespace(returncode=0))
            gate.claim_scratch = Mock()
            gate.inspect_scratch = Mock()
            gate.bind_container = Mock(return_value="container-id")
            gate.remove_container = Mock()
            fifo = gate.work / TRACE_DIR / TRACE_FILE
            with patch("check_container.verify_container") as verify:
                with gate.trial(fixture, ["--config", CONFIG], tracer=(bundle, "strace")) as identity:
                    self.assertEqual(identity, "container-id")
                    self.assertTrue(fifo.is_fifo())
                    entrypoint, args, binds = verify.call_args.args[3:6]
                    self.assertEqual(args, ["--config", CONFIG])
                    self.assertEqual(entrypoint[:9], [
                        "/lib64/ld-linux-x86-64.so.2", "--library-path", "/gate-tracer",
                        "--argv0", "strace", "/gate-tracer/strace", "-D", "-f", "-q",
                    ])
                    self.assertEqual(entrypoint[-4:], ["-o", f"{TRACE_TARGET}/{TRACE_FILE}", "--", APP])
                    self.assertEqual(binds, [bound_mount(bundle, "/gate-tracer", True),
                                             bound_mount(fifo.parent, TRACE_TARGET, True)])
                    override = (gate.work / "isolated.yml").read_text()
                    self.assertIn(f'"target": "{TRACE_TARGET}", "read_only": true', override)
                self.assertFalse(fifo.parent.exists())
                gate.remove_container.assert_called_once_with(gate.name + "-trial")

    def test_fifo_keeps_live_trace_and_exact_application_streams_separate(self):
        with TemporaryDirectory() as directory:
            work = Path(directory)
            fifo = work / TRACE_DIR / TRACE_FILE
            fifo.parent.mkdir()
            os.mkfifo(fifo)
            script = (
                "import os, sys\n"
                "with open(sys.argv[1], 'wb', buffering=0) as trace:\n"
                "    trace.write(b'1     exit_group(1')\n"
                "    os.write(2, b'redacted application error\\n')\n"
                "    trace.write(b') = ?\\n')\n"
                "os.write(1, b'ordinary output\\n')\n"
                "sys.exit(1)\n"
            )
            docker = Mock(env=os.environ.copy())
            docker.command.return_value = [sys.executable, "-c", script, str(fifo)]
            docker.inspect.return_value = {"State": {"Status": "exited", "ExitCode": 1,
                                                     "OOMKilled": False}}
            with attach(SimpleNamespace(docker=docker, work=work), "fixture", []) as process:
                self.assertEqual(process.wait(process.started + 5), 1)
                self.assertEqual(process.stdout, b"ordinary output\n")
                self.assertEqual(process.stderr, b"redacted application error\n")
                self.assertFalse(process.trace.invalid)
                self.assertEqual(process.trace.events, [Event(1, "exit_group", "1", "?")])

    def test_partial_reader_startup_terminates_attachment_and_closes_pipes(self):
        docker = Mock(env={})
        docker.command.return_value = ["docker"]
        child = Mock(pid=123, poll=Mock(return_value=None))
        child.stdout = BytesIO()
        started = []
        original_start = Thread.start

        def start(reader):
            if started:
                raise RuntimeError("thread unavailable")
            original_start(reader)
            started.append(reader)

        with (patch("check_container.subprocess.Popen", return_value=child),
              patch("check_container.os.killpg") as kill,
              patch.object(Thread, "start", start)):
            with self.assertRaisesRegex(RuntimeError, "thread unavailable"):
                with attach(SimpleNamespace(docker=docker), "fixture"):
                    self.fail("partial setup yielded an attachment")
        kill.assert_called_once()
        child.wait.assert_called_once_with(timeout=2)
        child.stderr.close.assert_called_once_with()
        self.assertFalse(started[0].is_alive())

    def test_abort_stops_fifo_reader_with_writer_still_open(self):
        with TemporaryDirectory() as directory:
            work = Path(directory)
            fifo = work / TRACE_DIR / TRACE_FILE
            fifo.parent.mkdir()
            os.mkfifo(fifo)
            docker = Mock(env=os.environ.copy())
            docker.command.return_value = [sys.executable, "-c", "import time; time.sleep(30)"]
            collected = ThreadEvent()
            feed = Trace.feed

            def observe(trace, line):
                feed(trace, line)
                collected.set()

            with patch.object(Trace, "feed", observe):
                writer = None
                try:
                    with attach(SimpleNamespace(docker=docker, work=work), "fixture", []) as process:
                        writer = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
                        os.write(writer, b"1 getpid() = 1\n1 write(")
                        self.assertTrue(collected.wait(2))
                        # Leave the writer open and the next line incomplete
                        # while abort closes the Docker attachment.
                    self.assertTrue(all(not reader.is_alive() for reader in process.readers))
                    self.assertIsNone(process.failure)
                finally:
                    if writer is not None:
                        os.close(writer)


def transcript(*lines, args=()):
    trace = Trace(args)
    trace.feed(f'1 execve("{APP}", {trace.argv}, 0x123 /* 7 vars */) = 0')
    for line in lines:
        trace.feed(line)
    return trace


class TerminalTests(unittest.TestCase):
    def test_pid_one_exit_group_matches_inspected_status(self):
        trace = transcript(
            "1 vfork( <unfinished ...>",
            "9 exit_group(0) = ?",
            "9 +++ exited with 0 +++",
            "1 <... vfork resumed>) = 9",
            "1 wait4(-1, [{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 9",
            "1 exit_group(1) = ?",
            args=("--config", "/fixture/config.toml"),
        )
        trace.rejection(1)
        with self.assertRaisesRegex(TraceError, "PID 1 trace exit status differs"):
            trace.complete(0)

    def test_missing_descendant_summary_is_rejected(self):
        trace = transcript("1 vfork() = 9", "9 exit_group(0) = ?", "1 exit_group(1) = ?")
        with self.assertRaisesRegex(TraceError, "descendant exit coverage"):
            trace.complete(1)

    def test_nonterminal_pid_one_exit_call_is_rejected(self):
        trace = transcript("1 exit_group(0) = ?", '1 write(2, "error", 5) = 5')
        with self.assertRaisesRegex(TraceError, "PID 1 trace exit status differs"):
            trace.complete(0)


class SourceCustodyTests(unittest.TestCase):
    def trace(self, video_fd):
        return transcript(
            "1 socketpair(AF_UNIX, SOCK_SEQPACKET|SOCK_CLOEXEC, 0, [3<UNIX:[90->91]>, 4<UNIX:[91->90]>]) = 0",
            "1 socketpair(AF_UNIX, SOCK_STREAM|SOCK_CLOEXEC, 0, [5<UNIX-STREAM:[92->93]>, 6<UNIX-STREAM:[93->92]>]) = 0",
            "1 pipe2([7<pipe:[100]>, 8<pipe:[100]>], O_CLOEXEC) = 0",
            "1 pipe2([9<pipe:[101]>, 10<pipe:[101]>], O_CLOEXEC) = 0",
            "1 clone(child_stack=NULL, flags=SIGCHLD) = 20",
            "1 clone(child_stack=NULL, flags=SIGCHLD) = 21",
            "20 dup2(8<pipe:[100]>, 1) = 1<pipe:[100]>",
            "21 dup2(10<pipe:[101]>, 1) = 1<pipe:[101]>",
            '20 execve("/usr/bin/ffmpeg", ["ffmpeg", "-f", "lavfi", "-map", "[video]"], 0x123) = 0',
            '21 execve("/usr/bin/ffmpeg", ["ffmpeg", "-f", "lavfi", "-map", "0:a:0"], 0x123) = 0',
            "20 dup(1<pipe:[100]>) = 11<pipe:[100]>",
            "21 dup(1<pipe:[101]>) = 11<pipe:[101]>",
            "20 clone(child_stack=NULL, flags=CLONE_THREAD|CLONE_FILES) = 22",
            f'22 write({video_fd}<pipe:[100]>, "video", 5) = 5',
            '21 write(11<pipe:[101]>, "audio", 5) = 5',
            '1 read(7<pipe:[100]>, "video", 5) = 5',
            '1 read(9<pipe:[101]>, "audio", 5) = 5',
            "1 close(3<UNIX:[90->91]> <unfinished ...>",
            "1 <... close resumed>) = 0",
        )

    def test_seqpacket_endpoints_and_duplicated_source_pipe(self):
        trace = self.trace(11)
        custody = Custody(trace.events)
        self.assertEqual(custody.socket_peers["UNIX:[90"], "UNIX:[91")
        self.assertEqual(custody.socket_peers["UNIX-STREAM:[92"], "UNIX-STREAM:[93")
        self.assertNotIn(3, custody.tables[1])
        marker = trace.readiness()
        self.assertEqual(marker.sources, {20, 21})
        for line in (
            "1 --- SIGTERM {si_code=SI_USER, si_pid=0, si_uid=0} ---",
            "22 +++ exited with 0 +++",
            "20 +++ exited with 0 +++",
            "21 +++ exited with 0 +++",
            "1 wait4(-1, [{WIFEXITED(s)}], 0, NULL) = 20",
            "1 wait4(-1, [{WIFEXITED(s)}], 0, NULL) = 21",
            "1 close(7<pipe:[100]>) = 0",
            "1 close(8<pipe:[100]>) = 0",
            "1 close(9<pipe:[101]>) = 0",
            "1 close(10<pipe:[101]>) = 0",
            "1 exit_group(0) = ?",
        ):
            trace.feed(line)
        trace.shutdown(marker, 0)

    def test_decoded_write_requires_tracked_descriptor(self):
        self.assertIsNone(self.trace(12).readiness())
