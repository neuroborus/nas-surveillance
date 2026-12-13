"""Decode the narrow strace evidence used by check_container.

Only the supervisor's in-memory trace enters this module. Error messages
describe an unmet criterion and never include a raw trace line.
"""

from dataclasses import dataclass
import json
import posixpath
import re

PREFIX = re.compile(r"^(?:\[pid\s+(\d+)\]\s+|(\d+)\s+)(.*)$")
CALL = re.compile(r"([a-zA-Z_][\w]*)\((.*)\)\s+=\s+(.+)$")
RESUME = re.compile(r"<\.\.\. (\w+) resumed>(.*)")
FD = re.compile(r"(\d+)(?:<([^>]+)>)?")
EXEC = re.compile(r'^(?:AT_FDCWD(?:<[^>]*>)?, )?"([^"]+)"')
PATH = re.compile(r'"((?:[^"\\]|\\.)*)"')
PATH_ARG = re.compile(r'(?:(AT_FDCWD|\d+)(?:<([^>]+)>)?, )?"([^"\\]*)"(?=, |$)')
SUCCESSFUL_EXEC = {"execve", "execveat"}
EPHEMERAL = ("/run/surveillance/scratch", "/dev/shm")
APP = "/usr/local/bin/nas-surveillance"


class TraceError(Exception):
    pass


class SourceEndedBeforeSignal(TraceError):
    pass


def evidence(condition, detail):
    if not condition:
        raise TraceError(detail)


def successful(result):
    return result is not None and result >= 0


@dataclass(frozen=True)
class Event:
    pid: int
    name: str
    args: str
    outcome: str = ""

    @property
    def result(self):
        value = re.match(r"-?\d+", self.outcome)
        return int(value[0]) if value else None


class Trace:
    def __init__(self, args):
        self.events = []
        self.pending = {}
        self.invalid = False
        self.argv = json.dumps([APP, *args])

    def feed(self, line):
        line = line.rstrip("\r\n")
        prefix = PREFIX.fullmatch(line)
        if not prefix:
            self.invalid |= bool(line)
            return
        pid, line = int(prefix[1] or prefix[2]), prefix[3]
        if line.endswith("<unfinished ...>"):
            self.invalid |= pid in self.pending
            self.pending[pid] = line.removesuffix("<unfinished ...>")
            return
        resumed = RESUME.fullmatch(line)
        if resumed:
            unfinished = self.pending.pop(pid, "")
            if not unfinished.startswith(resumed[1] + "("):
                self.invalid = True
                return
            line = unfinished + resumed[2]
        matched = CALL.fullmatch(line)
        if matched:
            name, args, outcome = matched.groups()
            self.events.append(Event(pid, name, args.strip(), outcome))
            return
        if status := re.fullmatch(r"\+\+\+ exited with (\d+) \+\+\+", line):
            self.finished_pending(pid)
            self.events.append(Event(pid, "exited", status[1]))
        elif killed := re.fullmatch(r"\+\+\+ killed by (SIG\w+)(?: \(core dumped\))? \+\+\+", line):
            self.finished_pending(pid)
            self.events.append(Event(pid, "killed", killed[1]))
        elif received := re.fullmatch(r"--- (SIG\w+) \{(.*)\} ---", line):
            self.events.append(Event(pid, "signal", received[1], received[2]))
        else:
            self.invalid = True

    def finished_pending(self, pid):
        # A thread can be stopped in a futex as its group exits. Incomplete
        # opens, network calls and custody operations still fail coverage.
        if self.pending.get(pid, "").startswith("futex("):
            del self.pending[pid]

    def application(self):
        execs = [e for e in self.events if e.name in SUCCESSFUL_EXEC and e.result == 0]
        evidence(execs and self.is_application(execs[0])
                 and sum(executable(e) == APP for e in execs) == 1,
                 "trace lacks first successful exec of the installed binary with its exact PID 1 arguments")
        evidence(not any(event.pid == 1 for event in execs[1:]),
                 "PID 1 replaced the installed application before exit")
        return execs[0]

    def is_application(self, event):
        return (event.name == "execve" and event.pid == 1 and event.result == 0
                and event.args.startswith(f'"{APP}", {self.argv}, '))

    def complete(self, status):
        app = self.application()
        evidence(not self.invalid and not self.pending, "trace contains incomplete syscall evidence")
        spawned = {1}
        exited = set()
        for event in self.events:
            if event.name in SPAWN and successful(event.result) and event.result > 0:
                evidence(event.result not in spawned, "ambiguous traced descendant identity")
                spawned.add(event.result)
            if event.name in ("exited", "killed"):
                exited.add(event.pid)
        evidence(spawned - {1} == exited - {1} and {e.pid for e in self.events} <= spawned,
                 "trace lacks complete descendant exit coverage")
        terminal = next(e for e in reversed(self.events) if e.pid == 1)
        if 1 in exited:
            matches = terminal.name == "exited" and terminal.args == str(status)
        else:
            # The kernel can retire the detached tracer when namespace PID 1
            # exits, after strace printed the syscall but before the summary.
            matches = (terminal.name == "exit_group" and terminal.args == str(status)
                       and terminal.outcome == "?")
        evidence(matches, "PID 1 trace exit status differs")
        return app

    def rejection(self, status):
        self.complete(status)
        for event in self.events:
            if event.name in {"connect", "sendto", "sendmsg", "sendmmsg"}:
                raise TraceError("rejected startup attempted a network connection or send")
            if event.name == "socket":
                evidence(not event.args.startswith(("AF_INET", "AF_PACKET", "AF_VSOCK", "AF_XDP")),
                         "rejected startup attempted to create an external network socket")
            if event.name.startswith("io_uring"):
                evidence(event.result is not None and event.result < 0,
                         "rejected startup used an unobserved async syscall channel")
            if event.name not in {"open", "openat", "openat2", "creat", "open_by_handle_at"}:
                continue
            evidence(event.name != "open_by_handle_at", "rejection attempted an opaque file open")
            # Check the attempted name and decoded dirfd (including relative
            # opens), rather than successful return descriptors alone.
            targets = event.args.split(", O_", 1)[0].split(", {flags=", 1)[0]
            paths = [*PATH.findall(targets), *re.findall(r"<(/[^>]+)>", targets)]
            for path in paths:
                evidence(not re.search(r"(^|/)(video(?:[0-9]+|4linux)(?:/|$)|media[0-9]+(?:/|$)|"
                                       r"v4l(?:/|$)|snd(?:/|$)|dri(?:/|$)|renderD[0-9]+(?:/|$)|"
                                       r"pcmC\d+D\d+[cp](?:/|$)|controlC\d+(?:/|$)|"
                                       r"char/(?:81|116|226):\d+)", path),
                         "rejected startup attempted a capture-device open")

    def readiness(self):
        if self.invalid:
            raise TraceError("tracer emitted invalid or incomplete observation")
        if not any(self.is_application(event) for event in self.events):
            return None
        self.application()
        return Custody(self.events).ready()

    def shutdown(self, marker, status):
        self.complete(status)
        Custody(self.events).shutdown(marker)


def executable(event):
    match = EXEC.match(event.args)
    return match[1] if match else ""


SPAWN = {"clone", "clone3", "fork", "vfork"}
READ = {"read", "readv", "pread64", "preadv", "preadv2"}
WRITE = {"write", "writev", "pwrite64", "pwritev", "pwritev2"}
OPEN = {"open", "openat", "openat2", "creat"}


@dataclass(frozen=True)
class Descriptor:
    identity: str
    end: str
    cloexec: bool


@dataclass(frozen=True)
class Marker:
    event_count: int
    sources: frozenset
    pipes: frozenset
    holders: frozenset


class Custody:
    """Track pipe endpoints and scratch descriptors per Linux fd table."""

    def __init__(self, events):
        self.events = events
        self.tables = {1: {}}
        self.working_dirs = {1: ["/"]}
        self.group = {1: 1}
        self.source_outputs = {}
        self.media = set()
        self.received_media = set()
        self.created_pipes = set()
        self.socket_peers = {}
        self.reaped = {}
        self.parents = {}
        self.scratch_names = set()
        self.signal_at = None
        self.signal_marker = None
        self.exit_at = None
        self.descriptors_at_exit = set()
        self.active_before_exit = set()
        self.reaped_before_exit = set()
        self.scratch_before_exit = set()
        self.unknown_fd_history = False
        # A child can report its first syscall before the parent's clone
        # resumes. Defer that child's events until the creation is recorded.
        self.deferred = {}
        for index, event in enumerate(events):
            self.apply(event, index)

    def apply(self, event, index):
        pid, name, args, rv = event.pid, event.name, event.args, event.result
        if pid not in self.tables:
            self.deferred.setdefault(pid, []).append((event, index))
            return
        fds = self.tables[pid]
        if name in SPAWN and successful(rv) and rv > 0:
            self.tables[rv] = fds if "CLONE_FILES" in args else fds.copy()
            cwd = self.working_dirs[pid]
            self.working_dirs[rv] = cwd if "CLONE_FS" in args else cwd.copy()
            self.group[rv] = self.group[pid] if "CLONE_THREAD" in args else rv
            if "CLONE_THREAD" not in args:
                self.parents[rv] = self.group[pid]
            for pending, offset in self.deferred.pop(rv, []):
                self.apply(pending, offset)
        elif name in SUCCESSFUL_EXEC and rv == 0:
            inherited = self.tables[pid] = {fd: desc for fd, desc in fds.items() if not desc.cloexec}
            if executable(event) in ("/usr/bin/ffmpeg", "/bin/ffmpeg") and '"-f", "lavfi"' in args:
                mapping = re.search(r'"-map", "(\[video\]|0:a:0)"', args)
                stdout = inherited.get(1)
                stderr = inherited.get(2)
                if (mapping and stdout and stdout.end == "write"
                        and (not stderr or stdout.identity != stderr.identity)):
                    self.source_outputs[self.group[pid]] = (stdout.identity, mapping[1])
        elif name in ("pipe", "pipe2") and rv == 0:
            ends = re.findall(r"(\d+)<(pipe:\[\d+\])>", args)
            if len(ends) != 2 or ends[0][1] != ends[1][1]:
                self.unknown_fd_history = True
                return
            self.created_pipes.add(ends[0][1])
            for (fd, identity), end in zip(ends, ("read", "write")):
                fds[int(fd)] = Descriptor(identity, end, "O_CLOEXEC" in args)
        elif name == "socketpair" and rv == 0 and args.startswith("AF_UNIX, "):
            # Decoded seqpacket pairs use UNIX: while stream pairs use UNIX-STREAM:.
            ends = re.findall(r"(\d+)<(UNIX(?:-STREAM)?:\[\d+(?:->\d+)?\])>", args)
            if len(ends) != 2:
                self.unknown_fd_history = True
                return
            members = []
            for fd, identity in ends:
                identity = identity.split("->")[0].removesuffix("]")
                self.created_pipes.add(identity)
                fds[int(fd)] = Descriptor(identity, "socket", "SOCK_CLOEXEC" in args)
                members.append(identity)
            self.socket_peers.update(zip(members, reversed(members)))
        elif name == "memfd_create" and successful(rv):
            if "</memfd:surveillance-capture" in event.outcome:
                fds[rv] = Descriptor("capture memfd", "scratch", "MFD_CLOEXEC" in args)
        elif name in OPEN and successful(rv):
            target = re.match(r"\d+<(/[^>]+)>", event.outcome)
            path = target[1].removesuffix(" (deleted)") if target else None
            if not path and ("O_CREAT" in args or "O_TMPFILE" in args or name == "creat"):
                raise TraceError("trace lacks the resolved path of a file creation")
            if path and ephemeral(path):
                fds[rv] = Descriptor(path, "scratch", "O_CLOEXEC" in args)
                if name == "creat" or ("O_CREAT" in args and "O_TMPFILE" not in args):
                    self.scratch_names.add(path)
            else:
                fds.pop(rv, None)
        elif name == "chdir" and rv == 0:
            self.working_dirs[pid][0] = resolve_path(args, self.working_dirs[pid][0])
        elif name == "fchdir" and rv == 0:
            match = FD.fullmatch(args)
            evidence(match and match[2] and match[2].startswith("/") and not match[2].endswith(" (deleted)"),
                     "trace lacks the resolved working directory")
            self.working_dirs[pid][0] = match[2]
        elif name == "getcwd" and successful(rv):
            self.working_dirs[pid][0] = resolve_path(args, self.working_dirs[pid][0])
        elif name == "unshare" and rv == 0 and ("CLONE_FS" in args or "CLONE_NEWNS" in args):
            self.working_dirs[pid] = self.working_dirs[pid].copy()
        elif name in {"mkdir", "mkdirat", "mknod", "mknodat", "unlink", "unlinkat", "rmdir"} and rv == 0:
            path = resolve_path(args, self.working_dirs[pid][0])
            if ephemeral(path):
                if name.startswith(("mkdir", "mknod")):
                    self.scratch_names.add(path)
                else:
                    self.scratch_names.discard(path)
        elif name in {"rename", "renameat", "renameat2", "link", "linkat", "symlink", "symlinkat"} and rv == 0:
            cwd = self.working_dirs[pid][0]
            first = PATH_ARG.match(args)
            evidence(first, "trace lacks the resolved paths of a scratch mutation")
            target = resolve_path(args[first.end() + 2:], cwd)
            if name.startswith("rename"):
                source = resolve_path(args, cwd)
                evidence(not (ephemeral(source) or ephemeral(target)),
                         "trace contains an unsupported scratch rename")
            elif ephemeral(target):
                self.scratch_names.add(target)
        elif ((name in ("dup", "dup2", "dup3") or
               name == "fcntl" and "F_DUPFD" in args) and successful(rv)):
            from_fd = first_fd(args)
            if from_fd != rv:
                descriptor = fds.get(from_fd)
                if descriptor:
                    fds[rv] = Descriptor(descriptor.identity, descriptor.end,
                                         "CLOEXEC" in args)
                else:
                    fds.pop(rv, None)
        elif name == "fcntl" and "F_SETFD" in args and rv == 0:
            fd = first_fd(args)
            if fd in fds:
                desc = fds[fd]
                fds[fd] = Descriptor(desc.identity, desc.end, "FD_CLOEXEC" in args)
        elif name == "close" and rv == 0:
            match = FD.match(args)
            if match:
                fd = int(match[1])
                desc = fds.get(fd)
                if desc and closes(desc, match[2]):
                    del fds[fd]
        elif name == "close_range" and rv == 0:
            first, last, flags = args.split(", ", 2)
            limit = int(last) if last.isdecimal() else 2**32 - 1
            if "CLOSE_RANGE_UNSHARE" in flags:
                fds = self.tables[pid] = fds.copy()
            for fd in [fd for fd in fds if int(first) <= fd <= limit]:
                if "CLOSE_RANGE_CLOEXEC" in flags:
                    desc = fds[fd]
                    fds[fd] = Descriptor(desc.identity, desc.end, True)
                else:
                    del fds[fd]
        elif name in READ | WRITE and rv is not None and rv > 0:
            match = FD.match(args)
            fd = int(match[1]) if match else None
            desc = fds.get(fd)
            if desc and desc.identity == match[2]:
                source = self.group[pid]
                output = self.source_outputs.get(source)
                if name in WRITE and desc.end == "write" and output and desc.identity == output[0]:
                    self.media.add((source, desc.identity))
                elif self.group[pid] == 1 and name in READ and desc.end == "read":
                    self.received_media.add(desc.identity)
        elif name in ("wait4", "waitpid", "waitid"):
            child_pid = None
            if (name in ("wait4", "waitpid") and successful(rv) and rv > 0
                    and ("WIFEXITED" in args or "WIFSIGNALED" in args)):
                child_pid = rv
            if name == "waitid" and rv == 0 and "WNOWAIT" not in args:
                child = re.search(r"si_code=CLD_(?:EXITED|KILLED|DUMPED).*?si_pid=(\d+)", args)
                if child:
                    child_pid = int(child[1])
            if child_pid:
                self.reaped[child_pid] = (self.group[pid], index)

        if (pid == 1 and name == "signal" and args == "SIGTERM"
                and "si_code=SI_USER" in event.outcome and re.search(r"\bsi_pid=0\b", event.outcome)):
            self.signal_at = index
            self.signal_marker = self.ready()
        if pid == 1 and name in ("exit", "exit_group"):
            self.exit_at = index
            self.descriptors_at_exit = {desc for table in self.tables.values() for desc in table.values()}
            self.active_before_exit = {self.group[p] for p in self.tables}
            self.reaped_before_exit = self.reaped.copy()
            self.scratch_before_exit = self.scratch_names.copy()
        if name in ("exited", "killed"):
            self.tables.pop(pid)

    def ready(self):
        evidence(not self.unknown_fd_history, "source pipe descriptor history is incomplete")
        app = {desc for p, table in self.tables.items()
               if self.group[p] == 1 for desc in table.values()}
        live = {(self.group[p], desc.identity, desc.end) for p, table in self.tables.items()
                for desc in table.values()}
        local_reads = {desc.identity for desc in app if desc.end == "read"}
        sources = {source for source, identity in self.media
                   if source in self.tables and (source, identity, "write") in live
                   and identity in local_reads & self.received_media}
        outputs = {self.source_outputs[source] for source in sources}
        if ({track for _, track in outputs} != {"[video]", "0:a:0"}
                or len({identity for identity, _ in outputs}) < 2):
            return None
        endpoints = {identity for source, identity, _ in live
                     if source in sources and identity in self.created_pipes}
        endpoints |= {self.socket_peers[identity] for identity in endpoints if identity in self.socket_peers}
        holders = {holder for holder in live if holder[0] in sources | {1} and holder[1] in endpoints}
        return Marker(len(self.events), frozenset(sources), frozenset(endpoints), frozenset(holders))

    def shutdown(self, marker):
        evidence(not self.unknown_fd_history and not self.deferred,
                 "source pipe descriptor history is incomplete")
        evidence(self.signal_at is not None and self.signal_at >= marker.event_count
                 and self.exit_at is not None and self.signal_at < self.exit_at,
                 "trace lacks PID 1 receiving SIGTERM before application exit")
        if (self.signal_marker is None or not marker.sources <= self.signal_marker.sources
                or not marker.holders <= self.signal_marker.holders):
            raise SourceEndedBeforeSignal("observed synthetic sources or source endpoints ended before PID 1 received SIGTERM")
        descendants = set(marker.sources)
        for child in self.parents:
            ancestor = self.parents[child]
            while ancestor in self.parents and ancestor not in marker.sources:
                ancestor = self.parents[ancestor]
            if ancestor in marker.sources:
                descendants.add(child)
        evidence(not (descendants & self.active_before_exit)
                 and all(child in self.reaped_before_exit
                         and self.reaped_before_exit[child][0] in {self.parents.get(child), 1}
                         for child in descendants)
                 and all(self.reaped_before_exit[source][1] > self.signal_at for source in marker.sources),
                 "trace lacks successful waits reaping the observed source descendants before application exit")
        evidence(not any(desc.identity in self.signal_marker.pipes for desc in self.descriptors_at_exit),
                 "trace shows a live holder of a source pipe endpoint at application exit")
        evidence(not self.scratch_before_exit
                 and not any(desc.end == "scratch" for desc in self.descriptors_at_exit),
                 "trace lacks removal or release of ephemeral scratch before application exit")


def first_fd(args):
    match = FD.match(args)
    return int(match[1]) if match else None


def closes(descriptor, decoded):
    if not decoded:
        return False
    if descriptor.end == "socket":
        return bool(re.match(re.escape(descriptor.identity) + r"(?:-|\]|$)", decoded))
    if descriptor.identity == "capture memfd":
        return decoded.startswith("/memfd:surveillance-capture")
    return decoded.removesuffix(" (deleted)") == descriptor.identity


def ephemeral(path):
    return any(path == root or path.startswith(root + "/") for root in EPHEMERAL)


def resolve_path(args, cwd):
    match = PATH_ARG.match(args)
    evidence(match and match[3], "trace lacks the resolved path of a scratch mutation")
    dirfd, decoded, path = match.groups()
    if not path.startswith("/"):
        base = decoded or (cwd if dirfd in (None, "AT_FDCWD") else None)
        evidence(base and base.startswith("/") and not base.endswith(" (deleted)"),
                 "trace lacks the resolved directory of a relative scratch mutation")
        path = posixpath.join(base, path)
    return posixpath.normpath("/" + path.lstrip("/"))
