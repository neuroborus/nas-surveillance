#!/usr/bin/env python3
"""Supervisor-only release acceptance. Requires Python 3.11+ on Linux amd64."""

import argparse
import contextlib
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import platform
import re
import select
import shutil
import signal
import socket
import sqlite3
import stat
import struct
import subprocess
import tarfile
import tempfile
import threading
import time
import tomllib
import uuid

from container_trace import SourceEndedBeforeSignal, Trace, TraceError

ROOT = Path(__file__).resolve().parents[1]
BASE = "c1876d08ec468dddbe37923b4c36cf261607d53d"
APP = "/usr/local/bin/nas-surveillance"
USER = "65532:65532"
CONFIG = "/etc/surveillance/config.toml"
TOKEN = "/run/secrets/telegram_bot_token"
SCRATCH = "/run/surveillance/scratch"
SCRATCH_KEY = "scratch"
ROLES = {"archive": "/data/recordings", "state": "/data/state", "spool": "/data/spool"}
ENV = {"TELEGRAM_BOT_TOKEN_FILE": TOKEN}
SANDBOX = ["--network", "none", "--read-only", "--cap-drop", "ALL",
           "--security-opt", "no-new-privileges:true", "--user", USER, "--log-driver", "none"]
ARCH = {"os": "linux", "architecture": "amd64"}
MANIFEST_TYPE = "application/vnd.oci.image.manifest.v1+json"
CONFIG_TYPE = "application/vnd.oci.image.config.v1+json"
INDEX_TYPE = "application/vnd.oci.image.index.v1+json"
DOCKER_MANIFEST = "application/vnd.docker.distribution.manifest.v2+json"
DOCKER_CONFIG = "application/vnd.docker.container.image.v1+json"
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
WORK_SECONDS = 60
TRACE_DIR = "trace"
TRACE_TARGET = "/gate-trace"
TRACE_FILE = "syscalls"
MAX_TRACE_BYTES = 64 * 1024 * 1024
MARKER_TOLERANCE = 0.14


class GateError(Exception):
    pass


class Unavailable(GateError):
    pass


class WorkloadRace(GateError):
    pass


def require(condition, message):
    if not condition:
        raise GateError(message)


def unavailable(condition, message):
    if not condition:
        raise Unavailable(message)


@contextlib.contextmanager
def cleanup_after(cleanup):
    try:
        yield
    except BaseException as original:
        try:
            cleanup()
        except GateError as cleanup_error:
            detail = str(original) if isinstance(original, (GateError, TraceError)) else type(original).__name__
            raise GateError(f"{detail}; {cleanup_error}") from None
        raise
    else:
        cleanup()


def run(argv, label, *, env=None, timeout=30, check=True, stdout=subprocess.PIPE):
    try:
        # Keep child processes out of the terminal signal group so only the
        # supervisor controls when an owned container or builder is stopped.
        with subprocess.Popen(argv, cwd=ROOT, env=env, stdin=subprocess.DEVNULL, stdout=stdout,
                              stderr=subprocess.PIPE, start_new_session=True) as process:
            try:
                output, error = process.communicate(timeout=timeout)
            except BaseException:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                process.communicate()
                raise
            if check:
                require(process.returncode == 0, f"{label} exited {process.returncode}")
            return subprocess.CompletedProcess(argv, process.returncode, output, error)
    except subprocess.TimeoutExpired:
        raise GateError(f"{label} timed out") from None
    except OSError:
        raise Unavailable(f"cannot execute {label}") from None


def git(*args):
    return run(["git", *args], "Git revision lookup").stdout


def unpack_json(raw):
    def unique(pairs):
        obj = dict(pairs)
        require(len(obj) == len(pairs), "JSON contains duplicate keys")
        return obj
    try:
        return json.loads(raw, object_pairs_hook=unique)
    except (ValueError, UnicodeError):
        raise GateError("invalid JSON in inspected data") from None


def only(items, label):
    require(isinstance(items, list) and len(items) == 1, f"expected one {label}")
    return items[0]


def sha(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def file_sha(path):
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def member(archive, name):
    require(isinstance(name, str) and not name.startswith("/") and ".." not in name.split("/"),
            "invalid archive metadata path")
    present = [entry for entry in archive.getmembers()
               if entry.name.removeprefix("./") == name]
    entry = only(present, "archive metadata member")
    require(entry.isreg() and entry.size <= 16 * 1024 * 1024, "invalid archive metadata member")
    with archive.extractfile(entry) as stream:
        return stream.read()


def blob(archive, desc, media_type):
    digest = desc.get("digest", "")
    require(desc.get("mediaType") == media_type and DIGEST.fullmatch(digest),
            "unexpected OCI descriptor")
    content = member(archive, "blobs/sha256/" + digest.split(":")[1])
    require(len(content) == desc.get("size") and sha(content) == digest,
            "OCI descriptor size or digest mismatch")
    return content


def oci_image(path):
    with tarfile.open(path) as archive:
        index = unpack_json(member(archive, "index.json"))
        require(index.get("schemaVersion") == 2, "invalid OCI index version")
        desc = only(index.get("manifests"), "OCI index descriptor")
        require(desc.get("platform") == ARCH, "OCI descriptor is not exactly linux/amd64")
        manifest = blob(archive, desc, MANIFEST_TYPE)
        parsed = unpack_json(manifest)
        require(parsed.get("schemaVersion") == 2 and parsed.get("mediaType") == MANIFEST_TYPE,
                "invalid OCI image manifest")
        config = blob(archive, parsed["config"], CONFIG_TYPE)
    settings = unpack_json(config)
    require(all(settings.get(key) == value for key, value in ARCH.items()),
            "OCI config is not linux/amd64")
    layers = settings["rootfs"]
    diff_ids = layers["diff_ids"]
    require(layers["type"] == "layers" and diff_ids
            and all(DIGEST.fullmatch(item) for item in diff_ids)
            and len(diff_ids) == len(parsed["layers"]), "invalid OCI layer inventory")
    image = settings["config"]
    require(image.get("Entrypoint") == [APP] and image.get("User") == USER
            and not image.get("Volumes") and not image.get("Healthcheck")
            and image.get("StopSignal", "SIGTERM") == "SIGTERM", "unexpected OCI runtime config")
    return manifest, config, diff_ids


def docker_archive(path, tag, manifest, config):
    with tarfile.open(path) as archive:
        image = only(unpack_json(member(archive, "manifest.json")), "Docker archive image")
        require(image.get("RepoTags") in ([tag], ["docker.io/library/" + tag]),
                "Docker archive does not select exactly the gate tag")
        require(member(archive, image["Config"]) == config, "Docker archive config bytes differ")
        if any(entry.name.removeprefix("./") == "index.json" for entry in archive.getmembers()):
            index = unpack_json(member(archive, "index.json"))
            desc = only(index["manifests"], "Docker archive index descriptor")
            if desc.get("mediaType") == INDEX_TYPE:
                # The engine can keep a single-platform image in a named index.
                desc = only(unpack_json(blob(archive, desc, INDEX_TYPE))["manifests"],
                            "Docker archive nested image descriptor")
            if desc.get("mediaType") == MANIFEST_TYPE:
                selected = blob(archive, desc, MANIFEST_TYPE)
                require(selected == manifest, "Docker archive OCI manifest digest differs")
            else:
                selected = unpack_json(blob(archive, desc, DOCKER_MANIFEST))
                require(blob(archive, selected["config"], DOCKER_CONFIG) == config,
                        "Docker-schema manifest points to a different config")


def host_roles(sources):
    identities = []
    for path in sources:
        unavailable(path.is_absolute() and path.resolve(strict=True) == path and path.is_dir(),
                    "fixture role source is not an absolute canonical directory")
        ancestry = [(item.stat().st_dev, item.stat().st_ino) for item in (path, *path.parents)]
        identities.append(ancestry)
    for index, first in enumerate(identities):
        for second in identities[index + 1:]:
            require(first[0] not in second and second[0] not in first,
                    "host role directories share identity or overlap")


def mount(source, target, read_only=False):
    return {"type": "bind", "source": str(source), "target": target,
            "read_only": read_only, "bind": {"create_host_path": False}}


def scratch_driver_options(size):
    return {"type": "tmpfs", "device": "tmpfs",
            "o": f"rw,noswap,noexec,nodev,nosuid,uid=65532,gid=65532,mode=0700,size={size}"}


def disjoint_targets(targets):
    paths = [PurePosixPath(target) for target in targets]
    return all(not first.is_relative_to(second) and not second.is_relative_to(first)
               for index, first in enumerate(paths) for second in paths[index + 1:])


def volume_set(volumes):
    normalized = {}
    for value in volumes:
        item = dict(value)
        target = item.pop("target")
        require(target not in normalized, "duplicate Compose mount target")
        item.setdefault("read_only", False)
        if item.get("type") == "bind":
            bind = item.get("bind")
            require(isinstance(bind, dict) and bind.get("create_host_path", False) is False,
                    "Compose bind must disable host path creation")
            # Compose can omit the false-valued option within a bind mapping.
            item["bind"] = {"create_host_path": False, **bind}
        normalized[target] = item
    return normalized


def device_set(items):
    values = []
    for item in items:
        if isinstance(item, dict):
            require(set(item) == {"source", "target", "permissions"}, "unexpected Compose device fields")
            item = ":".join(item[key] for key in ("source", "target", "permissions"))
        values.append(item)
    return sorted(values)


def compose_contract(model, project, tag, binds, secret, size, devices, groups):
    require(set(model) == {"name", "services", "networks", "secrets", "volumes"}
            and model["name"] == project, "unexpected Compose project or resource inventory")
    require(list(model["services"]) == ["surveillance"], "unexpected Compose service inventory")
    default_network = {"name": f"{project}_default"}
    require(model["networks"] in ({"default": default_network},
                                  {"default": {**default_network, "ipam": {}}}),
            "unexpected Compose network")
    require(model["volumes"] == {SCRATCH_KEY: {
                "name": f"{project}_{SCRATCH_KEY}", "driver": "local",
                "driver_opts": scratch_driver_options(size)}}, "Compose scratch volume differs")
    service = model["services"]["surveillance"]
    settings = {
        "image": tag, "pull_policy": "never", "platform": "linux/amd64",
        "user": USER, "command": ["--config", CONFIG], "environment": ENV,
        "read_only": True, "cap_drop": ["ALL"], "security_opt": ["no-new-privileges:true"],
    }
    require(set(service) - {"entrypoint"}
            == settings.keys() | {"networks", "devices", "group_add", "volumes", "secrets"},
            "unexpected Compose service fields")
    for key, value in settings.items():
        require(service.get(key) == value, f"Compose {key} differs")
    require(service.get("entrypoint") is None, "Compose entrypoint differs")
    token_reference = {"source": "telegram_bot_token"}
    require(service["secrets"] in ([token_reference], [{**token_reference, "target": TOKEN}]),
            "Compose secrets differs")
    require(service["networks"] in ({"default": None}, {"default": {}}),
            "unexpected Compose service network attachment")
    expected_mounts = [*binds, {"type": "volume", "source": SCRATCH_KEY, "target": SCRATCH,
                               "volume": {"nocopy": True}}]
    mounts = volume_set(service["volumes"])
    require(mounts == volume_set(expected_mounts), "Compose bind or scratch mounts differ")
    require(model["secrets"] == {"telegram_bot_token": {
                "name": f"{project}_telegram_bot_token", "file": str(secret)}},
            "Compose file-backed secret differs")
    require(device_set(service["devices"]) == sorted(devices)
            and sorted(map(str, service["group_add"])) == sorted(groups),
            "Compose device or supplemental group grants differ")
    require(disjoint_targets([*mounts, TOKEN, *(item.rsplit(":", 2)[1] for item in devices)]),
            "Compose runtime mount targets overlap")


def service_pid(path, pid, uid):
    comm = Path(f"/proc/{pid}/comm").read_text().strip()
    if comm == "dockerd":
        return pid
    unavailable(pid == 1 and uid == 0 and comm == "systemd",
                "Unix listener could not be verified as local dockerd")
    # Docker's stock systemd units pass the listening socket to dockerd.
    # A generic Unix proxy or a different socket-activated unit cannot pass.
    sock = run(["systemctl", "show", "docker.socket", "-p", "Listen", "-p", "Triggers",
                "-p", "ActiveState"], "local Docker socket unit").stdout.decode()
    daemon = run(["systemctl", "show", "docker.service", "-p", "MainPID", "-p", "TriggeredBy"],
                 "local Docker service unit").stdout.decode()
    socket_props = dict(line.split("=", 1) for line in sock.splitlines())
    daemon_props = dict(line.split("=", 1) for line in daemon.splitlines())
    listener = re.fullmatch(r"(/\S+) \(Stream\)", socket_props.get("Listen", ""))
    unavailable(listener and Path(listener[1]).resolve() == path
                and socket_props.get("ActiveState") == "active"
                and socket_props.get("Triggers") == "docker.service"
                and daemon_props.get("TriggeredBy") == "docker.socket",
                "systemd listener is not the local Docker socket unit")
    return int(daemon_props.get("MainPID", "0"))


def unix_socket(endpoint, expected=None):
    unavailable(endpoint.startswith("unix:///"), "Docker endpoint is not a local Unix socket")
    path = Path(endpoint.removeprefix("unix://")).resolve()
    try:
        unavailable(stat.S_ISSOCK(path.stat().st_mode), "Docker endpoint is not a Unix socket")
        with socket.socket(socket.AF_UNIX) as peer:
            peer.settimeout(3)
            peer.connect(str(path))
            pid, uid, _ = struct.unpack("3i", peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        unavailable(pid > 0, "Docker Unix listener is outside the visible PID namespace")
        if expected and pid == expected[2]:
            daemon = expected[3]
        else:
            daemon = service_pid(path, pid, uid)
        stamp = proc_stamp(daemon)
        unavailable(daemon > 0 and stamp and Path(f"/proc/{daemon}/comm").read_text().strip() == "dockerd",
                    "Unix listener could not be verified as local dockerd")
    except (OSError, KeyError, ValueError):
        raise Unavailable("cannot verify Unix listener as local dockerd") from None
    info = path.stat()
    return f"unix://{path}", (info.st_dev, info.st_ino, pid, daemon, stamp[0])


class Docker:
    def __init__(self):
        unavailable(platform.system() == "Linux" and platform.machine() == "x86_64",
                    "the gate requires a Linux amd64 workstation")
        env = os.environ.copy()
        inherited = ["docker"]
        selection = prerequisite(inherited + ["context", "show"], "Docker context", env).strip()
        unavailable(bool(selection), "Docker context did not resolve")
        context = only(unpack_json(prerequisite(inherited + ["context", "inspect", selection],
                                               "Docker context inspection", env)), "Docker context")
        endpoint = context["Endpoints"]["docker"]["Host"]
        if env.get("DOCKER_HOST") and not env.get("DOCKER_CONTEXT"):
            endpoint = env["DOCKER_HOST"]
        self.endpoint, self.identity = unix_socket(endpoint)
        builder = prerequisite(inherited + ["buildx", "inspect"], "selected Buildx worker", env)
        driver = re.findall(r"^Driver:\s+(\S+)\s*$", builder, re.M)
        nodes = re.findall(r"^Endpoint:\s+(\S+)\s*$", builder, re.M)
        unavailable(driver in (["docker"], ["docker-container"]) and len(nodes) == 1,
                    "selected Buildx worker is remote or cannot be verified")
        node = nodes[0]
        if "://" not in node:
            node = only(unpack_json(prerequisite(inherited + ["context", "inspect", node],
                                                "Buildx node context", env)), "Buildx node context")[
                                           "Endpoints"]["docker"]["Host"]
        unavailable(unix_socket(node) == (self.endpoint, self.identity),
                    "selected Buildx worker does not use the verified local Docker endpoint")
        self.env = {key: value for key, value in env.items()
                    if not key.startswith(("COMPOSE_", "BUILDX_", "BUILDKIT_", "SURVEILLANCE_", "TELEGRAM_"))
                    and key not in {"DOCKER_CONTEXT", "DOCKER_HOST", "DOCKER_TLS", "DOCKER_TLS_VERIFY",
                                    "DOCKER_CERT_PATH", "DOCKER_DEFAULT_PLATFORM", "DOCKER_BUILDKIT"}}
        self.argv = ["docker", "--host", self.endpoint]
        info = unpack_json(prerequisite([*self.command(), "info", "--format", "{{json .}}"],
                                        "local Docker Engine", self.env))
        unavailable(info["OSType"] == "linux" and info["Architecture"] in ("x86_64", "amd64"),
                    "verified Docker daemon is not Linux amd64")
        unavailable("name=seccomp,profile=builtin" in (info.get("SecurityOptions") or []),
                    "Docker's built-in seccomp profile is unavailable")
        unavailable(bool(info.get("ID") and info.get("DockerRootDir")), "Docker store identity unavailable")
        self.store = {"engine_id": info["ID"], "server_version": info["ServerVersion"],
                      "storage_driver": info["Driver"],
                      "store_fingerprint": sha(info["DockerRootDir"].encode()),
                      "driver_status": [entry for entry in info.get("DriverStatus") or []
                                        if entry[0] == "driver-type"]}
        prerequisite([*self.command(), "compose", "version"], "Docker Compose", self.env)

    def command(self):
        # Recheck the pinned socket before every CLI command, including cleanup.
        unavailable(unix_socket(self.endpoint, self.identity) == (self.endpoint, self.identity),
                    "pinned Docker socket identity changed")
        return self.argv

    def call(self, *args, label=None, extra_env=None, **options):
        return run([*self.command(), *args], label or f"Docker {args[0]}",
                   env={**self.env, **(extra_env or {})}, **options)

    def json(self, *args, **options):
        return unpack_json(self.call(*args, **options).stdout)

    def inspect(self, resource, name):
        return only(self.json(resource, "inspect", name), f"{resource} inspection")


def prerequisite(argv, label, env):
    result = run(argv, label, env=env, check=False)
    unavailable(result.returncode == 0, f"{label} is unavailable")
    return result.stdout.decode()


def revision():
    unavailable(not git("--no-optional-locks", "status", "--porcelain", "--untracked-files=all"),
                "run from the recorded clean combined revision")
    commit = git("rev-parse", "HEAD").decode().strip()
    unavailable(run(["git", "merge-base", "--is-ancestor", BASE, commit],
                    "package baseline ancestry", check=False).returncode == 0,
                "accepted package baseline is absent from the combined revision")
    unavailable((ROOT / "src/main.rs").is_file() and (ROOT / "src/diagnostics.rs").is_file(),
                "reviewed CLI and synthetic diagnostic are not integrated")
    package_inputs = ("Dockerfile", ".dockerignore", "container")
    unavailable(git("ls-tree", BASE, "--", *package_inputs) ==
                git("ls-tree", commit, "--", *package_inputs),
                "combined revision differs from the accepted signed package assets")
    return commit


def diagnostic_contract(commit, receipt):
    """Read the supervisor's independently reviewed integration receipt."""
    try:
        contract = tomllib.loads(receipt.read_text(encoding="utf-8"))
        shutdown = contract["shutdown_seconds"]
        markers = contract["flash_seconds"]
        unavailable(contract["revision"] == commit,
                    "diagnostic receipt does not match the clean combined revision")
        unavailable(type(shutdown) in (float, int) and math.isfinite(shutdown) and shutdown > 0,
                    "reviewed diagnostic shutdown bound is invalid")
        unavailable(set(markers) == {"original", "preview"}, "reviewed diagnostic output inventory is invalid")
        for expected in markers.values():
            unavailable(isinstance(expected, list) and len(expected) >= 2
                        and all(type(value) in (float, int) and 0 <= value < WORK_SECONDS
                                for value in expected)
                        and all(right - left > 2 * MARKER_TOLERANCE for left, right in zip(expected, expected[1:])),
                        "reviewed diagnostic marker schedule is invalid")
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        raise Unavailable("reviewed diagnostic receipt is missing, unreadable or malformed") from None
    return shutdown, markers


def package_files():
    return ["Dockerfile", ".dockerignore", "Cargo.toml", "Cargo.lock", "src", "container",
            "docker-compose.yml", "docker-compose.alsa.yml", "docker-compose.vaapi.yml",
            "config.example.toml"]


def export_source(commit, work):
    context = work / "source"
    context.mkdir()
    path = work / "source.tar"
    with path.open("wb") as stream:
        run(["git", "archive", commit, *package_files()], "clean revision export", stdout=stream)
    with tarfile.open(path) as archive:
        # The accepted source files are regular files or directories.
        require(all(entry.isreg() or entry.isdir() for entry in archive.getmembers()),
                "unexpected file type in clean revision export")
        archive.extractall(context)
    path.unlink()
    return context


def bound_mount(source, target, read_only=False):
    return {"Source": str(source), "Destination": target, "Type": "bind", "RW": not read_only}


def verify_container(info, image_id, image_env, entrypoint, args, binds, environment, *, scratch=None):
    config, host = info["Config"], info["HostConfig"]
    require(info["Image"] == image_id and info["State"]["Status"] == "created",
            "created container does not use the verified local image or already started")
    require(info["Path"] == entrypoint[0] and info["Args"] == entrypoint[1:] + args
            and config["Entrypoint"] == entrypoint and (config.get("Cmd") or []) == args,
            "created container effective invocation differs")
    require(config.get("User") == USER and config.get("WorkingDir", "") in ("", "/") and not config.get("Tty")
            and config.get("StopSignal", "SIGTERM") in ("", "SIGTERM")
            and not config.get("Healthcheck"), "created container user or runtime config differs")
    entries = config.get("Env") or []
    require(len(entries) == len(image_env | environment)
            and dict(item.split("=", 1) for item in entries) == image_env | environment,
            "created container environment differs")
    require(host["NetworkMode"] == "none" and host["ReadonlyRootfs"]
            and host["CapDrop"] == ["ALL"]
            and host["LogConfig"]["Type"] == "none"
            and host["SecurityOpt"] in (["no-new-privileges:true"], ["no-new-privileges=true"]),
            "created container isolation flags differ")
    for key in ("Privileged", "PublishAllPorts", "PortBindings", "CapAdd", "GroupAdd",
                "Devices", "DeviceRequests", "DeviceCgroupRules", "VolumesFrom", "ExtraHosts",
                "PidMode", "UsernsMode", "UTSMode", "Init"):
        require(not host.get(key), f"unexpected container {key}")
    require(host.get("Runtime", "runc") in ("", "runc")
            and host.get("IpcMode", "private") in ("", "private")
            and host.get("RestartPolicy", {}).get("Name") in ("", "no", None)
            and set(info["NetworkSettings"].get("Networks") or {}) <= {"none"},
            "unexpected container runtime, restart policy or network attachment")
    require(not host.get("Tmpfs"), "created container has a service-level tmpfs")
    expected = binds if scratch is None else [*binds, bound_scratch(info, scratch)]
    keys = ("Source", "Destination", "Type", "RW")
    mounts = [{key: value.get(key) for key in keys} for value in info["Mounts"]]
    require(sorted(mounts, key=lambda value: value["Destination"])
            == sorted(expected, key=lambda value: value["Destination"]),
            "created container mount sources, targets or access differ")
    require(disjoint_targets(value["Destination"] for value in mounts),
            "created container mount targets overlap")


def bound_scratch(info, volume):
    mounted = only([item for item in info["Mounts"] if item["Destination"] == SCRATCH],
                   "scratch attachment")
    require(mounted.get("Name") == volume["Name"] and mounted.get("Driver") == "local",
            "container scratch attachment identity differs")
    spec = only([item for item in info["HostConfig"].get("Mounts") or []
                 if item.get("Target") == SCRATCH], "scratch mount specification")
    require(spec.get("Type") == "volume" and spec.get("Source") == volume["Name"]
            and spec.get("ReadOnly", False) is False
            and spec.get("VolumeOptions") == {"NoCopy": True},
            "container scratch mount specification or copy-up differs")
    expected = {"Type": "volume", "Source": volume["Mountpoint"], "Destination": SCRATCH, "RW": True}
    require(all(mounted.get(key) == value for key, value in expected.items()),
            "container scratch attachment source or access differs")
    return expected


class Gate:
    def __init__(self, docker, work, context, commit):
        self.docker, self.work, self.context, self.commit = docker, work, context, commit
        self.name = "surveillance-gate-" + uuid.uuid4().hex[:16]
        self.tag = self.name + ":release"
        self.containers = {}
        self.builder_owned = False
        self.image_owned = False
        self.compose_owned = False
        self.scratch_name = f"{self.name}_{SCRATCH_KEY}"
        self.scratch_size = None
        self.image_id = None
        self.fixture_count = 0

    def inventory(self, kind, name):
        if kind == "image":
            result = self.docker.call("image", "ls", "--filter", f"reference={name}",
                                      "--format", "{{.Repository}}:{{.Tag}}")
        elif kind == "container":
            result = self.docker.call("container", "ls", "-a", "--filter", f"name=^/{name}$",
                                      "--format", "{{.Names}}")
        else:
            result = self.docker.call(kind, "ls", "--filter", f"name=^{name}$",
                                      "--format", "{{.Name}}")
        return name in result.stdout.decode().splitlines()

    def remove_container(self, name):
        identity = self.containers[name]
        if identity is None and self.inventory("container", name):
            identity = self.bind_container(name, self.docker.inspect("container", name))
        if identity is not None:
            if self.container_present(identity):
                self.docker.call("container", "rm", "--force", identity, check=False,
                                 label="owned container cleanup")
            require(not self.container_present(identity), "owned container still present")
        del self.containers[name]

    def container_present(self, identity):
        result = self.docker.call("container", "ls", "-a", "--no-trunc",
                                  "--filter", f"id={identity}", "--format", "{{.ID}}")
        return identity in result.stdout.decode().splitlines()

    def bind_container(self, name, observed):
        labels = observed["Config"].get("Labels") or {}
        require(labels.get("org.nas-surveillance.gate") == self.name,
                "refusing to use a container outside the gate inventory")
        identity = observed["Id"]
        require(re.fullmatch(r"[0-9a-f]{64}", identity), "invalid container ID")
        self.containers[name] = identity
        return identity

    def claim_scratch(self, size):
        if self.scratch_size is None:
            require(not self.inventory("volume", self.scratch_name),
                    f"generated scratch volume {self.scratch_name} already exists")
            self.scratch_size = size
        else:
            require(size == self.scratch_size, "trial scratch bytes changed within the owned project")

    def inspect_scratch(self):
        volume = self.docker.inspect("volume", self.scratch_name)
        labels = volume.get("Labels") or {}
        require(volume.get("Name") == self.scratch_name and volume.get("Driver") == "local"
                and volume.get("Scope") == "local"
                and labels.get("com.docker.compose.project") == self.name
                and labels.get("com.docker.compose.volume") == SCRATCH_KEY,
                f"scratch volume {self.scratch_name} ownership differs")
        require(volume.get("Options") == scratch_driver_options(self.scratch_size)
                and Path(volume.get("Mountpoint") or "").is_absolute(),
                f"scratch volume {self.scratch_name} mountpoint or driver options differ")
        return volume

    def remove_scratch(self):
        if self.inventory("volume", self.scratch_name):
            self.inspect_scratch()
            # The daemon may finish removing the volume after a CLI timeout.
            with contextlib.suppress(GateError):
                self.docker.call("volume", "rm", self.scratch_name, check=False,
                                 label="owned scratch volume cleanup")
        try:
            present = self.inventory("volume", self.scratch_name)
        except GateError as error:
            raise GateError(f"cannot verify absence of scratch volume {self.scratch_name}: {error}") from None
        require(not present,
                f"owned scratch volume {self.scratch_name} still present")

    def cleanup(self):
        problems = []
        for name in sorted(self.containers):
            try:
                self.remove_container(name)
            except GateError as error:
                problems.append(str(error))
        if self.scratch_size is not None:
            try:
                self.remove_scratch()
            except GateError as error:
                problems.append(str(error))
        if self.compose_owned:
            try:
                options = ("--filter", f"label=com.docker.compose.project={self.name}",
                           "--format", "{{.Name}}")
                resources = self.docker.call("network", "ls", *options).stdout.decode().splitlines()
                for resource in resources:
                    self.docker.call("network", "rm", resource, label="owned Compose network cleanup")
                require(not self.docker.call("network", "ls", *options).stdout,
                        "owned Compose network still present")
            except GateError as error:
                problems.append(str(error))
        if self.image_owned:
            try:
                if self.inventory("image", self.tag):
                    self.docker.call("image", "rm", "--no-prune", self.tag, label="owned image tag cleanup")
                require(not self.inventory("image", self.tag), "owned image tag still present")
            except GateError as error:
                problems.append(str(error))
        if self.builder_owned:
            try:
                self.cleanup_builder()
            except GateError as error:
                problems.append(str(error))
        require(not problems, f"cleanup incomplete for {self.name}: " + "; ".join(problems))

    def cleanup_builder(self):
        node = f"buildx_buildkit_{self.name}0"
        problems = []
        try:
            self.docker.call("buildx", "rm", "--keep-daemon", self.name, check=False, timeout=90)
        except GateError:
            # Inspect the final state even if the removal failed or timed out.
            pass
        try:
            require(not self.builder_exists(), "owned Buildx registration still present")
        except GateError as error:
            problems.append(f"builder {self.name}: {error}")
        # These exact names were verified absent before creating the owned builder.
        for kind, name, flags in (("container", node, ("--force",)),
                                  ("volume", node + "_state", ())):
            try:
                if self.inventory(kind, name):
                    self.docker.call(kind, "rm", *flags, name, check=False)
            except GateError:
                pass
            try:
                require(not self.inventory(kind, name), "owned BuildKit resource still present")
            except GateError as error:
                problems.append(f"{kind} {name}: {error}")
        require(not problems, "; ".join(problems))
        self.builder_owned = False

    def builder_exists(self):
        result = self.docker.call("buildx", "inspect", self.name, check=False)
        if result.returncode == 0:
            return True
        require(b"no builder" in result.stderr and self.name.encode() in result.stderr,
                "owned Buildx registration could not be verified")
        return False

    def build(self):
        node = f"buildx_buildkit_{self.name}0"
        require(not self.builder_exists() and not self.inventory("image", self.tag)
                and not self.inventory("container", node)
                and not self.inventory("volume", node + "_state"),
                "generated Docker resources already exist")
        # Use an already available immutable worker image. The private
        # builder must not create or retag a shared BuildKit image.
        worker_image = self.docker.call("image", "inspect", "moby/buildkit:buildx-stable-1",
                                        check=False)
        unavailable(worker_image.returncode == 0, "the local Buildx worker image is unavailable")
        worker_info = only(unpack_json(worker_image.stdout), "Buildx worker image")
        unavailable(worker_info["Os"] == "linux" and worker_info["Architecture"] == "amd64",
                    "the local Buildx worker image is not linux/amd64")
        worker_digests = worker_info["RepoDigests"]
        buildkit = next((name for name in sorted(worker_digests or [])
                         if re.fullmatch(r"(?:docker\.io/)?moby/buildkit@sha256:[0-9a-f]{64}", name)), None)
        unavailable(buildkit, "the local Buildx worker image has no verified immutable reference")
        self.builder_owned = True
        self.docker.call("buildx", "create", "--name", self.name, "--node", self.name + "0",
                         "--driver", "docker-container", "--platform", "linux/amd64",
                         "--driver-opt", f"image={buildkit}",
                         self.docker.endpoint)
        worker = self.docker.call("buildx", "inspect", self.name).stdout.decode()
        require(re.findall(r"^Driver:\s+(\S+)\s*$", worker, re.M) == ["docker-container"]
                and re.findall(r"^Endpoint:\s+(\S+)\s*$", worker, re.M) == [self.docker.endpoint],
                "dedicated Buildx worker did not pin the verified local endpoint")
        oci, exported = self.work / "oci.tar", self.work / "exported.tar"
        self.docker.call("buildx", "build", "--builder", self.name, "--platform", "linux/amd64",
                         "--target", "release", "--tag", self.tag, "--provenance=false", "--sbom=false",
                         "--output", f"type=oci,dest={oci},oci-mediatypes=true",
                         "--output", f"type=docker,dest={exported},oci-mediatypes=true",
                         str(self.context), label="locked dual-export release build", timeout=3600)
        self.cleanup_builder()
        manifest, config, diff_ids = oci_image(oci)
        docker_archive(exported, self.tag, manifest, config)
        self.image_owned = True
        self.docker.call("image", "load", "--input", str(exported), timeout=600)
        image = self.docker.inspect("image", self.tag)
        self.image_id = image["Id"]
        require(DIGEST.fullmatch(self.image_id)
                and all(image[key] == ARCH[field] for key, field in
                        (("Os", "os"), ("Architecture", "architecture")))
                and image["RootFS"]["Layers"] == diff_ids, "loaded engine image or ordered DiffIDs differ")
        descriptor = image.get("Descriptor") or {}
        if descriptor.get("mediaType") == MANIFEST_TYPE:
            require(descriptor["digest"] == sha(manifest), "loaded OCI manifest digest differs")
        self.image_env = dict(item.split("=", 1) for item in unpack_json(config)["config"]["Env"])
        require(self.image_env.get("LC_ALL") == "C" and set(self.image_env).isdisjoint(
            {"TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN_FILE"}), "unexpected image locale or token setting")
        self.saved = self.work / "release.tar"
        self.docker.call("image", "save", "--output", str(self.saved), self.tag, timeout=600)
        docker_archive(self.saved, self.tag, manifest, config)
        self.manifest, self.config = manifest, config
        bases = re.findall(r"^FROM --platform=linux/amd64 (\S+@sha256:[0-9a-f]{64}) AS ",
                           (self.context / "Dockerfile").read_text(), re.M)
        self.receipt = {"revision": self.commit, "platform": "linux/amd64", "bases": bases,
                        "manifest_digest": sha(manifest), "config_digest": sha(config),
                        "diff_ids": diff_ids, "docker_save_digest": file_sha(self.saved),
                        "host_store": self.docker.store, "buildkit": buildkit, "local_tag": self.tag,
                        "engine_local_image_id": self.image_id}

    def claim(self, name):
        require(not self.inventory("container", name), "generated trial name already exists")
        self.containers[name] = None

    def helper(self, script, *, fixture=None, readonly=False, args=(), timeout=30):
        name = self.name + "-helper"
        binds = []
        flags = []
        if fixture is not None:
            flags = ["--mount", f"type=bind,source={fixture},target=/fixture"
                     + (",readonly" if readonly else "")]
            binds = [bound_mount(fixture, "/fixture", readonly)]
        argv = ["-euc", script, "gate", *args]
        self.claim(name)
        with cleanup_after(lambda: self.remove_container(name)):
            self.docker.call("container", "create", "--pull", "never", "--platform", "linux/amd64",
                             "--name", name, "--label", f"org.nas-surveillance.gate={self.name}",
                             *SANDBOX, *flags, "--entrypoint", "/bin/sh", self.tag, *argv,
                             label="isolated fixture/tool helper creation")
            container = self.docker.inspect("container", name)
            identity = self.bind_container(name, container)
            verify_container(container, self.image_id, self.image_env, ["/bin/sh"], argv, binds, {})
            return self.docker.call("container", "start", "-a", identity, timeout=timeout,
                                    label="isolated fixture/tool helper").stdout

    def image_tools(self):
        packages = {"ffmpeg", "libasound2t64", "libsqlite3-0", "intel-media-va-driver",
                    "ca-certificates"}
        locks = {name: version for _, name, _, version in
                 (line.split("\t") for line in
                  (self.context / "container/ubuntu-packages.tsv").read_text().splitlines())}
        versions = self.helper("""dpkg-query -W -f='${Package}\t${Version}\n' "$@"
            """, args=sorted(packages)).decode().splitlines()
        require(dict(line.split("\t") for line in versions) == {name: locks[name] for name in packages},
                "installed runtime package versions differ")
        result = self.helper(r"""
            test "$LC_ALL" = C
            test -x /usr/local/bin/nas-surveillance
            app_links=$(ldd /usr/local/bin/nas-surveillance)
            printf '%s\n' "$app_links" | grep -q 'libsqlite3\.so'
            for binary in /usr/local/bin/nas-surveillance /usr/bin/ffmpeg /usr/bin/ffprobe \
                /usr/lib/x86_64-linux-gnu/dri/iHD_drv_video.so; do
                linked=$(ldd "$binary" 2>&1)
                case "$linked" in *'not found'*) exit 1 ;; esac
                printf '%s\n' "$linked"
            done
            ffmpeg -version
            ffprobe -version
            ffmpeg -hide_banner -h full
            ffmpeg -hide_banner -protocols
            ffmpeg -hide_banner -encoders
            ffmpeg -hide_banner -decoders
            ffmpeg -hide_banner -formats
            ffmpeg -hide_banner -filters
            ffmpeg -v error -readrate 1 -readrate_initial_burst 0.1 \
                -f lavfi -i testsrc2=size=32x32:rate=10 -f lavfi -i sine=sample_rate=16000 \
                -t 0.2 -c:v libx264 -c:a aac -f mpegts -y /dev/null
            """, timeout=45).decode()
        hwaccels = self.helper("ffmpeg -hide_banner -hwaccels")
        require(b"vaapi" in hwaccels.splitlines(), "installed image hardware acceleration missing (vaapi)")
        for feature in (r"^ffmpeg version 8\.0\.1-3ubuntu2\b", r"^ffprobe version 8\.0\.1-3ubuntu2\b",
                        r"libsqlite3\.so", r"libasound\.so", r"libavcodec\.so", r"^-readrate_initial_burst\b",
                        r"^\s+fd\s*$", r"\blibx264\b", r"\baac\b", r"\bh264\b",
                        r"^\s*V[.A-Z]{5}\s+h264_vaapi\s",
                        r"\blavfi\b", r"\badts\b", r"\bmpegts\b", r"\brawvideo\b", r"\bpcm_s16le\b"):
            require(re.search(feature, result, re.M), f"installed image capability missing ({feature})")

    def compose(self, fixture, *args, files=(), **options):
        inputs = ["--project-name", self.name, "--env-file", "/dev/null", "--project-directory",
                  str(self.context), "-f", str(self.context / "docker-compose.yml")]
        for path in files:
            inputs.extend(("-f", str(path)))
        return self.docker.call("compose", *inputs, *args, extra_env=fixture.env, **options)

    def resolve(self, fixture):
        host_roles(fixture.path / role for role in ROLES)
        token = fixture.path / "token"
        info = token.lstat()
        require(stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) in (0o400, 0o600)
                and not token.resolve().is_relative_to(self.context)
                and info.st_uid == (fixture.path / "state").stat().st_uid
                and stat.S_IMODE(fixture.path.parent.stat().st_mode) == 0o700,
                "token source is not protected and readable by the mapped UID")
        for alsa, vaapi in ((False, False), (True, False), (False, True), (True, True)):
            files = [self.context / f"docker-compose.{kind}.yml"
                     for supported, kind in ((alsa, "alsa"), (vaapi, "vaapi")) if supported]
            devices = [fixture.env["SURVEILLANCE_CAMERA"] + ":/dev/video0:rw"]
            groups = ["61001"]
            if alsa:
                devices.extend([fixture.env["SURVEILLANCE_ALSA_PCM"] + ":/dev/snd/pcmC2D0c:rw",
                                fixture.env["SURVEILLANCE_ALSA_CONTROL"] + ":/dev/snd/controlC2:rw"])
                groups.append("61002")
            if vaapi:
                devices.append(fixture.env["SURVEILLANCE_RENDER"] + ":/dev/dri/renderD128:rw")
                groups.append("61003")
            model = unpack_json(self.compose(fixture, "config", "--format", "json", files=files).stdout)
            mounts = [mount(source["Source"], source["Destination"], not source["RW"])
                      for source in fixture.binds() if source["Destination"] != TOKEN]
            compose_contract(model, self.name, self.tag, mounts, token, fixture.size, devices, groups)

    @contextlib.contextmanager
    def trial(self, fixture, args, *, tracer=None, missing_bind=False, entrypoint=None):
        name = self.name + "-trial"
        self.claim(name)
        options = {"container_name": name, "labels": {"org.nas-surveillance.gate": self.name},
                   "network_mode": "none", "logging": {"driver": "none"}}
        if args != ["--config", CONFIG]:
            options["command"] = args
        binds = fixture.binds()
        entrypoint = entrypoint or [APP]
        if tracer:
            tool_dir, executable = tracer
            trace_dir = self.work / TRACE_DIR
            entrypoint = ["/lib64/ld-linux-x86-64.so.2", "--library-path", "/gate-tracer",
                          "--argv0", "strace", f"/gate-tracer/{executable}",
                          "-D", "-f", "-q", "-yy", "-s", "128",
                          "-e", "trace=%process,%file,%network,%desc,%signal,futex,memfd_create,"
                                "io_uring_setup,io_uring_enter,io_uring_register",
                          "-o", f"{TRACE_TARGET}/{TRACE_FILE}", "--", APP]
            mounts = [(tool_dir, "/gate-tracer"), (trace_dir, TRACE_TARGET)]
            options["volumes"] = [mount(str(path).replace("$", "$$"), target, True)
                                  for path, target in mounts]
            binds.extend(bound_mount(path, target, True) for path, target in mounts)
        if entrypoint != [APP]:
            options["entrypoint"] = [value.replace("$", "$$") for value in entrypoint]
        override = self.work / "isolated.yml"
        # Flow mapping values are JSON, with Compose's sequence reset tags
        # on the only two inherited grants being removed.
        settings = "".join(f"    {key}: {json.dumps(value)}\n" for key, value in options.items())
        override.write_text("services:\n  surveillance:\n    devices: !reset []\n"
                            "    group_add: !reset []\n" + settings)
        with contextlib.ExitStack() as cleanup:
            if tracer:
                trace_dir.mkdir(mode=0o755)
                cleanup.callback(trace_dir.rmdir)
                trace_fifo = trace_dir / TRACE_FILE
                os.mkfifo(trace_fifo, 0o600)
                cleanup.callback(trace_fifo.unlink)
                # The mapped service only needs to open the FIFO for writing.
                trace_dir.chmod(0o755)
                trace_fifo.chmod(0o622)
            cleanup.enter_context(cleanup_after(lambda: self.remove_container(name)))
            self.claim_scratch(fixture.size)
            self.compose_owned = True
            result = self.compose(fixture, "create", "--pull", "never", "--no-build",
                                  "surveillance", files=[override], check=False, timeout=60)
            if missing_bind:
                path = Path(fixture.env["SURVEILLANCE_ARCHIVE"])
                require(result.returncode != 0 and not os.path.lexists(path)
                        and str(path).encode() in result.stderr
                        and re.search(rb"bind source path does not exist|bind source path not found",
                                      result.stderr, re.I), "missing bind creation witness did not identify the absent source")
                yield None
            else:
                require(result.returncode == 0, f"isolated Compose creation exited {result.returncode}")
                container = self.docker.inspect("container", name)
                identity = self.bind_container(name, container)
                verify_container(container, self.image_id, self.image_env,
                                 entrypoint, args, binds, ENV, scratch=self.inspect_scratch())
                yield identity


REJECTIONS = {
    "token": "startup configuration: invalid bot token",
    "secret-mode": "startup configuration: cannot read protected bot token file",
    "allowlist": "startup configuration: invalid settings for authorization lists",
    "absent-role": "Archive directory preflight: entry is missing",
    "unwritable-role": "Archive directory preflight: required access was denied",
    "wrong-kind-role": "Archive directory preflight: entry has an invalid type or is a symbolic link",
    "aliased-role": "Spool directory preflight: storage directory identities overlap",
}


class Fixture:
    def __init__(self, gate, case, legacy, missing_bind):
        self.gate = gate
        gate.fixture_count += 1
        self.path = gate.work / f"fixture-{gate.fixture_count}"
        self.case, self.legacy = case, legacy
        self.missing_bind = missing_bind
        config = (gate.context / "config.example.toml").read_text()
        substitutions = {
            "enabled = true": "enabled = false",
            "control = []": "control = " + ("[]" if case == "allowlist" else "[{ actor = 1001, route = 2001 }]"),
            "delivery_routes = []": "delivery_routes = [2001]",
        }
        if case in {"absent-role", "wrong-kind-role"}:
            suffix = "absent" if case == "absent-role" else "plain"
            substitutions['archive_path = "/data/recordings"'] = f'archive_path = "/data/recordings/{suffix}"'
        for before, after in substitutions.items():
            require(config.count("\n" + before) == 1, "example configuration fixture layout changed")
            config = config.replace("\n" + before, "\n" + after)
        self.config = config
        self.size = tomllib.loads(config)["storage"]["scratch_bytes"]
        self.env = {
            "SURVEILLANCE_IMAGE": gate.tag,
            "SURVEILLANCE_CONFIG": str(self.path / "config"),
            "SURVEILLANCE_TOKEN_FILE": str(self.path / "token"),
            "SURVEILLANCE_SCRATCH_BYTES": str(self.size),
            "SURVEILLANCE_CAMERA": str(self.path / "dummy-video"),
            "SURVEILLANCE_CAMERA_GID": "61001",
            "SURVEILLANCE_ALSA_PCM": str(self.path / "dummy-pcm"),
            "SURVEILLANCE_ALSA_CONTROL": str(self.path / "dummy-control"),
            "SURVEILLANCE_ALSA_CARD": "2",
            "SURVEILLANCE_ALSA_GID": "61002",
            "SURVEILLANCE_RENDER": str(self.path / "dummy-render"),
            "SURVEILLANCE_RENDER_GID": "61003",
        }
        for role in ROLES:
            directory = "archive" if case == "aliased-role" and role == "spool" else role
            if missing_bind and role == "archive":
                directory = "missing-bind"
            self.env["SURVEILLANCE_" + role.upper()] = str(self.path / directory)

    def binds(self):
        return [bound_mount(self.env["SURVEILLANCE_" + role.upper()], target)
                for role, target in ROLES.items()] + [
                    bound_mount(self.path / "config", CONFIG, True),
                    bound_mount(self.path / "token", TOKEN, True)]

    def sqlite_fixture(self):
        # Use the implementation's canonical v1 DDL, since migration checks
        # exact sqlite_schema SQL as well as application_id and user_version.
        source = (self.gate.context / "src/storage.rs").read_text()
        match = re.search(r'const MIGRATIONS: &\[&str\] = &\[\s*r"(.*?)",', source, re.S)
        require(match, "cannot locate canonical v1 migration")
        with contextlib.closing(sqlite3.connect(self.path / "legacy")) as database:
            database.executescript(match[1] + """
                INSERT INTO incidents VALUES (12, 34000);
                INSERT INTO event_parts VALUES (56, 12);
                UPDATE intent SET armed = 1;
                PRAGMA application_id = 0x4E415356;
                PRAGMA user_version = 1;
                """)
        (self.path / "legacy").chmod(0o644)

    def provision(self):
        self.path.mkdir(mode=0o700)
        # Bind the staging directory at its root. Only the mapped service and
        # the supervisor can reach it through the private host parent.
        self.path.chmod(0o777)
        config = self.path / "config"
        config.write_text(self.config)
        config.chmod(0o444)
        seed = self.path / "seed"
        seed.write_text("invalid-fixture-token\n" if self.case == "token"
                        else "123456:synthetic_token_material\n")
        seed.chmod(0o444)
        if self.legacy:
            self.sqlite_fixture()
        self.gate.helper(r"""
            cd /fixture
            umask 077
            mkdir archive state spool
            cp seed token
            chmod 0400 token
            [ "$1" != secret-mode ] || chmod 0644 token
            [ ! -f legacy ] || cp legacy state/surveillance.db
            [ "$1" != unwritable-role ] || chmod 0500 archive
            [ "$1" != wrong-kind-role ] || touch archive/plain
            printf '%s\n' preexisting > spool/preserve
            """, fixture=self.path, args=[self.case])
        # These synthetic staging files are not application inputs.
        seed.unlink()
        (self.path / "legacy").unlink(missing_ok=True)

    def snapshot(self):
        output = self.gate.helper(r"""
            cd /fixture
            LC_ALL=C find archive state spool config token -printf '%p %y %m %U %G %i %s %T@\n'
            LC_ALL=C find archive state spool config token -type f -exec sha256sum {} +
            test ! -e state/surveillance.db-journal
            test ! -e state/surveillance.db-wal
            test ! -e state/surveillance.db-shm
            if [ "$1" = legacy ]; then test -f state/surveillance.db
            else test ! -e state/surveillance.db; fi
            """, fixture=self.path, readonly=True, args=["legacy" if self.legacy else "fresh"])
        return sorted(output.splitlines())

    def output_inventory(self):
        output = self.gate.helper(r"""
            cd /fixture/spool
            find . -mindepth 1 -printf '%y %m %U %G %i %s %p\n'
            sha256sum preserve
            """, fixture=self.path, readonly=True)
        return sorted(output.decode().splitlines())

    def diagnostic_role_inventory(self):
        return sorted(self.gate.helper(r"""
            cd /fixture
            find archive state -printf '%p %y %m %U %G %i %s %T@\n'
            find archive state -type f -exec sha256sum {} +
            """, fixture=self.path, readonly=True).splitlines())

    @contextlib.contextmanager
    def preserve_diagnostic_roles(self):
        before = self.diagnostic_role_inventory()

        def verify():
            require(self.diagnostic_role_inventory() == before,
                    "diagnostic changed the archive or state bind inventory")

        with cleanup_after(verify):
            yield

    def cleanup(self):
        if not self.path.is_dir():
            return
        known = ("archive", "state", "spool", "token")
        try:
            if any(os.path.lexists(self.path / item) for item in known):
                self.gate.helper("""
                    cd /fixture
                    if [ -d archive ]; then chmod u+rwx archive; fi
                    rm -rf -- archive state spool token
                    """, fixture=self.path)
        finally:
            remaining = {entry.name for entry in self.path.iterdir()}
            require(remaining <= {"config", "seed", "legacy"}, "owned fixture cleanup left entries")
            for item in remaining:
                (self.path / item).unlink()
            self.path.rmdir()


@contextlib.contextmanager
def fixture(gate, case="valid", legacy=False, missing_bind=False):
    instance = Fixture(gate, case, legacy, missing_bind)
    with cleanup_after(instance.cleanup):
        instance.provision()
        yield instance


class Attached:
    """Bounded live collection. Raw observer output never goes to disk."""

    def __init__(self, gate, name, traced_args):
        self.name = name
        self.docker = gate.docker
        self.trace = Trace(traced_args) if traced_args is not None else None
        self.lock = threading.Lock()
        self.trace_done = threading.Event()
        self.trace_cancelled = threading.Event()
        self.stdout = bytearray()
        self.stderr = bytearray()
        self.failure = None
        self.started = time.monotonic()
        self.readers = []

    @contextlib.contextmanager
    def start(self, trace_path):
        command = [*self.docker.command(), "container", "start", "-a", self.name]
        self.process = subprocess.Popen(command, cwd=ROOT, env=self.docker.env,
                                        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, start_new_session=True)
        unclaimed = [self.process.stdout, self.process.stderr]
        try:
            with cleanup_after(self.close):
                for stream, stderr in ((self.process.stdout, False), (self.process.stderr, True)):
                    self.start_reader(self.read, stream, stderr)
                    unclaimed.remove(stream)
                if trace_path is not None:
                    self.start_reader(self.read_trace, trace_path)
                yield self
        finally:
            for stream in unclaimed:
                stream.close()

    def start_reader(self, target, *args):
        reader = threading.Thread(target=target, args=args)
        reader.start()
        self.readers.append(reader)

    def read(self, stream, stderr):
        try:
            limit = 256 * 1024
            total = 0
            with stream:
                for raw in iter(lambda: stream.readline(256 * 1024), b""):
                    total += len(raw)
                    with self.lock:
                        if total > limit or len(raw) >= 256 * 1024:
                            self.failure = "attached output exceeded the bounded evidence buffer"
                        else:
                            (self.stderr if stderr else self.stdout).extend(raw)
        except (OSError, ValueError):
            with self.lock:
                self.failure = "attached output could not be collected"

    def read_trace(self, path):
        fd = None
        pending = b""
        total = 0
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
            poller = select.poll()
            poller.register(fd, select.POLLIN)
            while not self.trace_cancelled.is_set():
                done = self.trace_done.is_set()
                if not done and not poller.poll(50):
                    continue
                try:
                    chunk = os.read(fd, 64 * 1024)
                except BlockingIOError:
                    if done:
                        break
                    continue
                total += len(chunk)
                lines = (pending + chunk).split(b"\n")
                pending = lines.pop()
                require(total <= MAX_TRACE_BYTES and len(pending) < 256 * 1024,
                        "trace exceeded the bounded evidence buffer")
                with self.lock:
                    for line in lines:
                        self.trace.feed(line.decode("utf-8", "replace"))
            if not self.trace_cancelled.is_set():
                require(not pending, "trace ended with an incomplete line")
        except (GateError, OSError) as error:
            with self.lock:
                self.failure = str(error) if isinstance(error, GateError) else "trace could not be collected"
        finally:
            if fd is not None:
                os.close(fd)

    def join_readers(self):
        deadline = time.monotonic() + 2
        for reader in self.readers:
            reader.join(max(0, deadline - time.monotonic()))
        require(not any(reader.is_alive() for reader in self.readers),
                "attached output collectors did not stop")

    def elapsed(self):
        return time.monotonic() - self.started

    def wait(self, deadline):
        try:
            self.process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            raise GateError("container did not exit within its monotonic deadline") from None
        require(time.monotonic() <= deadline, "container did not exit within its monotonic deadline")
        state = self.docker.inspect("container", self.name)["State"]
        require(state["Status"] == "exited" and not state["OOMKilled"] and not state.get("Error")
                and self.process.returncode == state["ExitCode"], "attached and inspected exit states disagree")
        self.trace_done.set()
        self.join_readers()
        require(self.failure is None, self.failure)
        return state["ExitCode"]

    def close(self):
        self.trace_cancelled.set()
        try:
            if self.process.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(self.process.pid, signal.SIGKILL)
                try:
                    self.process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    raise GateError("Docker attachment did not stop") from None
        finally:
            self.join_readers()

    def ready(self):
        with self.lock:
            require(self.failure is None, self.failure)
            return self.trace.readiness()


@contextlib.contextmanager
def attach(gate, name, traced_args=None):
    with contextlib.ExitStack() as cleanup:
        trace_path = None
        if traced_args is not None:
            # Anchor both ends until the separately owned reader has stopped.
            trace_path = gate.work / TRACE_DIR / TRACE_FILE
            anchor = os.open(trace_path, os.O_RDWR | os.O_NONBLOCK)
            cleanup.callback(os.close, anchor)
        with Attached(gate, name, traced_args).start(trace_path) as process:
            yield process


def verify_live_scratch(output, size):
    metadata, capacity, *mountinfo = output.decode().splitlines()
    require(metadata == "700 65532 65532", "live scratch mode or owner differs")
    block_size, blocks = map(int, capacity.split())
    require(block_size * blocks == size, "live scratch byte capacity differs")
    mount, filesystem = only([line.split(" - ", 1) for line in mountinfo
                              if line.split()[4] == SCRATCH], "live scratch mount")
    _, _, _, root, _, flags, *_ = mount.split()
    kind, _, super_flags = filesystem.split()
    require(root == "/" and kind == "tmpfs"
            and {"rw", "noexec", "nodev", "nosuid"} <= set(flags.split(","))
            and "noswap" in super_flags.split(","), "live scratch filesystem or mount flags differ")


def scratch_trial(gate, inputs):
    with gate.trial(inputs, ["120"], entrypoint=["/usr/bin/sleep"]) as identity:
        for restart in (False, True):
            if restart:
                stopped = gate.docker.inspect("container", identity)
                require(stopped["Id"] == identity and stopped["Image"] == gate.image_id
                        and stopped["State"]["Status"] == "exited",
                        "scratch probe container was replaced or did not stop")
                bound_scratch(stopped, gate.inspect_scratch())
            gate.docker.call("container", "start", identity, label="scratch probe start")
            output = gate.docker.call("container", "exec", identity, "/bin/sh", "-euc", r"""
                test "$(id -u):$(id -g)" = 65532:65532
                entries=$(find "$1" -mindepth 1 -print -quit)
                test -z "$entries"
                stat -c '%a %u %g' "$1"
                stat -f -c '%S %b' "$1"
                cat /proc/self/mountinfo
                """, "gate", SCRATCH, label="live empty scratch probe").stdout
            verify_live_scratch(output, inputs.size)
            if not restart:
                gate.docker.call("container", "exec", identity, "/bin/sh", "-euc", r"""
                    printf '%s\n' gate > "$1/.gate-scratch-marker"
                    test "$(cat "$1/.gate-scratch-marker")" = gate
                    """, "gate", SCRATCH, label="scratch marker write and read")
            gate.docker.call("container", "stop", "--time", "1", identity, label="scratch probe stop")
    print("PASS live scratch isolation and stop/start emptiness", flush=True)


def startup_trials(gate, tracer):
    with fixture(gate) as ordinary:
        gate.resolve(ordinary)
        before = ordinary.snapshot()
        scratch_trial(gate, ordinary)
        with gate.trial(ordinary, ["--config", CONFIG, "--validate-config"]) as name:
            with attach(gate, name) as process:
                require(process.wait(process.started + 30) == 0, "valid config validation failed")
        require(ordinary.snapshot() == before, "valid config validation changed fixture state")
    with fixture(gate, missing_bind=True) as absent:
        with gate.trial(absent, ["--config", CONFIG], missing_bind=True):
            pass

    for case, message in REJECTIONS.items():
        for legacy in (False, True):
            with fixture(gate, case, legacy) as inputs:
                before = inputs.snapshot()
                for option in ([], ["--validate-config"]):
                    for traced in (False, True):
                        mode = "validation" if option else "normal"
                        label = f"{'traced' if traced else 'ordinary'} {case}, {mode}, {'v1' if legacy else 'absent'} database"
                        try:
                            args = ["--config", CONFIG, *option]
                            with gate.trial(inputs, args, tracer=tracer if traced else None) as name:
                                with attach(gate, name, args if traced else None) as process:
                                    status = process.wait(process.started + 30)
                                    require(status == 1, "expected application exit 1")
                                    if traced:
                                        process.trace.rejection(status)
                                    require(not process.stdout and process.stderr == (message + "\n").encode(),
                                            "expected exact redacted boundary or role diagnostic")
                            require(inputs.snapshot() == before,
                                    "rejected startup changed fixture entries or database bytes")
                        except (GateError, TraceError) as error:
                            raise GateError(f"{label}: {error}") from None
                        print(f"PASS {label}", flush=True)


def diagnostic_outputs(gate, inputs, before, expected_markers):
    after = inputs.output_inventory()
    require(all(line in after for line in before), "diagnostic changed a preexisting output entry")
    new_entries = [line.split(maxsplit=6) for line in after if line not in before]
    dirs = [entry[-1] for entry in new_entries if entry[0] == "d"]
    directory = only(dirs, "diagnostic run directory")
    require(re.fullmatch(r"\./[a-zA-Z0-9._-]+", directory)
            and len(new_entries) == 3
            and {entry[-1] for entry in new_entries if entry[0] == "f"}
            == {f"{directory}/original.mp4", f"{directory}/preview.mp4"},
            "expected only original.mp4 and preview.mp4 inside the run directory")
    for kind in ("original", "preview"):
        verify_media(gate, inputs.path, f"/fixture/spool/{directory[2:]}/{kind}.mp4",
                     kind, expected_markers[kind])


def rises(points):
    previous = None
    for timestamp, active in points:
        if active and previous is False:
            yield timestamp
        previous = active


def verify_media(gate, fixture_path, path, kind, expected_markers):
    probe = unpack_json(gate.helper("""
        ffprobe -v error -show_frames -show_streams -show_entries             frame=media_type,best_effort_timestamp_time,nb_samples:stream=codec_type,codec_name,duration,sample_rate             -of json "$1"
        """, fixture=fixture_path, readonly=True, args=[path]))
    streams = {stream["codec_type"]: stream for stream in probe["streams"]}
    require(len(probe["streams"]) == 2 and set(streams) == {"video", "audio"}
            and streams["video"]["codec_name"] == "h264" and streams["audio"]["codec_name"] == "aac",
            f"{kind} lacks exactly H.264 and AAC streams")
    duration = float(streams["video"]["duration"])
    require(0 < duration <= WORK_SECONDS, f"{kind} has an invalid video duration")
    if kind == "preview":
        require(abs(duration - 5) <= 0.14, "preview video does not cover the expected five seconds")
    rate = int(streams["audio"]["sample_rate"])
    timeline = {"video": [], "audio": []}
    for frame in probe["frames"]:
        stamp = float(frame["best_effort_timestamp_time"])
        frames = timeline[frame["media_type"]]
        require(math.isfinite(stamp) and (not frames or stamp > frames[-1][0]),
                f"{kind} has an invalid decoded timeline")
        frames.append((stamp, int(frame.get("nb_samples", 0))))
    gray = gate.helper("""
        ffmpeg -v error -xerror -i "$1" -map 0:v:0 -vf format=gray,crop=1:1:0:0             -fps_mode passthrough -threads:v 1 -f rawvideo pipe:1
        """, fixture=fixture_path, readonly=True, args=[path])
    pcm = gate.helper("""
        ffmpeg -v error -xerror -i "$1" -map 0:a:0 -ac 1 -c:a pcm_s16le -f s16le pipe:1
        """, fixture=fixture_path, readonly=True, args=[path])
    require(len(gray) == len(timeline["video"]) and len(gray) > 1
            and len(pcm) == 2 * sum(count for _, count in timeline["audio"]) and len(pcm) > 0,
            f"{kind} decoded bytes do not match the probed timelines")
    flashes = list(rises((stamp, pixel > 180) for (stamp, _), pixel in zip(timeline["video"], gray)))
    tones, high, cursor = [], None, 0
    block = max(rate // 100, 1)
    for stamp, count in timeline["audio"]:
        for index in range(0, count, block):
            end = min(index + block, count)
            samples = pcm[2 * (cursor + index):2 * (cursor + end)]
            active = any(abs(sample) > 3000 for (sample,) in struct.iter_unpack("<h", samples))
            if active and high is False:
                tones.append(stamp + index / rate)
            high = active
        cursor += count
    video_start = timeline["video"][0][0]
    shared_start = max(video_start, timeline["audio"][0][0]) + MARKER_TOLERANCE
    shared_end = min(timeline["video"][-1][0], timeline["audio"][-1][0]) - MARKER_TOLERANCE
    flashes = [flash for flash in flashes if shared_start <= flash <= shared_end]
    verify_marker_alignment(flashes, tones, video_start, kind, expected_markers)


def verify_marker_alignment(flashes, tones, video_start, kind, expected_markers):
    require(len(flashes) == len(expected_markers)
            and all(abs(flash - video_start - expected) <= MARKER_TOLERANCE
                    for flash, expected in zip(flashes, expected_markers)),
            f"{kind} decoded flash markers do not cover the reviewed schedule")
    tones = list(tones)
    offsets = []
    for flash in flashes:
        require(bool(tones), f"{kind} has an unmatched decoded flash")
        tone = min(tones, key=lambda stamp: abs(stamp - flash))
        require(abs(tone - flash) <= MARKER_TOLERANCE, f"{kind} decoded marker offset exceeds 140 ms")
        offsets.append(tone - flash)
        tones.remove(tone)
    require(max(offsets) - min(offsets) < 0.1, f"{kind} marker offset changes by at least 100 ms")


def proc_stamp(pid):
    try:
        # Split from comm's last close parenthesis, since comm can contain spaces.
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except FileNotFoundError:
        return None
    except OSError:
        raise Unavailable("cannot observe synthetic process activity on the local workstation") from None
    return int(fields[19]), int(fields[11]) + int(fields[12])


def ordinary_processes(gate, name):
    state = gate.docker.inspect("container", name)["State"]
    root = state.get("Pid", 0)
    if state["Status"] != "running" or not root:
        return False, {}, set()
    top = gate.docker.call("container", "top", name, "-eo", "pid,ppid,stat,args",
                           check=False, timeout=3)
    if top.returncode != 0:
        if gate.docker.inspect("container", name)["State"]["Status"] == "exited":
            return False, {}, set()
        raise Unavailable("Docker top could not read the ordinary trial process inventory")
    app, sources, inventory = False, set(), {}
    for line in top.stdout.decode().splitlines()[1:]:
        pid, _, status, argv = line.split(maxsplit=3)
        pid = int(pid)
        stamp = proc_stamp(pid)
        if stamp is None:
            continue
        inventory[pid] = stamp
        if pid == root and argv.startswith(APP + " --diagnose-synthetic "):
            app = True
        if (pid != root and not status.startswith("Z") and re.match(r"(?:\S*/)?ffmpeg ", argv)
                and " -f lavfi " in argv):
            sources.add(pid)
    return app, inventory, sources


def shutdown_trial(gate, args, tracer, shutdown_seconds):
    with fixture(gate) as inputs, inputs.preserve_diagnostic_roles():
        before = inputs.output_inventory()
        with gate.trial(inputs, args, tracer=tracer) as name:
            with attach(gate, name, args if tracer else None) as process:
                previous, seen, activity = {}, {}, {}
                marker = None
                while process.elapsed() < WORK_SECONDS and process.process.poll() is None:
                    if tracer:
                        marker = process.ready()
                    else:
                        app, inventory, sources = ordinary_processes(gate, name)
                        now = time.monotonic()
                        for pid in sources & previous.keys():
                            stamp = inventory[pid]
                            if previous[pid][0] == stamp[0] and previous[pid][1] < stamp[1]:
                                activity[(pid, stamp[0])] = now
                        marker = app and sum(now - activity.get((pid, inventory[pid][0]), -math.inf) < 1
                                             for pid in sources) >= 2
                        seen.update({pid: stamp[0] for pid, stamp in inventory.items()})
                        previous = inventory
                    if marker:
                        break
                    time.sleep(0.08)
                if not marker or process.elapsed() >= WORK_SECONDS:
                    if process.process.poll() is not None and (status := process.wait(time.monotonic() + 2)) == 0:
                        if tracer:
                            process.trace.complete(status)
                        raise WorkloadRace("application completed before live synthetic source evidence")
                    raise GateError("work window ended without PID 1 and active synthetic FFmpeg"
                                    + (" with open observed source pipes" if tracer else " process inventory"))
                deadline = time.monotonic() + shutdown_seconds
                delivered = gate.docker.call("container", "kill", "--signal", "SIGTERM", name,
                                             timeout=shutdown_seconds, check=False)
                if delivered.returncode != 0:
                    if process.process.poll() is not None and (status := process.wait(deadline)) == 0:
                        if tracer:
                            process.trace.complete(status)
                        raise WorkloadRace("synthetic workload completed before Docker SIGTERM")
                    raise GateError("Docker failed to send SIGTERM to the active workload")
                status = process.wait(deadline)
                require(status == 0,
                        "SIGTERM shutdown missed the reviewed bound or exited nonzero")
                if tracer:
                    process.trace.shutdown(marker, status)
                    require(not process.stdout and not process.stderr,
                            "traced shutdown emitted unexpected application output")
                else:
                    for pid, start_time in seen.items():
                        stamp = proc_stamp(pid)
                        require(stamp is None or stamp[0] != start_time,
                                "observed ordinary process remained after clean application exit")
        require(inputs.output_inventory() == before,
                "SIGTERM left run-owned output or altered a preexisting entry")


def diagnostics(gate, tracer, shutdown_seconds, expected_markers):
    args = ["--diagnose-synthetic", "--output-dir", ROLES["spool"]]
    for phase in ("complete", "ordinary", "traced"):
        try:
            if phase == "complete":
                with fixture(gate) as inputs, inputs.preserve_diagnostic_roles():
                    before = inputs.output_inventory()
                    with gate.trial(inputs, args) as name:
                        with attach(gate, name) as process:
                            require(process.wait(process.started + WORK_SECONDS + shutdown_seconds) == 0,
                                    "synthetic diagnostic exited nonzero")
                    diagnostic_outputs(gate, inputs, before, expected_markers)
            else:
                for attempt in range(2):
                    try:
                        shutdown_trial(gate, args, tracer if phase == "traced" else None, shutdown_seconds)
                        break
                    except (WorkloadRace, SourceEndedBeforeSignal) as error:
                        if attempt == 1:
                            raise
                        print(f"RETRY {phase} SIGTERM: {error}", flush=True)
            print(f"PASS {phase} synthetic diagnostic", flush=True)
        except (TraceError, GateError) as error:
            raise GateError(f"{phase} synthetic diagnostic: {error}") from None


def tracer_paths(options):
    try:
        directory = options.tracer_dir.resolve(strict=True)
        executable = options.tracer.resolve(strict=True)
    except OSError:
        raise Unavailable("supervisor tracer bundle or executable is missing") from None
    unavailable(directory.is_dir() and executable.is_relative_to(directory)
                and executable.is_file() and executable.stat().st_mode & 0o111
                and not (executable.stat().st_mode & 0o7022)
                and not directory.is_relative_to(ROOT) and not ROOT.is_relative_to(directory),
                "provide an executable from a removable, outside-release read-only tracer bundle")
    unavailable("," not in str(directory) and "\n" not in str(directory),
                "tracer directory has unsupported mount path characters")
    return directory, executable.relative_to(directory).as_posix()


def export_release(gate, destination):
    destination = destination.resolve()
    require(not destination.exists(), "image export destination must be new")
    destination.mkdir(mode=0o700)
    try:
        with (destination / "release.tar").open("xb") as target, gate.saved.open("rb") as source:
            shutil.copyfileobj(source, target)
        require(file_sha(destination / "release.tar") == gate.receipt["docker_save_digest"],
                "retained Docker save archive digest differs")
        (destination / "manifest.json").write_bytes(gate.manifest)
        (destination / "config.json").write_bytes(gate.config)
        (destination / "receipt.json").write_text(json.dumps(gate.receipt, indent=2) + "\n")
    except BaseException:
        shutil.rmtree(destination)
        raise


def argument_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tracer", required=True, type=Path, help="exact supervisor tracer executable")
    parser.add_argument("--tracer-dir", required=True, type=Path, help="outside-release signed tracer bundle")
    parser.add_argument("--diagnostic-receipt", required=True, type=Path,
                        help="supervisor's reviewed diagnostic receipt for the exact combined revision")
    parser.add_argument("--export-dir", type=Path, help="new directory for the exact saved image and receipt")
    return parser


def main():
    options = argument_parser().parse_args()
    os.umask(0o077)
    try:
        commit = revision()
        shutdown_seconds, expected_markers = diagnostic_contract(commit, options.diagnostic_receipt)
        print(f"Reviewed diagnostic bounds for {commit}: {WORK_SECONDS}s work, {shutdown_seconds}s SIGTERM",
              flush=True)
        unavailable(sqlite3.sqlite_version_info >= (3, 37), "host Python SQLite 3.37+ is required")
        tracer = tracer_paths(options)
        if options.export_dir:
            require(not os.path.lexists(options.export_dir), "image export destination must be new")
        docker = Docker()
        # The private parent controls access even when a mapped service UID
        # needs access to a bind-mounted fixture directory.
        with tempfile.TemporaryDirectory(prefix="nas-surveillance-gate-") as directory:
            work = Path(directory).resolve()
            gate = Gate(docker, work, export_source(commit, work), commit)
            with cleanup_after(gate.cleanup):
                gate.build()
                gate.image_tools()
                startup_trials(gate, tracer)
                diagnostics(gate, tracer, shutdown_seconds, expected_markers)
            if options.export_dir:
                export_release(gate, options.export_dir)
        print("PASS complete supervisor container gate")
        return 0
    except Unavailable as error:
        print(f"UNAVAILABLE {error}")
        return 2
    except (GateError, TraceError) as error:
        print(f"FAIL {error}")
        return 1
    except InterruptedError:
        print("FAIL interrupted")
        return 1
    except (OSError, KeyError, TypeError, ValueError, tarfile.TarError, sqlite3.Error) as error:
        print(f"FAIL malformed or inaccessible gate input ({type(error).__name__})")
        return 1


def interrupt(signum, _frame):
    # Allow scoped cleanup to finish if an operator sends a second signal.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    raise InterruptedError(f"received signal {signum}")


if __name__ == "__main__":
    signal.signal(signal.SIGINT, interrupt)
    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
