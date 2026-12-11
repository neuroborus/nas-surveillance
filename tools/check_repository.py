#!/usr/bin/env python3
"""Validate the maintained repository inventory, documentation and local artifact rules."""

from __future__ import annotations

from collections import defaultdict
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
SKILLS = Path(".agents/skills")
MARKDOWN = {".md", ".markdown"}
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
CODE = re.compile(r"(?<!`)(`+)(?!`).+?(?<!`)\1(?!`)", re.S)
LINK = re.compile(
    r"(?<!\\)!?\[(?:[^\[\]\\]|\\.|\[[^\]\n]*\])*\]\(\s*"
    r'(?:<([^>\n]+)>|((?:[^\s()\\]|\\.|\([^()\n]*\))+))'
    r'''(?:\s+(?:"[^"]*"|'[^']*'|\([^)]*\)))?\s*\)'''
)
HEADING = re.compile(r"^ {0,3}#{1,6}\s+(.+?)(?:\s+#+)?\s*$")
HTML_ID = re.compile(r"""<(?:a|h[1-6])\b[^>]*\b(?:id|name)=["']([^"']+)["']""")
SKILL_NAME = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
PRIVATE_PATHS = (
    "LOCAL_ARTIFACTS/probe", "logs/probe", ".agent-runner/probe", "target/probe",
    "data/probe", "recordings/probe", "state/probe", "spool/probe",
    "deploy/.env", "deploy/.env.local", "config.local.toml", "runtime.log",
    "runtime.db", "runtime.db-wal", "runtime.sqlite3", "runtime.sqlite3-shm",
    "capture.mp4", "capture.wav", "capture.jpg", "tools/__pycache__/probe.pyc",
)


def git(
    *args: str, data: bytes | None = None, allowed: tuple[int, ...] = (0,),
) -> subprocess.CompletedProcess[bytes]:
    result = subprocess.run(
        ["git", "-C", str(ROOT), *args],
        input=data, capture_output=True, check=False,
    )
    if result.returncode not in allowed:
        detail = os.fsdecode(result.stderr).strip() or f"exit status {result.returncode}"
        raise ValueError(f"Git {args[0]} failed: {detail}")
    return result


def head_is_unborn() -> bool:
    ref = git("symbolic-ref", "--quiet", "--no-recurse", "HEAD", allowed=(0, 1))
    branch = os.fsdecode(ref.stdout.rstrip(b"\n"))
    if ref.returncode or not branch.startswith("refs/heads/"):
        return False
    git("check-ref-format", branch)
    exists = git("show-ref", "--exists", branch, allowed=(0, 2, 129))
    if exists.returncode != 129:
        return exists.returncode == 2

    # Git versions that lack --exists return the usage status.
    if git("show-ref", "--verify", "--quiet", branch, allowed=(0, 1)).returncode == 0:
        return False

    # Older Git reports malformed loose refs as missing in show-ref.
    # Ask Git for the loose ref location to handle linked worktrees.
    location = git("rev-parse", "--git-path", branch).stdout
    try:
        (ROOT / os.fsdecode(location.rstrip(b"\n"))).lstat()
    except FileNotFoundError:
        return True
    return False


def head_paths() -> set[str]:
    tree = git("rev-parse", "--verify", "--quiet", "HEAD^{tree}", allowed=(0, 1))
    if tree.returncode:
        if head_is_unborn():
            return set()
        raise ValueError("Git rev-parse failed: HEAD does not resolve to a tree")
    output = git("ls-tree", "-r", "-z", "--name-only", "--full-tree",
                 os.fsdecode(tree.stdout.strip())).stdout
    return set(filter(None, os.fsdecode(output).split("\0")))


def ignored_paths(names: set[str]) -> set[str]:
    if not names:
        return set()
    # The ./ prefix keeps leading colons in filenames literal.
    data = b"".join(os.fsencode(f"./{name}") + b"\0" for name in sorted(names))
    output = git("check-ignore", "--no-index", "-z", "--stdin",
                 data=data, allowed=(0, 1)).stdout
    return {name[2:] for name in os.fsdecode(output).split("\0") if name}


def worktree_paths() -> set[str]:
    files = set()
    pending = [Path(".")]
    while pending:
        directory = pending.pop()
        candidates = set()
        with os.scandir(ROOT / directory) as entries:
            for entry in entries:
                if entry.name == ".git":
                    continue
                name = (directory / entry.name).as_posix()
                if entry.is_dir(follow_symlinks=False):
                    candidates.add(name + "/")
                elif entry.is_symlink() or entry.is_file(follow_symlinks=False):
                    candidates.add(name)
        for name in candidates - ignored_paths(candidates):
            if name.endswith("/"):
                pending.append(Path(name))
            else:
                files.add(name)
    return files


def inspect_head_paths(tracked: set[str], errors: list[str]) -> tuple[set[str], set[str]]:
    files = set()
    classifiable = set()
    for name in sorted(tracked):
        path = Path(name)
        # Git also refuses ignore queries below a symlink.
        if any((ROOT / parent).is_symlink() for parent in reversed(path.parents[:-1])):
            errors.append(f"{name}: HEAD path has a symlink ancestor")
            continue
        classifiable.add(name)
        try:
            mode = (ROOT / path).lstat().st_mode
        except (FileNotFoundError, NotADirectoryError):
            continue
        if stat.S_ISREG(mode) or stat.S_ISLNK(mode):
            files.add(name)
    return files, classifiable


def prose_lines(text: str):
    fence = None
    in_comment = False
    for line in text.splitlines():
        marker = FENCE.match(line)
        if fence:
            if marker and marker[1][0] == fence[0] and len(marker[1]) >= len(fence):
                if not marker[2].strip():
                    fence = None
            continue
        if marker and not in_comment:
            fence = marker[1]
            yield ""
            continue
        # Remove HTML comments while preserving text after their closing marker.
        visible = ""
        while line:
            if in_comment:
                _, separator, line = line.partition("-->")
                in_comment = not separator
            else:
                before, separator, line = line.partition("<!--")
                visible += before
                in_comment = bool(separator)
        if not visible.startswith(("    ", "\t")):
            yield visible


def headings(lines: list[str]) -> set[str]:
    result: set[str] = set()
    counts: dict[str, int] = defaultdict(int)
    for line in lines:
        result.update(HTML_ID.findall(CODE.sub("", line)))
        match = HEADING.match(line)
        if not match:
            continue
        literal_spans = {}

        def protect_code(span: re.Match[str]) -> str:
            token = f"\ue000{len(literal_spans)}\ue001"
            delimiter = len(span[1])
            literal_spans[token] = span[0][delimiter:-delimiter]
            return token

        heading = CODE.sub(protect_code, match[1])
        heading = LINK.sub(lambda item: item[0].split("](", 1)[0].lstrip("!["), heading)
        heading = re.sub(r"<[^>]*>", "", heading)
        heading = re.sub(r"(?<!\w)(_+)(?=\S)(.+?)(?<=\S)\1(?!\w)", r"\2", heading)
        for token, literal in literal_spans.items():
            heading = heading.replace(token, literal)
        slug = re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
        index = counts[slug]
        candidate = slug if not index else f"{slug}-{index}"
        while candidate in result:
            index += 1
            candidate = f"{slug}-{index}"
        counts[slug] = index + 1
        result.add(candidate)
    return result


def line_limit(path: Path) -> int:
    if path.parts[:2] == SKILLS.parts:
        return 100
    return 150 if path.stem.lower() == "readme" else 1000


def check_documents(files: set[Path], errors: list[str]) -> None:
    docs = {}
    anchor_map = {}
    graph: dict[Path, set[Path]] = defaultdict(set)
    for path in sorted(files):
        if path.suffix.lower() not in MARKDOWN or (ROOT / path).is_symlink():
            continue
        data = (ROOT / path).read_bytes()
        count = data.count(b"\n") + int(bool(data) and not data.endswith(b"\n"))
        limit = line_limit(path)
        if count > limit:
            errors.append(f"{path}: {count} physical lines exceed {limit}")
        docs[path] = list(prose_lines(data.decode("utf-8")))
        anchor_map[path] = headings(docs[path])

    for path, lines in docs.items():
        for paragraph in re.split(r"\n[ \t]*\n", "\n".join(lines)):
            for link in LINK.finditer(CODE.sub("", paragraph)):
                target = link[1] or link[2]
                url = urlsplit(target)
                if url.scheme or url.netloc:
                    continue
                raw = unquote(url.path)
                destination = (ROOT / path.parent / raw if raw else ROOT / path).resolve()
                if not destination.is_relative_to(ROOT) or not destination.exists():
                    errors.append(f"{path}: link {target} does not resolve inside the repository")
                    continue
                relative = destination.relative_to(ROOT)
                if destination.is_file() and relative not in files:
                    errors.append(f"{path}: link {target} points to a file outside the maintained inventory")
                    continue
                if relative in anchor_map:
                    graph[path].add(relative)
                    if url.fragment and unquote(url.fragment) not in anchor_map[relative]:
                        errors.append(f"{path}: link {target} has a missing anchor")

    reached: set[Path] = set()
    pending = [Path("README.md")]
    while pending:
        path = pending.pop()
        if path not in reached:
            reached.add(path)
            pending.extend(graph[path])
    for path in docs:
        if path.parts[:2] == SKILLS.parts or path == Path("AGENTS.md"):
            continue
        if path not in reached:
            errors.append(f"{path}: unreachable from README.md")

    pending = [Path("AGENTS.md")]
    reached_skills: set[Path] = set()
    while pending:
        path = pending.pop()
        if path not in reached_skills:
            reached_skills.add(path)
            pending.extend(graph[path])
    for path in docs:
        if path.parts[:2] == SKILLS.parts and path not in reached_skills:
            errors.append(f"{path}: skill document lacks an AGENTS.md reading route")


def check_skills(files: set[Path], errors: list[str]) -> int:
    folders = {path.parts[2] for path in files if path.parts[:2] == SKILLS.parts and len(path.parts) >= 3}
    for folder in sorted(folders):
        directory = SKILLS / folder
        path = directory / "SKILL.md"
        if not SKILL_NAME.fullmatch(folder) or len(folder) > 64:
            errors.append(f"{directory}: invalid skill folder name")
        if path not in files or (ROOT / path).is_symlink():
            errors.append(f"{directory}: missing canonical SKILL.md")
            continue
        text = (ROOT / path).read_text(encoding="utf-8")
        match = re.match(r"\A---\n(.*?)\n---(?:\n|\Z)", text, re.S)
        if not match:
            errors.append(f"{path}: missing skill frontmatter")
            continue
        for key in ("name", "description"):
            values = re.findall(rf"^{key}:[ \t]*(.*)$", match[1], re.M)
            if len(values) != 1 or not values[0].strip():
                errors.append(f"{path}: expected one nonempty {key}")
            elif key == "name" and values[0].strip() != folder:
                errors.append(f"{path}: name must match skill folder")
    if not folders:
        errors.append("No canonical skills found")
    return len(folders)


def check_alias(path: str, target: str, files: set[Path], errors: list[str]) -> None:
    alias = ROOT / path
    if Path(path) not in files or not alias.is_symlink() or os.readlink(alias) != target:
        errors.append(f"{path}: expected a relative symlink with target {target}")
    elif not alias.exists():
        errors.append(f"{path}: broken alias")


def check_artifacts(tracked: set[str], errors: list[str]) -> None:
    probes = set(PRIVATE_PATHS)
    ignored = ignored_paths(probes | {".env.example"})
    for name in sorted(probes - ignored):
        errors.append(f"{name}: private artifact probe must be ignored")
    for name in sorted(ignored_paths(tracked)):
        errors.append(f"{name}: tracked private or generated artifact")
    if ".env.example" in ignored:
        errors.append(".env.example: safe environment example must remain trackable")


def check_runner_template(errors: list[str]) -> None:
    name = "agent-runner.example.json"
    try:
        config = json.loads((ROOT / name).read_text(encoding="utf-8"))
        if config["schemaVersion"] != 1 or config["artifactRoot"] != "LOCAL_ARTIFACTS":
            errors.append(f"{name}: expected schema version 1 and ignored LOCAL_ARTIFACTS root")
        if config["defaultBackend"] != "codex" or config["defaultModel"] != "gpt-6.2-sol":
            errors.append(f"{name}: expected Codex with gpt-6.2-sol")
        for pipeline in ("plan-authoring", "plan-execution", "polishing"):
            settings = config["pipelines"][pipeline]
            if settings["mode"] != "independent":
                errors.append(f"{name}: {pipeline} must use independent mode")
            if pipeline != "plan-authoring" and settings["finalization"] != "auto":
                errors.append(f"{name}: {pipeline} must discover finalization")
    except (OSError, ValueError, KeyError, TypeError) as error:
        errors.append(f"{name}: {error}")


def main() -> int:
    errors: list[str] = []
    try:
        committed, classifiable = inspect_head_paths(head_paths(), errors)
        files = set()
        for name in sorted(committed | worktree_paths()):
            path = ROOT / name
            if path.is_symlink() and (not path.exists() or not path.resolve().is_relative_to(ROOT)):
                errors.append(f"{name}: broken or external symlink")
            elif path.exists():
                files.add(Path(name))
        for required in ("README.md", "AGENTS.md", "agent-runner.example.json"):
            if Path(required) not in files:
                errors.append(f"{required}: file is missing from inventory")
        check_documents(files, errors)
        count = check_skills(files, errors)
        check_alias("CLAUDE.md", "AGENTS.md", files, errors)
        check_alias(".claude/skills", "../.agents/skills", files, errors)
        check_artifacts(classifiable, errors)
        if Path("agent-runner.example.json") in files:
            check_runner_template(errors)
    except (OSError, UnicodeError, ValueError) as error:
        errors.append(str(error))
    if errors:
        print("\n".join(f"FAIL {error}" for error in errors), file=sys.stderr)
        return 1
    print(f"Repository checks passed ({len(files)} files, {count} skills).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
