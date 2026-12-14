# Release Operations

The supervisor runs HOST acceptance after Runner releases the exact clean
packaged commit. NAS, hardware and Telegram trials require separate
authorization. Record each result against the full revision, image identity
and tested configuration in the [acceptance ledger](TESTING.md#acceptance-evidence).
Use [component receipts](TESTING.md#release-package-gates) for qualification history.

## Build and handoff

The [release package](DEVELOPMENT.md#release-package-assets) pins linux/amd64,
Rust 1.100.1, minimal Ubuntu 26.04, base digests, signed snapshots and package
locks. The build runs `cargo build --release --locked`. The
[HOST gate](TESTING.md#supervisor-container-gate) builds once and retains
the release archive and the raw metadata used to verify it. Use private
paths and a new export directory for every accepted revision.

```bash
just check-container --tracer "$tracer_executable" --tracer-dir "$tracer_bundle" \
  --diagnostic-receipt "$reviewed_diagnostic_receipt" --export-dir "$export_dir"
```

The supervisor uses the existing `ssh nas` alias and the stock engine and
Compose. Before any mutation, record Engine, Compose, image store, baseline
service health and holder checks. Inventory the unique project, unused local
tag, transfer files, image, disposable HDD/SSD paths, volume, device grants,
poller, test deadlines and expected writes. Follow
[NAS discovery and isolation](NAS_DISCOVERY.md#isolated-pilot).

On the receiving host, verify the transfer tar SHA-256 against the HOST
receipt before load. Select the config unambiguously by the verified tag
in the archive manifest and compare its raw bytes and digest with the
retained HOST config. Verify the retained raw OCI manifest and its config
reference. After scoped load, compare a fresh receiving save config byte for
byte with the HOST config and verify the tag's ordered inspected DiffIDs.
Compare manifest digests wherever the same OCI representation is retained.
Before every start compare the created container's `.Image` to the verified
receiving tag's engine-local `.Id`. Regenerate the build and revision-bound
evidence when the source revision changes.

## Prepare deployment

Use pre-existing absolute paths with administrator-controlled parents.
Map the protected TOML read-only at `/etc/surveillance/config.toml`, the
dedicated user HDD archive at `/data/recordings` and separate directories
on user SSD at `/data/state` and `/data/spool`. Match those paths in
[config.example.toml](../config.example.toml). Assign one service owner to
each archive/state/spool set. Check the real host directory identities and
ancestry for all three roles, match each to the inspected bind and verify
effective read/write/search access under mapped UID/GID and groups.

Use a separate disposable role set to test wrong-kind and unwritable
sources, a descendant of one role bound at a separate role path, a
read-only bind of the same inode and replacement of a role mount between
preflight and admission. Record whether the deployment guard or application
rejects each case and verify no unsafe admission or write occurred. Keep
unexercised cases pending. Use only stock Docker bind handling.

Use UID/GID `65532:65532`, a read-only root, all capabilities dropped,
no-new-privileges and zero published ports. Use an absolute, regular,
non-symlink token file outside the build context with mode `0400` or
`0600` and trusted parents. Verify the file-backed secret is mounted
read-only and readable under the mapped UID. Verify
`TELEGRAM_BOT_TOKEN_FILE=/run/secrets/telegram_bot_token` is the sole token
setting without printing the secret.

Use the stable host V4L2 node mapped to `/dev/video0`. Qualify the camera's
advertised input format, resolution and rate, then set the output rate,
start deadline and capture budgets in TOML. Select the ALSA override only
with an authorized microphone and matching PCM capture/control card index
and TOML card identifier. Set `audio.enabled = false` when omitting it.
Select the VA-API override only with the verified render node mapped to
`/dev/dri/renderD128` and the matching TOML encoder and render setting.
Check node identity, character-device type, effective access, exact numeric
supplementary groups and current holders immediately before use. Abort on
contention or unexpected grants. Observe device opens and eventual release.

With audio enabled, the microphone feeds the armed pre-event buffer and
recordings. While disarmed, only an explicitly authorized manual video clip
opens the microphone, and capture releases it when the clip is taken.
The optional `audio.gain_db` accepts whole dB from −24 to +24. Omission and
zero both use the original capture filter chain. The observed ALSA Mic level
was +48 dB out of +50 dB. Keep production digital gain at zero.
Telegram sends previews, recordings and requested media outside the NAS to
the configured recipients.

Grant control to exact numeric user ID and private chat ID pairs. Configure
verified private chats for automatic delivery separately. Use `/start` for
the control keyboard and `/help` for command descriptions. Disarming cancels
active manual work. Status and new manual captures remain available while
disarmed. Use controlled synthetic scenes and sound for testing, and keep real
deployment settings and identifiers private. [Telegram setup](../README.md#telegram-setup)

On each hosted startup, advisory setup verifies each distinct configured control
chat with `getChat` and registers commands in that private chat's scope while
polling continues. Lookup and registration each have a five-second deadline.
A rate limit ends the pass for that startup. During authorized live acceptance,
use [getMyCommands](https://core.telegram.org/bots/api#getmycommands) with
`scope.type = "chat"` and the verified private control chat ID. Confirm all eight
catalog entries in that chat's Telegram menu and exercise authorized `/start`
and `/help`. Keep the token, chat IDs and raw responses out of the acceptance record.

### Compose and scratch

The example uses a synthetic project and private env file. Set
`SURVEILLANCE_IMAGE` to the verified receiving tag, configure the bind and
device inputs above, and enable only the reviewed override files. Keep the
same env file, project, checkout and file selection for every command.
Clear any conflicting exported Compose or deployment variables first.
Example base substitutions for a pre-provisioned disposable pilot:

```dotenv
SURVEILLANCE_IMAGE=surveillance-pilot:verified
SURVEILLANCE_CONFIG=/etc/nas-surveillance/pilot.toml
SURVEILLANCE_TOKEN_FILE=/etc/nas-surveillance/secrets/pilot-token
SURVEILLANCE_ARCHIVE=/mnt/pilot-hdd/surveillance/recordings
SURVEILLANCE_STATE=/mnt/pilot-ssd/surveillance/state
SURVEILLANCE_SPOOL=/mnt/pilot-ssd/surveillance/spool
SURVEILLANCE_CAMERA=/dev/v4l/by-id/usb-Pilot_Camera-video-index0
SURVEILLANCE_CAMERA_GID=61001
SURVEILLANCE_SCRATCH_BYTES=33554432
```

```bash
project=surveillance-pilot
env_file=/etc/nas-surveillance/pilot.env
dc() {
  docker compose -p "$project" --env-file "$env_file" -f docker-compose.yml "$@"
}
dc config --format json
```

For ALSA, VA-API or both, add the corresponding
`-f docker-compose.alsa.yml` and/or `-f docker-compose.vaapi.yml` to the
function before `"$@"`. In each of the four normalized variants, check the
verified tag, `pull_policy: never`, binds and grants, and one writable
scratch mount at `/run/surveillance/scratch` with `volume.nocopy: true`.
The resolved volume `${project}_scratch` must use the built-in `local`
driver with `type=tmpfs`, `device=tmpfs` and options
`rw,noswap,noexec,nodev,nosuid,uid=65532,gid=65532,mode=0700,size=<bytes>`.
Choose the same exact decimal byte value for `SURVEILLANCE_SCRATCH_BYTES`
and `storage.scratch_bytes`. Align it to the target kernel page size
(`getconf PAGESIZE`) and budget for queued capture, the in-progress
segment and pre-roll at the configured bounds.

Require the resolved volume name to be absent on first creation. Reuse
requires the exact inventoried volume. After create, and before **every**
start, verify the project and volume labels, local driver and exact options.
Verify the container's actual config invocation, isolation, image, device
grants, bind identities and secret. Require a writable volume mount with the
exact name, target and NoCopy, and the intended service container as its
sole reference across all running and stopped containers.

```bash
volume="${project}_scratch"
dc create --pull never --no-build surveillance
cid=$(dc ps -aq surveillance)
docker volume inspect "$volume"
docker container inspect --format '{{.Image}} {{json .Mounts}} {{json .HostConfig.Mounts}}' "$cid"
docker ps -a --no-trunc --filter "volume=$volume" --format '{{.ID}}'
# After all pre-start checks pass:
dc start surveillance
dc ps surveillance
dc logs --tail 50 surveillance
```

Keep scoped logs private and retain only sanitized evidence. Reject unexpected
resources, sharing or imported scratch. On stock Docker, reproduce live
scratch with the verified image and scratch definition. Use a unique
disposable project and a private fixture directory outside the release.
Prepare the fixture in Bash with Compose support for `!reset` and
`!override`. The observer bind is read-only and the
override removes production binds, credentials and device grants. Run the
following as one Bash script from the release checkout with the private env
file as its sole argument. At each prompt, review the inspection output
against the contract above and the verified local image, or interrupt the
script to stop the proof. Compare live mount flags, UID/GID, mode and
capacity (block size times block count) with the request.

```bash
set -e
env_file=${1:?Supply the private deployment env file}
fixture_dir=$(mktemp -d)
fixture_project="scratch-proof-${fixture_dir##*.}"
fixture_project=${fixture_project,,}
fixture_volume="${fixture_project}_scratch"
export SCRATCH_PROOF_OWNER="$fixture_dir"
cat > "$fixture_dir/observe" <<'SH'
#!/bin/sh
exec /usr/bin/sleep 120
SH
chmod 0555 "$fixture_dir/observe"
export SCRATCH_OBSERVER="$fixture_dir/observe"
cat > "$fixture_dir/override.yml" <<'YAML'
services:
  surveillance:
    network_mode: none
    labels:
      org.nas-surveillance.scratch-proof: "${SCRATCH_PROOF_OWNER:?Set the fixture owner}"
    devices: !reset []
    group_add: !reset []
    secrets: !reset []
    environment: !reset {}
    command: !reset []
    entrypoint: ["/gate-observer"]
    volumes: !override
      - type: bind
        source: "${SCRATCH_OBSERVER:?Set the absolute observer path}"
        target: /gate-observer
        read_only: true
        bind:
          create_host_path: false
      - type: volume
        source: scratch
        target: /run/surveillance/scratch
        volume:
          nocopy: true
volumes:
  scratch:
    labels:
      org.nas-surveillance.scratch-proof: "${SCRATCH_PROOF_OWNER:?Set the fixture owner}"
YAML
scratch_dc() {
  docker compose -p "$fixture_project" --env-file "$env_file" \
    -f docker-compose.yml -f "$fixture_dir/override.yml" "$@"
}
fixture_cid=

find_scratch_container() {
  docker ps -aq --no-trunc \
    --filter "label=com.docker.compose.project=$fixture_project" \
    --filter "label=com.docker.compose.service=surveillance" \
    --filter "label=org.nas-surveillance.scratch-proof=$SCRATCH_PROOF_OWNER"
}

remove_scratch_fixture() {
  local cid labels volumes refs
  cid=$(find_scratch_container) || return 1
  if [[ -n $cid ]]; then
    [[ $cid =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ -z $fixture_cid || $cid == "$fixture_cid" ]] || return 1
    docker container stop "$cid" && docker container rm "$cid" || return 1
    refs=$(docker ps -aq --no-trunc --filter "id=$cid") || return 1
    [[ -z $refs ]] || return 1
  fi
  volumes=$(docker volume ls -q --filter "name=^$fixture_volume$") || return 1
  if [[ -n $volumes ]]; then
    [[ $volumes == "$fixture_volume" ]] || return 1
    labels=$(docker volume inspect --format \
      '{{.Driver}} {{index .Labels "com.docker.compose.project"}} {{index .Labels "com.docker.compose.volume"}} {{index .Labels "org.nas-surveillance.scratch-proof"}}' \
      "$fixture_volume") || return 1
    [[ $labels == "local $fixture_project scratch $SCRATCH_PROOF_OWNER" ]] || return 1
    refs=$(docker ps -aq --filter "volume=$fixture_volume") || return 1
    [[ -z $refs ]] || return 1
    docker volume rm "$fixture_volume" || return 1
    volumes=$(docker volume ls -q --filter "name=^$fixture_volume$") || return 1
    [[ -z $volumes ]] || return 1
  fi
  rm -- "$fixture_dir/observe" "$fixture_dir/override.yml" && rmdir -- "$fixture_dir"
}
finish_scratch_fixture() {
  local status=$?
  trap '' INT TERM HUP
  if ! remove_scratch_fixture; then
    printf 'Cleanup incomplete: project=%s container=%s volume=%s files=%s\n' \
      "$fixture_project" "${fixture_cid:-unconfirmed}" "$fixture_volume" "$fixture_dir" >&2
    exit 1
  fi
  exit "$status"
}
scratch_dc config --format json
existing=$(docker ps -aq --filter "label=com.docker.compose.project=$fixture_project")
test -z "$existing"
existing=$(docker volume ls -q --filter "name=^$fixture_volume$")
test -z "$existing"
trap finish_scratch_fixture EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

scratch_dc create --pull never --no-build surveillance
fixture_cid=$(find_scratch_container)
[[ $fixture_cid =~ ^[0-9a-f]{64}$ ]]

inspect_scratch_fixture() {
  docker volume inspect "$fixture_volume" || return 1
  docker container inspect "$fixture_cid" || return 1
  refs=$(docker ps -aq --no-trunc --filter "volume=$fixture_volume") || return 1
  test "$refs" = "$fixture_cid"
}
confirm_scratch_inspection() {
  local answer
  read -r -p 'Verified image, isolation, invocation and scratch? Type yes: ' answer </dev/tty
  test "$answer" = yes
}
inspect_scratch_fixture
confirm_scratch_inspection
docker container start "$fixture_cid"
scratch_dc exec -T --user 65532:65532 surveillance sh -euc '
  test "$(id -u):$(id -g)" = 65532:65532
  entries=$(find /run/surveillance/scratch -mindepth 1 -print -quit)
  test -z "$entries"
  stat -c "%a %u %g" /run/surveillance/scratch
  stat -f -c "%S %b" /run/surveillance/scratch
  grep " /run/surveillance/scratch " /proc/self/mountinfo
  marker=$(mktemp /run/surveillance/scratch/.scratch-marker.XXXXXX)
  printf "%s\n" scratch-fixture > "$marker"
  contents=$(cat "$marker")
  test "$contents" = scratch-fixture
'
read -r -p 'Verified live scratch flags, owner, mode and byte capacity? Type yes: ' answer </dev/tty
test "$answer" = yes
docker container stop "$fixture_cid"
inspect_scratch_fixture
confirm_scratch_inspection
docker container start "$fixture_cid"
running=$(scratch_dc ps -q surveillance)
test -n "$running"
running=$(docker container inspect --format '{{.Id}}' "$running")
test "$running" = "$fixture_cid"
scratch_dc exec -T --user 65532:65532 surveillance sh -euc '
  entries=$(find /run/surveillance/scratch -mindepth 1 -print -quit)
  test -z "$entries"
'
inspect_scratch_fixture
```

After the empty-project and absent-volume checks, cleanup runs on success,
failure and interruption. Recovery after partial creation requires the
invocation's ownership label on each resource, including when no container
ID was recorded. If cleanup is incomplete, use the printed project,
container ID, volume and retained fixture directory to verify ownership
before any manual removal or retry. Record normal startup separately with
approved pilot inputs.

## Run, restart and restore

The image installs `/usr/local/bin/nas-surveillance`. The equivalent
locked native build and CLI invocations are:

```bash
cargo +1.100.1 build --release --locked
target/release/nas-surveillance --config /etc/nas-surveillance/config.toml
target/release/nas-surveillance --config /etc/nas-surveillance/config.toml --validate-config
diagnostic_parent=$(mktemp -d)
target/release/nas-surveillance --diagnose-synthetic --output-dir "$diagnostic_parent"
```

Run the synthetic invocation in the isolated fixture with no network,
devices or credentials. It uses fake delivery and a 60-second work
deadline and retains verified original and preview on success. Validation
checks configuration, token and role access read-only without opening
SQLite. Exit status is 0 for success or clean signal shutdown, 1 for
operational failure and 2 for usage. Diagnose failures with redacted logs.

The supervisor queues one best-effort local log line per failed camera
capture attempt with its cause, public failure class, selected video path
when available, generation, one-based attempt number in the retry sequence
and whether video reached readiness. For process failures, the cause
distinguishes a child exit code or signal, a child wait error with errno
when available, and a classified VA-API decoder rejection. The line
contains fixed labels and typed values,
with no child stderr, paths, command arguments or credentials. These fields
identify the failure observed by the supervisor and the state of that attempt.
If log output stalls, new lines can be dropped when the queue fills so
capture cleanup and reopen can proceed.

A generic camera process exit during idle surveillance gets a three-second
grace period from the first loss. If capture reconnects before the deadline,
chat stays quiet and the local attempt log remains available. A persistent
outage yields one warning and a paired recovery notice. Classified failures
and interruptions that could affect a starting, active or sealing recording
are reported immediately. If capture exhausts retries while a warning is
deferred, the service reports terminal failure and eventual recovery through
its lifecycle notices.

In the observed incidents, each of the two camera warning and recovery
pairs appeared one second apart in chat. Both pairs fell outside the
exported recording coverage. No inspected file had a video timestamp
interval over 75 ms. The interruption duration, recording impact during
those intervals and cause remain undetermined.

Observe fresh disarmed startup, restored intent on restart, bounded
camera reopen and degraded video-only operation on microphone loss.
Verify device and worker release on disarm or graceful stop. Investigate
ownership or access failures before restart. Verify the same container
and valid mounts on stop/start and test rollback to the verified prior
image/config with an isolated compatible store or its paired backup.

Default retention is 30 days from closure. Headroom and the optional
archive cap can refuse new reservations. Cleanup protects unexpired
originals and active leases. The separate spool byte and delivery job
limits bound backlog. Pending automatic jobs resume after restart with
bounded backoff. Confirmed parts are skipped on retry. A lost
acknowledgement can cause bounded duplicates of an unconfirmed part,
identified by stable job and part identities. Expiry and revocation
release eligible outputs. Manual media has a lifetime of at most 30
seconds, with up to 10 seconds for the original authorized pair to retry
after a confirmed retryable failure, within that lifetime.

For backup, stop cleanly and verify quiescence. Back up the paired state
database directory, archive and outstanding spool together and preserve
permissions, ownership and metadata. Protect the private configuration and
secret separately. Restore the consistent set to pre-existing disjoint paths,
verify permissions and content, then validate the configuration. Before
starting the sole restore qualification instance, create it with
`network_mode: none` and inspect the created container to confirm it has
no network access. Pending automatic jobs can resume even when disarmed.
Verify restored intent, retained jobs and original playback locally. Stop
qualification before separately authorizing and explicitly enabling any
live delivery.

## Pilot and teardown

Run controlled physical and synthetic cases scoped to the authorized project,
devices, storage and deadlines in the [acceptance ledger](TESTING.md#acceptance-evidence).
For physical capture, create with a `network_mode: none` override and
inspect the created container for that mode before every start. Use
dedicated disposable archive, state and spool directories and a false token
to satisfy the token check. Keep the container isolated through shutdown.
Keep physical media local and keep those stores and their backups out of
every networked instance, including after restart or restore, so queued
automatic previews and recordings cannot be delivered later.

Use fresh stores and the owner's dedicated test bot for separately
authorized live Telegram trials. Control-only trials may proceed without
capture where the command permits. The packaged normal mode uses
device-backed capture, and `--diagnose-synthetic` generates media with
fake delivery. Live media trials through the packaged service require a
separately approved and verified synthetic-only source accessible through
its normal capture interface, with no grants to physical capture devices.
This release workflow supplies no such source. Keep live media cases
pending until that prerequisite is met, and keep combined physical capture
and live control cases pending when they cannot run within the approved
egress scope. Record standalone synthetic sends as component evidence.
Abort on out-of-scope writes or service regression.

Shared Relay polling requires separate authorization and prior proof that
every update survives handoff to and from the frozen executable, including
unclassified updates and refused dispatches that can advance the offset.
Record Relay's original state and arm an operator-controlled restoration
deadline independent of the pilot process. On success, failure, interruption
or deadline, stop the exact pilot poller, verify it no longer polls,
restore the same Relay and verify health and continuity of pending updates.
Leave Relay polling in place when preservation is unproven.

Use scoped stop/down for routine cleanup, preserving volumes, images and
path-owned storage.

```bash
dc stop surveillance
dc down
```

For an authorized scratch resize or pilot removal, stop and remove the
exact service container, inspect the inventoried scratch ownership and
require zero running or stopped references. Remove only that exact volume
and verify absence before provisioning again.

```bash
set -e
dc stop surveillance
dc rm -f surveillance
docker volume inspect "$volume"
refs=$(docker ps -aq --filter "volume=$volume")
test -z "$refs"
```

After verifying ownership and zero references, remove and recheck in the
same fail-fast shell. For the scratch fixture, use its captured volume
name and repeat the volume inspection and reference check after teardown.

```bash
refs=$(docker ps -aq --filter "volume=$volume")
test -z "$refs"
docker volume rm "$volume"
remaining=$(docker volume ls -q --filter "name=^$volume$")
test -z "$remaining"
```

For a resize apply the new aligned byte value to TOML and env, recreate
with `--pull never --no-build` and repeat pre-start and live proofs.
Inventory and authorize disposal of transfer files, images and trial paths
separately. Verify exact cleanup, release of device and polling claims and
baseline service health after teardown or rollback. Log each attempted
target mutation before the next, with UTC time, purpose, sanitized operation
and result, verification and rollback. [NAS change record](../.agents/skills/nas-operations/SKILL.md#change-record)

Retain sanitized receipts for the exact revision and configuration. Report
readiness through the approved Relay after all commits and gates pass.
