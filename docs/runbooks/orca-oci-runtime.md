# Orca OCI runtime pilot

Run the pilot as `gate@<remote-host>.<tailnet>.ts.net` on the existing Linux
`aarch64` OCI A1 VM. Name the paired runtime `acx-gate` and use a dedicated
profile and scratch workspace. The cloud-default `ubuntu@<remote-host>` account
has Docker and production access. Running Orca there would give its terminals
that same access. WorkBay's `validate_paired_host_target` guard requires a
dedicated gate login and refuses privileged accounts and ambiguous host names.
[Shared host guard](../../packages/mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/orca_remote_host.py)

Planning observed Orca `1.4.239` on the Mac. The commands below target
`v1.4.307` on the VM and its matching desktop CLI. The ARM64 server bundle
includes `orca-ide`, which starts the headless `orcad` runtime. Check the
installed versions and their help before any service or pairing change.
Linux `/usr/bin/orca` is the GNOME screen reader. Use the pinned `orca-ide`
path on the VM and `orca` on the Mac.
[Planning receipt](../reviews/orca-implementation-scope-20261024/planning-receipt.json)
[Orca v1.4.307 release](https://github.com/stablyai/orca/releases/tag/v1.4.307)
[Versioned server guide](https://github.com/stablyai/orca/blob/v1.4.307/docs/site/content/docs/remote-servers.mdx)

## Preflight from the operator checkout

Use the WorkBay Python 3.12 environment.

```bash
python3 scripts/orca/runtime_probe.py all --target 'gate@<remote-host>.<tailnet>.ts.net'
```

- `bootstrap.bootstrap_ready` covers noninteractive OS SSH using the existing
  trusted host key and requires a positive UID and the exact requested gate
  username from the remote probe. Missing, malformed, or duplicate identity
  records yield `ssh_identity_unreadable`. Bootstrap can succeed with zero
  pairs, a disconnected saved Orca SSH target, or unavailable GUI control.
  On SSH denial, authentication or host-key failure, or timeout, check the
  operator transport and retain the typed error. That receipt leaves VM
  liveness unknown.
- `bootstrap.runtime_executable_ready` observes `orca-ide` or `orcad` on
  the remote noninteractive PATH. A miss leaves installation status unknown.
  Pairing, mobile access, the saved SSH connection, and GUI control require
  their own observations. Supply `--paired-env acx-gate` to `bootstrap-probe`
  only after independently verifying that paired environment.
- `runtime.ready_to_start` requires the A1 architecture, flags declared in the
  CLI's `Options:` sections including `serve --supervise` and
  `serve service install --dry-run`, a running systemd user manager with
  `Linger=yes`, a readable finite cgroup v2 memory ceiling, at least 24 GiB
  available on the gate home filesystem, and at most 8 GiB of allocated
  scratch on the `/tmp` filesystem.
  A partial or timed-out `/tmp` scan leaves usage unknown. Resolve missing
  measurements and resource refusals through the host owner before starting.
  A missing CLI alone permits the separately approved installation below.

## Install the pinned headless bundle

Use the authorized gate SSH session and confirm the login, architecture, and
Tailscale address. Verify the host key through the existing trusted inventory.
Restrict tailnet access to the pilot's desktop and phone, and keep OCI ingress
for port `6801` closed to public networks.

On the VM, run the following from a private Bash session as `gate`. The install
uses a new versioned directory under the gate home. The checksum is from the
published ARM64 asset. [Release assets and hashes](https://github.com/stablyai/orca/releases/expanded_assets/v1.4.307)

```bash
set -euo pipefail
umask 077
test "$(id -un)" = gate
test "$(uname -m)" = aarch64
orca_release=v1.4.307
artifact=orca-server-linux-arm64.tar.gz
artifact_sha=acade6cfb6ffaa0a4804ede5a0f3503706e53f5e046cefd436138c87fef94d39
install_dir="$HOME/.local/opt/orca/$orca_release"
test ! -e "$install_dir"
mkdir -p "$(dirname "$install_dir")"
stage=$(mktemp -d "$(dirname "$install_dir")/.orca-stage.XXXXXXXX")
curl --fail --silent --show-error --location --connect-timeout 10 --max-time 180 \
  "https://github.com/stablyai/orca/releases/download/$orca_release/$artifact" \
  --output "$stage/$artifact"
printf '%s  %s\n' "$artifact_sha" "$stage/$artifact" | sha256sum --check --status
mkdir "$stage/bundle"
tar -xzf "$stage/$artifact" --strip-components=1 -C "$stage/bundle"
mv -T --no-clobber -- "$stage/bundle" "$install_dir"
test ! -e "$stage/bundle"
rm -- "$stage/$artifact"
rmdir -- "$stage"
orca_cli="$install_dir/bin/orca-ide"
"$orca_cli" --version
"$orca_cli" serve --help
"$orca_cli" serve service install --help
"$orca_cli" pair --help
loginctl show-user "$(id -u)" --property=Linger --value
```

If linger is off, have the authorized host operator run
`loginctl enable-linger gate` and verify the gate user manager is running.
Before installing the unit, rerun preflight from the operator checkout with
the installed **remote** CLI path. An absolute override is useful because the
bundle directory may be outside the noninteractive PATH.

```bash
ORCA_CLI_COMMAND=/home/gate/.local/opt/orca/v1.4.307/bin/orca-ide \
  python3 scripts/orca/runtime_probe.py runtime-probe --target 'gate@<remote-host>.<tailnet>.ts.net'
```

## Start the native systemd user service

Continue in the private `gate` shell after `ready_to_start=true`. Record the
previous profile selection (unset or its absolute path), existing Orca units
and terminal daemons, and the current linger state. The separate pilot profile
keeps prior data available for back-out. Stop if the pilot profile, unit, or
listener is already occupied. The dry run shows the profile-specific unit and
its startup arguments. The actual install enables and starts it immediately.
[Versioned unit renderer](https://github.com/stablyai/orca/blob/v1.4.307/src/cli/runtime/serve/supervision/serve-service-unit.ts)
[Versioned service installer](https://github.com/stablyai/orca/blob/v1.4.307/src/cli/server/serve-service.ts)

```bash
prior_profile_set=${ORCA_USER_DATA_PATH+x}
prior_profile=${ORCA_USER_DATA_PATH-}
pilot_uid=$(id -u)
[[ "$pilot_uid" =~ ^[1-9][0-9]*$ ]]
pilot_profile="$HOME/.local/state/orca-acx-gate"
pilot_ip=${PILOT_TAILNET_IP:?set the host Tailscale IPv4}
pilot_port=6801
tailnet_ip=$(tailscale ip -4)
listeners=$(ss -H -ltn "( sport = :$pilot_port )")
test "$tailnet_ip" = "$pilot_ip"
test -z "$listeners"
test ! -e "$pilot_profile"
mkdir -p -- "$(dirname "$pilot_profile")"
mkdir -m 700 -- "$pilot_profile"
export ORCA_USER_DATA_PATH="$pilot_profile"
service_args=(--command "$orca_cli" --port "$pilot_port" --bind "$pilot_ip"
              --pairing-address "$pilot_ip" --refuse-public)
preview=$("$orca_cli" serve service install "${service_args[@]}" --dry-run --json)
pilot_unit=$(printf '%s\n' "$preview" | python3 -c 'import json, sys; print(json.load(sys.stdin)["result"]["name"])')
pilot_unit_path=$(printf '%s\n' "$preview" | python3 -c 'import json, sys; print(json.load(sys.stdin)["result"]["unitPath"])')
printf '%s\n' "$preview"
[[ "$pilot_unit" =~ ^orca-serve-[0-9a-f]{8}\.service$ ]]
[[ "$pilot_unit_path" == "$HOME/"* ]]
test "${pilot_unit_path##*/}" = "$pilot_unit"
load_state=$(systemctl --user show "$pilot_unit" --property=LoadState --value) || test "$load_state" = not-found
test "$load_state" = not-found
test ! -e "$pilot_unit_path"
test ! -L "$pilot_unit_path"
test ! -e "$pilot_unit_path.d"
test ! -L "$pilot_unit_path.d"
```

Confirm the preview contains the pilot profile, `--supervise --no-pairing`,
the literal Tailscale bind and port, and `--refuse-public`. Record the gate UID,
CLI path, port, exact unit name and path, profile path, and prior selection
for rollback. Set the limits before the first start because the terminal daemon
can retain its settings across a server restart. The example caps each
terminal at 1 GiB and 128 tasks.
Size both against the observed gate limits and leave capacity for co-tenants.
[Versioned serve options](https://github.com/stablyai/orca/blob/v1.4.307/src/cli/specs/serve.ts)

```bash
pilot_dropin="$pilot_unit_path.d/50-acx-gate-limits.conf"
mkdir -m 700 -- "$pilot_unit_path.d"
cat >"$pilot_dropin" <<'EOF'
[Service]
Environment=ORCA_TERMINAL_MEMORY_MAX=1G
Environment=ORCA_TERMINAL_PROCESS_CEILING=128
EOF
"$orca_cli" serve service install "${service_args[@]}" --json
systemctl --user is-active "$pilot_unit"
ss -H -ltn "( sport = :$pilot_port )"
```

Verify the listener is exactly `"${pilot_ip}:6801"` before issuing grants.
`--pairing-address` sets the advertised address. `--bind` sets the listener.
Use the native supervised unit in the preview as the sole service for this
profile.

## Pair desktop and phone over Tailscale

Use a private, unrecorded terminal as `gate` with `ORCA_USER_DATA_PATH` still
set to the pilot profile. Keep pairing codes, URLs, QR images, provider
credentials, and raw pairing diagnostics out of history, transcripts, service
logs, and WorkBay receipts. Generate each grant for the intended device.
[Orca pairing documentation for v1.4.307](https://github.com/stablyai/orca/blob/v1.4.307/docs/site/content/docs/remote-servers.mdx#pair-without-restarting-the-server)

```bash
"$orca_cli" pair --address "$pilot_ip"
```

On the Mac, inspect `orca host list --json` for saved SSH targets that collide
with `acx-gate`. Confirm the saved target's identity and preserve any
associated work before removing it. For an approved collision, set
`saved_ssh_id` to the exact saved SSH target ID and run
`orca host rm --host "ssh:$saved_ssh_id" --json`. Then register the desktop
grant and retain only the returned environment name and ID.
[Versioned CLI reference](https://github.com/stablyai/orca/blob/v1.4.307/docs/site/content/docs/cli/reference.mdx)

```bash
(
  set +x
  set +a
  set -euo pipefail
  unset ORCA_ENVIRONMENT ORCA_PAIRING_CODE ORCA_REMOTE_PAIRING pairing_code
  printf 'Paste the desktop pairing code: ' >&2
  IFS= read -rs pairing_code || exit 1
  printf '\n' >&2
  if ! ENV_ID=$(
    orca environment add --name acx-gate --pairing-code "$pairing_code" --json 2>/dev/null |
      python3 -c '
import json, re, sys

try:
    env_id = json.load(sys.stdin)["result"]["environment"]["id"]
except (KeyError, TypeError, ValueError):
    sys.exit(1)
if (
    not isinstance(env_id, str)
    or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", env_id)
    or env_id == "local"
):
    sys.exit(1)
print(env_id)
'
  ); then
    printf '%s\n' 'Orca desktop registration failed or returned an invalid environment ID.' >&2
    exit 1
  fi
  unset pairing_code
  if ! orca status --environment "$ENV_ID" --json 2>/dev/null |
    python3 -c '
import json, sys

try:
    status = json.load(sys.stdin)
    result = status["result"]
    target = result["target"]
    matched = (
        status["ok"] is True
        and target["kind"] == "environment"
        and target["environment"] == sys.argv[1]
        and result["runtime"]["reachable"] is True
    )
except (KeyError, TypeError, ValueError):
    matched = False
sys.exit(0 if matched else 1)
' "$ENV_ID"; then
    printf '%s\n' 'Orca live status verification failed for the registered environment.' >&2
    exit 1
  fi
  printf 'acx-gate environment ID: %s\n' "$ENV_ID"
)
```

The private prompt and disabled shell tracing keep the grant out of history
and trace output. The grant is briefly visible in process arguments during
registration. Prefer stdin or a private file if Orca adds support.

After the desktop verifies live status for the returned ID, check the
environment against the VM. On the VM use
`"$orca_cli" pair --mobile --address "$pilot_ip"` to generate a separate
mobile grant. With the phone on the same tailnet, open Orca Mobile, choose
**Pair**, and scan the QR code or paste the link privately.

## Accept the VM-owned scratch session

1. On the desktop, open one scratch workspace and terminal on `acx-gate`.
   Record its workspace and terminal session IDs and the start time in UTC.
2. In that terminal, run the following. Confirm the effective memory and
   task limits in the terminal's own cgroup before proceeding.

   ```bash
   scope=$(awk -F: '$1 == "0" {print $3}' /proc/$$/cgroup)
   cat "/sys/fs/cgroup$scope/memory.max" "/sys/fs/cgroup$scope/pids.max"
   scratch=$(mktemp -d "$HOME/.local/state/orca-acx-gate/scratch.XXXXXXXX")
   cd "$scratch"
   for sample in 1 2 3 4 5 6; do date -u +%FT%TZ | tee -a timeline.txt; sleep 10; done &
   ```

3. Close the Mac and confirm it is disconnected. On the phone, open the same
   session, observe a later timestamp, and append a reply with
   `printf 'phone %s\n' "$(date -u +%FT%TZ)" | tee -a timeline.txt`.
4. Reopen the Mac. Reconnect to the original terminal and confirm its session
   ID, the phone reply, and the absence of duplicate terminals or agents.
   Record both observed times and the result. If testing a service restart,
   restart only the recorded pilot unit and verify the same session again.
   Fixture receipts leave mobile acceptance unknown.

## Back-out

From the `gate` shell, reestablish the recorded `pilot_uid`, `pilot_profile`,
`pilot_unit`, `pilot_unit_path`, `pilot_port`, `orca_cli`, and prior profile
variables if needed. Export `ORCA_USER_DATA_PATH="$pilot_profile"`. Inventory
the pilot workspace, sessions, daemon PID and
cgroups before stopping. Preserve scratch work and close only confirmed
disposable pilot terminals through Orca. If retiring the pilot grants, use
`"$orca_cli" pair devices --environment local` and
`"$orca_cli" pair revoke "$device_id" --environment local` for the recorded
pilot device IDs while the service is reachable.

Before stopping the unit, the block checks systemd's loaded fragment and
requires Orca to report a `live` or `exited` verdict for the same unit and path
under the exported profile.
[Orca v1.4.307 service status](https://github.com/stablyai/orca/blob/v1.4.307/src/cli/server/serve-service.ts#L168-L237)

On the Linux VM, GNU `timeout` gives the Orca check 10 seconds by default,
then sends TERM and waits up to two more seconds before sending KILL.
Set `WORKBAY_ORCA_ROLLBACK_STATUS_TIMEOUT_S` to a whole number from 1 to 999
to override the initial deadline in seconds.

```bash
(
  set -euo pipefail
  : "${pilot_uid:?restore the recorded gate UID}" \
    "${pilot_profile:?restore the recorded pilot profile}" \
    "${ORCA_USER_DATA_PATH:?select the recorded pilot profile}" \
    "${pilot_unit:?restore the recorded pilot unit}" \
    "${pilot_unit_path:?restore the recorded unit path}" \
    "${orca_cli:?restore the recorded Orca CLI path}" \
    "${pilot_port:?restore the recorded pilot port}"
  actual_user=$(id -un) || exit 1
  actual_uid=$(id -u) || exit 1
  [[ "$actual_user" == gate && "$actual_uid" =~ ^[1-9][0-9]*$ && "$actual_uid" == "$pilot_uid" ]] || exit 1
  [[ "$ORCA_USER_DATA_PATH" == "$pilot_profile" ]] || exit 1
  export ORCA_USER_DATA_PATH="$pilot_profile"
  [[ "$pilot_unit" =~ ^orca-serve-[0-9a-f]{8}\.service$ && "$pilot_unit_path" == /*/"$pilot_unit" ]] || exit 1
  fragment_path=$(systemctl --user show "$pilot_unit" --property=FragmentPath --value) || exit 1
  [[ "$fragment_path" == "$pilot_unit_path" ]] || exit 1
  status_timeout_s=${WORKBAY_ORCA_ROLLBACK_STATUS_TIMEOUT_S-10}
  if [[ ! "$status_timeout_s" =~ ^[1-9][0-9]{0,2}$ ]]; then
    printf '%s\n' 'WORKBAY_ORCA_ROLLBACK_STATUS_TIMEOUT_S must be a whole number from 1 to 999.' >&2
    exit 1
  fi
  if ! timeout -k 2s "$status_timeout_s" bash -o pipefail -s -- \
    "$orca_cli" "$pilot_unit" "$fragment_path" <<'ORCA_STATUS'
# Keep the pipeline supervised through the kill grace period.
trap ':' TERM
"$1" serve service status --json </dev/null | python3 -c '
import json, sys

try:
    status = json.load(sys.stdin)
    resolved = status["result"]
    matched = (
        status["ok"] is True
        and resolved["name"] == sys.argv[1]
        and resolved["unitPath"] == sys.argv[2]
        and resolved["verdict"] in ("live", "exited")
    )
except (KeyError, TypeError, ValueError):
    matched = False
sys.exit(0 if matched else 1)
' "$2" "$3"
ORCA_STATUS
  then
    printf '%s\n' 'Orca service status failed, timed out, or could not confirm a live or exited verdict for the recorded pilot unit and path.' >&2
    exit 1
  fi
  systemctl --user stop "$pilot_unit"
  "$orca_cli" serve service uninstall --json
  rm -- "$pilot_unit_path.d/50-acx-gate-limits.conf"
  systemctl --user daemon-reload
  "$orca_cli" serve service status --json
  ss -H -ltn "( sport = :$pilot_port )"
)
```

Native uninstall can leave the terminal daemon and sessions alive. With the
pilot profile selected, try `"$orca_cli" terminal-daemon status --environment
local --json`. Correlate the recorded PIDs and scopes with the user process
and cgroup inventory, including when the runtime CLI is unreachable.
Record each surviving session's owner and disposition. Hold the profile and
bundle if anything survives or remains unknown. Avoid broad TERM/KILL, daemon
restart, linger changes, or deleting shared state during this back-out.
[Versioned terminal-daemon commands](https://github.com/stablyai/orca/blob/v1.4.307/src/cli/specs/terminal-daemon.ts)

```bash
ps -u "$(id -u)" -o pid,ppid,comm
systemctl --user list-units --type=scope --all --no-pager
# For each previously recorded PID or one identified in its pilot scope:
if [[ ${pilot_pid-} =~ ^[0-9]+$ ]] && [ -d "/proc/$pilot_pid" ]; then
  if ! ps -p "$pilot_pid" -o pid,ppid,comm || ! cat "/proc/$pilot_pid/cgroup"; then
    printf 'Recheck pilot PID %s before clearing the hold.\n' "$pilot_pid" >&2
  fi
fi

if [ "$prior_profile_set" = x ]; then
  export ORCA_USER_DATA_PATH="$prior_profile"
else
  unset ORCA_USER_DATA_PATH
fi
```

Verify the prior profile selection and the preexisting units against the
baseline. Restore a removed client alias only from its saved configuration
and only after the collision is gone. Retain the pilot's private profile and
scratch evidence until the disposition of every surviving session is known.
