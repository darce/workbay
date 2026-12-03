#!/usr/bin/env python3
"""Run the VRE-04 DAG, supervisor crash, host projection, and landing checks."""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import signal
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from workbay_orchestrator_mcp.orchestration import wave_compiler, wave_journal, wave_transport
from workbay_orchestrator_mcp.orchestration.wave_cli import _checkout_git_env

SCHEMA = "workbay/vre04-wave-acceptance@1"
WAVE = "vre04-acceptance"
TASK = "internal"
LANES = ("lane-a", "lane-b", "lane-c", "lane-d")
DEPENDENCY = {"lane": "lane-d", "depends_on": "lane-a"}
PORTABLE_TEST_COMMANDS = tuple(f"python3 test_lane.py {lane}" for lane in LANES)
SUPERVISOR = "workbay_orchestrator_mcp.orchestration.wave_supervisor"
OPERATOR = "workbay_orchestrator_mcp.orchestration.wave_cli"

STAGE_COMMAND = r'''#!/usr/bin/env python3
import ast
import base64
import json
import os
import sys
import time
from pathlib import Path

stage = sys.argv[1]
result = Path(os.environ["WORKBAY_WAVE_RESULT_PATH"])
brief = result.with_name("wave-brief.txt")
job = os.environ["WORKBAY_WAVE_JOB_ID"]
if stage == "implement":
    chunks = [arg.split("=", 1)[1] for arg in sys.argv[2:] if arg.startswith("--brief-chunk=")]
    brief.write_bytes(base64.b64decode("".join(chunks), validate=True))
lane = brief.read_text(encoding="utf-8").strip()
path = Path(f"{lane}.py")
verdict = {
    "schema_version": 1,
    "job_id": job,
    "plan_digest": os.environ["WORKBAY_WAVE_PLAN_DIGEST"],
    "stage": stage,
    "ok": True,
}
if stage == "implement":
    scratch = Path(__file__).parent
    with (scratch / f"{lane}.implement.log").open("a", encoding="utf-8") as runs:
        runs.write(job + "\n")
    if lane != "lane-a":
        deadline = time.monotonic() + 90
        while not (scratch / "resume-lanes").exists():
            if time.monotonic() >= deadline:
                raise SystemExit("Supervisor restart checkpoint was never released")
            time.sleep(0.05)
    path.write_text(f'VALUE = "{lane}"\n', encoding="utf-8")
elif stage == "review":
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    if ast.get_docstring(tree) is None:
        verdict["findings"] = [{
            "finding_id": f"{lane}-module-docstring",
            "severity": "low",
            "file_path": str(path),
            "description": "The module has no docstring describing its acceptance value.",
            "fix": "Document the module's acceptance value.",
        }]
elif stage == "fix":
    path.write_text('"""Value for this acceptance lane."""\n' + path.read_text(), encoding="utf-8")
else:
    raise SystemExit(f"Unknown stage {stage}")
result.write_text(json.dumps(verdict), encoding="utf-8")
'''

TEST_COMMAND = """\
import runpy
import sys

lane = sys.argv[1]
value = runpy.run_path(f"{lane}.py")["VALUE"]
if sys.platform != "linux" or value != lane:
    raise SystemExit(f"Expected {lane} on Linux, got {value} on {sys.platform}")
"""


def validate_vre04_acceptance(payload: dict) -> list[str]:
    """Return every failed acceptance check without coercing evidence types."""
    if not isinstance(payload, dict):
        return ["payload must be an object"]
    problems = []
    for key, expected in (("schema", SCHEMA), ("mode", "vm_resident_wave"), ("overall_verdict", "pass")):
        if payload.get(key) != expected:
            problems.append(f"{key} must be {expected!r}")
    if "vm_hostname" in payload:
        problems.append("vm_hostname must be omitted from the receipt")
    commands = payload.get("projected_test_commands")
    if (
        not isinstance(commands, list)
        or len(commands) != len(PORTABLE_TEST_COMMANDS)
        or any(command not in commands for command in PORTABLE_TEST_COMMANDS)
    ):
        problems.append("projected_test_commands must list the portable Python command for each lane")
    for key, minimum in (("lane_count", 4), ("projected_tests_count", 1), ("projected_findings_count", 1)):
        value = payload.get(key)
        if type(value) is not int or value < minimum:
            problems.append(f"{key} must be an integer of at least {minimum}")
    edges = payload.get("dependency_edges")
    if not isinstance(edges, list) or DEPENDENCY not in edges:
        problems.append("dependency_edges must contain lane-d depending on lane-a")
    for key in ("dependency_order_verified", "supervisor_kill_resume_verified", "host_only_landing_verified"):
        if payload.get(key) is not True:
            problems.append(f"{key} must be true")
    for key in ("second_pull_new_journal_rows", "second_pull_new_handoff_rows"):
        if type(payload.get(key)) is not int or payload[key] != 0:
            problems.append(f"{key} must be integer zero")
    return problems


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603
        ["git", "-C", str(repo), *args],  # noqa: S607
        env=_checkout_git_env(),
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    _require(result.returncode == 0, f"git {' '.join(args)} failed\n{result.stderr.strip()}")
    return result.stdout.rstrip("\n")


def _refs(repo: Path) -> dict[str, str]:
    return dict(line.split() for line in _git(repo, "for-each-ref", "--format=%(refname) %(objectname)").splitlines())


def _publish(root: Path, host: Path, vm: Path) -> dict[str, Any]:
    host.mkdir()
    _git(host, "init", "--quiet", "--initial-branch=main")
    for key, value in (
        ("user.name", "VRE-04 Acceptance"),
        ("user.email", "vre04@workbay.invalid"),
        ("core.hooksPath", os.devnull),
        ("commit.gpgSign", "false"),
    ):
        _git(host, "config", key, value)
    for lane in LANES:
        (host / f"{lane}.py").write_text("VALUE = None\n", encoding="utf-8")
    (host / "test_lane.py").write_text(TEST_COMMAND, encoding="utf-8")
    _git(host, "add", ".")
    _git(host, "commit", "--quiet", "-m", "Acceptance base")
    _git(root, "clone", "--quiet", "--bare", "--no-local", str(host), str(vm))
    _git(vm, "config", "user.name", "VRE-04 Supervisor")
    _git(vm, "config", "user.email", "vre04-supervisor@workbay.invalid")
    _git(vm, "config", "core.hooksPath", os.devnull)
    _git(host, "remote", "add", "origin", vm.as_uri())

    launcher = root / "acceptance-stage"
    launcher.write_text(STAGE_COMMAND, encoding="utf-8")
    launcher.chmod(0o700)
    manifest = {
        "wave": WAVE,
        "base_sha": "HEAD",
        "lanes": {
            lane: {
                "paths": [f"{lane}.py"],
                "depends_on": ["lane-a"] if lane == "lane-d" else [],
                "brief": lane,
                "backend": "vre04-local-stage",
                "test_command": [sys.executable, "test_lane.py", lane],
                "timeout_s": 120,
            }
            for lane in LANES
        },
    }
    spec = wave_compiler.compile_wave_spec(manifest, repo=host, launcher_path=launcher)
    spec_path = root / "wave.json"
    spec_path.write_text(json.dumps(spec, sort_keys=True), encoding="utf-8")
    pushed = wave_transport.push(host, WAVE, spec_path, remote=vm.as_uri(), base=spec["base_sha"])
    _require(pushed["ok"], f"Wave input publication failed {pushed}")
    _require(
        _git(vm, "rev-parse", f"refs/workbay/wave-inputs/{WAVE}") == pushed["inputs"],
        "VM inputs differ from the published inputs",
    )
    return spec


@contextmanager
def _supervisor(root: Path, vm: Path, log: Path) -> Iterator[subprocess.Popen]:
    env = _checkout_git_env()
    env.pop("WORKBAY_WAVE_SUPERVISOR_ADAPTER", None)
    env["WORKBAY_HANDOFF_STATE_DIR"] = str(root / "vm-state")
    env["WORKBAY_HANDOFF_CURRENT_TASK_PATH"] = str(root / "vm-state" / "CURRENT_TASK.json")
    with log.open("w", encoding="utf-8") as output:
        process = subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                "-m",
                SUPERVISOR,
                "run",
                "--repo",
                str(vm),
                "--wave",
                WAVE,
                "--width",
                "2",
                "--attempt-budget",
                "1",
                "--poll-s",
                "0.2",
                "--max-rounds",
                "500",
            ],
            cwd=vm,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)


def _wait_for_checkpoint(root: Path, vm: Path, process: subprocess.Popen, log: Path) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        _require(process.poll() is None, f"Supervisor exited before the kill checkpoint\n{log.read_text()}")
        events = wave_journal.read(vm, WAVE)
        integrated_a = any(event.kind == "lane.integrated" and event.fields["lane_id"] == "lane-a" for event in events)
        submitted_b = any(event.kind == "lane.submitted" and event.fields["lane_id"] == "lane-b" for event in events)
        if integrated_a and submitted_b and (root / "lane-b.implement.log").is_file():
            return
        time.sleep(0.1)
    tail = [(event.kind, event.fields.get("reason")) for event in wave_journal.read(vm, WAVE)[-8:]]
    raise RuntimeError(f"Supervisor did not reach the kill checkpoint. Latest journal events {tail}")  # noqa: TRY003


def _stop_scratch_workers(vm: Path) -> None:
    jobs = vm / "workbay-waveexecutor" / "waves" / WAVE / "jobs"
    units = []
    for state_path in jobs.glob("*/state.json"):
        unit = json.loads(state_path.read_text(encoding="utf-8")).get("job_unit")
        if isinstance(unit, str) and re.fullmatch(r"workbay-job-[0-9a-f]{64}\.service", unit):
            units.append(unit)
    if units:
        subprocess.run(  # noqa: S603
            ["systemctl", "--user", "stop", *units],  # noqa: S607
            capture_output=True,
            timeout=20,
            check=False,
        )


def _run_wave(root: Path, vm: Path) -> tuple[list[wave_journal.JournalEvent], dict[str, Any]]:
    first_log = root / "supervisor-first.log"
    resumed_log = root / "supervisor-resumed.log"
    try:
        with _supervisor(root, vm, first_log) as first:
            _wait_for_checkpoint(root, vm, first, first_log)
            first.kill()
            killed_rc = first.wait(timeout=10)
        before_resume = wave_journal.read(vm, WAVE)
        integrated_before = [event for event in before_resume if event.kind == "lane.integrated"]
        _require(killed_rc == -signal.SIGKILL, "Supervisor did not die from SIGKILL")
        _require(
            [event.fields["lane_id"] for event in integrated_before] == ["lane-a"],
            "Kill must occur after lane-a integrates and while the wave is incomplete",
        )
        with _supervisor(root, vm, resumed_log) as resumed:
            (root / "resume-lanes").touch()
            resumed_rc = resumed.wait(timeout=100)
        _require(resumed_rc == 0, f"Resumed supervisor exited {resumed_rc}\n{resumed_log.read_text()}")
    except BaseException:
        _stop_scratch_workers(vm)
        raise

    events = wave_journal.read(vm, WAVE)
    _require(events[: len(before_resume)] == before_resume, "Resumed supervisor changed the existing journal")
    submits = [event for event in events if event.kind == "lane.submitted"]
    _require(
        Counter((event.fields["lane_id"], event.fields["attempt"]) for event in submits)
        == Counter((lane, 1) for lane in LANES),
        "Each lane must be submitted once on attempt one",
    )
    for event in submits:
        fields = event.fields
        _require(fields.get("admission", {}).get("admitted") is True, "Missing measured admission receipt")
        log = root / f"{fields['lane_id']}.implement.log"
        _require(log.read_text().splitlines() == [fields["job"]["job_id"]], "A worker implementation ran again")
    return events, {
        "killed_exit_code": killed_rc,
        "resumed_exit_code": resumed_rc,
        "journal_rows_at_kill": len(before_resume),
        "integrated_at_kill": ["lane-a"],
        "lane_a_integration_event_id": integrated_before[0].event_id,
        "worker_implementations": {event.fields["lane_id"]: 1 for event in submits},
        "measured_admissions": len(submits),
    }


def _operator(host: Path, state_dir: Path, verb: str, *args: str) -> dict[str, Any]:
    env = {
        **_checkout_git_env(),
        "WORKBAY_HANDOFF_STATE_DIR": str(state_dir),
        "WORKBAY_HANDOFF_CURRENT_TASK_PATH": str(state_dir / "CURRENT_TASK.json"),
    }
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-m", OPERATOR, verb, "--repo", str(host), "--wave", WAVE, "--json", *args],
        cwd=host,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    _require(result.returncode == 0, f"wave {verb} exited {result.returncode}\n{result.stdout}{result.stderr}")
    receipt = json.loads(result.stdout)
    _require(receipt["ok"] is True, f"wave {verb} returned a failed receipt {receipt}")
    return receipt


def _row_counts(db: sqlite3.Connection) -> dict[str, int]:
    counts = {}
    for (table,) in db.execute("SELECT name FROM sqlite_schema WHERE type = 'table'"):
        identifier = table.replace('"', '""')
        counts[table] = db.execute(f'SELECT count(*) FROM "{identifier}"').fetchone()[0]  # noqa: S608
    return counts


def _collect(host: Path, vm: Path, root: Path, events: list[wave_journal.JournalEvent]) -> dict[str, Any]:
    state_dir = root / "host-state"
    journal = root / "journal.sqlite"
    collect_args = ("--remote", vm.as_uri(), "--store-path", str(journal), "--task-ref", TASK)
    first = _operator(host, state_dir, "collect", *collect_args)
    with wave_journal.open_journal_store(journal, repo=host) as store:
        event_ids = [row[0] for row in store.execute("SELECT event_id FROM journal_events ORDER BY rowid")]
    _require(first["inserted"] == len(events), "First collection did not import the complete VM journal")
    _require(event_ids == [event.event_id for event in events], "Host and VM journal event identities differ")

    with closing(sqlite3.connect(f"{(state_dir / 'handoff.db').as_uri()}?mode=ro", uri=True)) as handoff:
        tests = [
            row[0]
            for row in handoff.execute(
                "SELECT command FROM verified_tests WHERE task_ref = ? AND passed = 1 AND exit_code = 0", (TASK,)
            )
        ]
        for lane in LANES:
            _require(f"{sys.executable} test_lane.py {lane}" in tests, f"Missing Linux test for {lane}")
        findings = handoff.execute(
            "SELECT finding_id, file_path FROM review_findings WHERE task_ref = ? AND length(description) > 0", (TASK,)
        ).fetchall()
        _require(bool(findings), "No review findings reached Handoff")
        lanes = dict(handoff.execute("SELECT lane_id, status FROM worktree_lanes WHERE task_ref = ?", (TASK,)))
        _require(lanes == {f"wave:{WAVE}:{lane}": "review" for lane in LANES}, "Lanes are not ready for host landing")
        decisions = dict(handoff.execute("SELECT decision, commit_sha FROM decisions WHERE task_ref = ?", (TASK,)))
        expected_decisions = {
            f"wave_lane_integrated_{WAVE}_{event.fields['lane_id']}": event.fields["wave_tip"]
            for event in events
            if event.kind == "lane.integrated"
        }
        _require(decisions == expected_decisions, "Handoff integration decisions differ from the journal")
        before = _row_counts(handoff)
        before_version = handoff.execute("PRAGMA data_version").fetchone()
        second = _operator(host, state_dir, "collect", *collect_args)
        after = _row_counts(handoff)
        _require(
            after == before and handoff.execute("PRAGMA data_version").fetchone() == before_version,
            "Second collection changed the Handoff database",
        )
    with wave_journal.open_journal_store(journal, repo=host) as store:
        second_count = store.execute("SELECT count(*) FROM journal_events").fetchone()[0]
    _require(second_count == len(event_ids) and second["inserted"] == 0, "Second collection added journal rows")

    return {
        "first_pull_new_journal_rows": first["inserted"],
        "second_pull_new_journal_rows": second["inserted"],
        "second_pull_new_handoff_rows": sum(after.values()) - sum(before.values()),
        "projected_tests_count": len(tests),
        "projected_findings_count": len(findings),
        "projected_integration_decisions": len(decisions),
        "projected_test_commands": list(PORTABLE_TEST_COMMANDS),
        "projected_finding_ids": sorted({finding_id for finding_id, _ in findings}),
    }


def run_acceptance(output_path: str | Path) -> dict[str, Any]:
    """Generate a passing receipt from an isolated live Linux VM wave."""
    _require(sys.platform == "linux", "VRE-04 acceptance requires Linux")
    started = time.monotonic()
    with TemporaryDirectory(prefix="workbay-vre04-") as scratch:
        root = Path(scratch)
        host, vm = root / "host", root / "vm.git"
        spec = _publish(root, host, vm)
        host_before, vm_before = _refs(host), _refs(vm)
        wave_ref, journal_ref = f"refs/heads/wave/{WAVE}", wave_journal.wave_ref(WAVE)
        events, recovery = _run_wave(root, vm)
        vm_after = _refs(vm)
        submitted_jobs = {
            event.fields["lane_id"]: event.fields["job"]["job_id"] for event in events if event.kind == "lane.submitted"
        }
        candidate_refs = {f"refs/workbay-lanes/{WAVE}/{lane}/{job}" for lane, job in submitted_jobs.items()}
        changed = {ref for ref in vm_before.keys() | vm_after.keys() if vm_before.get(ref) != vm_after.get(ref)}
        _require(changed == {wave_ref, journal_ref} | candidate_refs, f"Unexpected VM ref changes {sorted(changed)}")
        _require(_refs(host) == host_before, "Supervisor changed host refs before collection")
        _require(not (root / "vm-state").exists(), "VM touched its Handoff state directory")
        _require(not (root / "host-state").exists(), "Host Handoff state exists before collection")
        positions = {(event.kind, event.fields.get("lane_id")): index for index, event in enumerate(events, 1)}
        dependency_order = positions[("lane.integrated", "lane-a")] < positions[("lane.submitted", "lane-d")]
        integrated = [event for event in events if event.kind == "lane.integrated"]
        integrated_order = [event.fields["lane_id"] for event in integrated]
        _require(
            len(integrated) == len(LANES) and set(integrated_order) == set(LANES), "Wave did not integrate all lanes"
        )
        _require(integrated[-1].fields["wave_tip"] == vm_after[wave_ref], "VM wave tip is not the final integration")
        for event in integrated:
            lane = event.fields["lane_id"]
            _require(
                vm_after[f"refs/workbay-lanes/{WAVE}/{lane}/{submitted_jobs[lane]}"] == event.fields["tip"],
                f"VM candidate ref differs from the integrated tip for {lane}",
            )

        collected = _collect(host, vm, root, events)
        state_dir = root / "host-state"
        base = spec["base_sha"]
        _require(_refs(host)["refs/heads/main"] == base, "Collection changed host main")
        landed = _operator(host, state_dir, "land", "--apply")
        main = _git(host, "rev-parse", "refs/heads/main")
        _require(landed["applied"] is True and main == vm_after[wave_ref], "Host landing missed the collected wave tip")
        for event in integrated:
            _git(host, "merge-base", "--is-ancestor", event.fields["tip"], main)
        _require(
            set(_git(host, "diff", "--name-only", base, main).splitlines()) == {f"{lane}.py" for lane in LANES},
            "Host landing did not contain the four disjoint lane changes",
        )
        _require(_git(host, "status", "--porcelain") == "", "Host worktree is dirty after landing")
        host_only = _refs(vm) == vm_after and vm_after["refs/heads/main"] == vm_before["refs/heads/main"]

        payload = {
            "schema": SCHEMA,
            "mode": "vm_resident_wave",
            "wave": WAVE,
            "recorded_at": datetime.now(UTC).isoformat(),
            "platform": {"system": platform.system(), "release": platform.release(), "machine": platform.machine()},
            "lane_count": len(spec["lanes"]),
            "dependency_edges": [
                {"lane": lane, "depends_on": parent}
                for lane, declaration in spec["lanes"].items()
                for parent in declaration["depends_on"]
            ],
            "dependency_order_verified": dependency_order,
            "dependency_event_positions": {
                "lane_a_integrated": positions[("lane.integrated", "lane-a")],
                "lane_d_submitted": positions[("lane.submitted", "lane-d")],
            },
            "supervisor_kill_resume_verified": True,
            "supervisor_recovery": recovery,
            "integration_order": integrated_order,
            "host_only_landing_verified": host_only,
            "host_main_before": base,
            "host_main_after": main,
            "vm_main_before": vm_before["refs/heads/main"],
            "vm_main_after": vm_after["refs/heads/main"],
            "wave_tip": vm_after[wave_ref],
            "journal_tip": vm_after[journal_ref],
            "elapsed_s": round(time.monotonic() - started, 3),
            "overall_verdict": "pass",
            **collected,
        }
    problems = validate_vre04_acceptance(payload)
    _require(not problems, "\n".join(problems))
    Path(output_path).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return payload


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        run_acceptance(args.output)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        print(f"VRE-04 acceptance failed\n{exc}", file=sys.stderr)
        return 1
    print(json.dumps({"ok": True, "output": str(args.output)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
