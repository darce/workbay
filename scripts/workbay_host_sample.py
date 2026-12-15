#!/usr/bin/env python3
"""Opt-in, read-only macOS host pressure sampler. Emits one JSON object per sample."""

import argparse
import datetime as _datetime
import json
import re
import subprocess
import sys
import time

COMMAND_TIMEOUT = 4
MAX_SAMPLES = 120
MAX_INTERVAL = 3600
MAX_PROCESSES = 20


def _command(argv):
    try:
        result = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=COMMAND_TIMEOUT,
            check=False,
            env={"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LANG": "C"},
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return result.stdout if result.returncode == 0 else None


def _number(text):
    return int(text.replace(",", ""))


def parse_vm_stat(text):
    found = {}
    size = re.search(r"page size of (\d+) bytes", text)
    if size:
        found["page_size_bytes"] = int(size.group(1))
    for label, key in (
        ("Pages free", "pages_free"),
        ("Pageins", "pages_paged_in"),
        ("Pageouts", "pages_paged_out"),
        ("Pages occupied by compressor", "pages_compressed"),
        ("Swapins", "swapins"),
        ("Swapouts", "swapouts"),
        ("Compressions", "compressions"),
        ("Decompressions", "decompressions"),
    ):
        match = re.search(r"^\s*" + re.escape(label) + r":\s*([\d,]+)", text, re.M)
        if match:
            found[key] = _number(match.group(1))
    return found


def parse_swap(text):
    result = {}
    for label, key in (("total", "total_bytes"), ("used", "used_bytes"), ("free", "free_bytes")):
        match = re.search(r"\b" + label + r"\s*=\s*([\d.]+)([KMGTP])", text, re.I)
        if match:
            result[key] = int(float(match.group(1)) * (1024 ** ("KMGTP".index(match.group(2).upper()) + 1)))
    return result


def parse_processes(text, limit=MAX_PROCESSES):
    processes = []
    for line in text.splitlines():
        fields = line.rsplit(None, 2)
        if len(fields) != 3:
            continue
        name = fields[0].strip()
        try:
            rss_kb, cpu = int(fields[1]), float(fields[2])
        except ValueError:
            continue
        if name:
            processes.append({"name": name, "rss_bytes": rss_kb * 1024, "cpu_percent": cpu})
    return sorted(processes, key=lambda row: row["rss_bytes"], reverse=True)[:limit]


def _metric(argv, parser):
    text = _command(argv)
    if text is None:
        return None, "command_failed"
    try:
        value = parser(text)
    except (ValueError, IndexError, TypeError, AttributeError, OverflowError):
        value = None
    return (value, None) if value else (None, "parse_failed")


def take_snapshot(started=None, now=None):
    started = time.monotonic() if started is None else started
    now = time.monotonic() if now is None else now
    stamp = _datetime.datetime.now(_datetime.timezone.utc).isoformat(timespec="seconds")
    record = {"timestamp": stamp, "elapsed_seconds": round(max(0, now - started), 3), "errors": {}}

    metrics = [
        (
            "load",
            ["/usr/sbin/sysctl", "-n", "vm.loadavg"],
            lambda s: [float(v) for v in re.findall(r"\d+(?:\.\d+)?", s)[:3]],
        ),
        ("swap", ["/usr/sbin/sysctl", "vm.swapusage"], parse_swap),
        ("vm", ["/usr/bin/vm_stat"], parse_vm_stat),
        (
            "disk",
            ["/bin/df", "-k", "/private/var/vm"],
            lambda s: {"free_bytes": int(s.splitlines()[-1].split()[3]) * 1024},
        ),
        ("processes", ["/bin/ps", "-A", "-o", "ucomm=", "-o", "rss=", "-o", "%cpu="], parse_processes),
        (
            "boot_epoch",
            ["/usr/sbin/sysctl", "-n", "kern.boottime"],
            lambda s: int(re.search(r"sec\s*=\s*(\d+)", s).group(1)),
        ),
    ]
    for name, argv, parser in metrics:
        value, error = _metric(argv, parser)
        if error:
            record["errors"][name] = error
        else:
            record[name] = value
    if "boot_epoch" in record:
        record["uptime_seconds"] = max(0, int(time.time() - record.pop("boot_epoch")))
    if not record["errors"]:
        del record["errors"]
    return record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=30)
    parser.add_argument("--interval", type=int, default=60)
    args = parser.parse_args(argv)
    if not 1 <= args.samples <= MAX_SAMPLES or not 1 <= args.interval <= MAX_INTERVAL:
        parser.error(f"--samples must be 1..{MAX_SAMPLES} and --interval must be 1..{MAX_INTERVAL}")
    started = time.monotonic()
    for index in range(args.samples):
        print(json.dumps(take_snapshot(started=started), separators=(",", ":")), flush=True)
        if index + 1 < args.samples:
            time.sleep(args.interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
