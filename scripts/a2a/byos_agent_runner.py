#!/usr/bin/python3 -IB
"""Bridge one official-binary sandbox turn to a launcher-pinned CLI.

The launcher pins the executable and flags and enforces namespace and cgroup
isolation. This bridge refuses gateway credentials, bounds one request and
reply, and kills the child process group before releasing the leader's PID.
"""

import argparse
import json
import math
import os
import re
import select
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, suppress

sys.dont_write_bytecode = True

_VERSION = "workbay-a2a-byos-runner 1.0.0"
_DIAGNOSTIC_PREFIX = "byos agent runner: "
_DEFAULT_LIMIT = 1024 * 1024
_MAX_LIMIT = 4 * _DEFAULT_LIMIT
_MAX_SAFE_INT = (1 << 53) - 1
_CHUNK_SIZE = 65536
_REAP_TIMEOUT = 1.0
_JSON_FENCE = re.compile(r"```(?:json)?[ \t]*\r?\n(.*)\r?\n[ \t]*```", re.DOTALL | re.IGNORECASE)


class _Refusal(Exception):
    """A refusal with a fixed diagnostic safe for stderr."""


def _diagnostic(message):
    # A full or closed diagnostics pipe cannot keep the runner alive.
    with suppress(OSError, ValueError):
        fd = sys.stderr.fileno()
        blocking = os.get_blocking(fd)
        try:
            os.set_blocking(fd, False)
            os.write(fd, f"{_DIAGNOSTIC_PREFIX}{message}\n".encode("ascii"))
        finally:
            os.set_blocking(fd, blocking)


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        # The default argparse diagnostic quotes caller-supplied values.
        _diagnostic("invalid command-line arguments")
        self.exit(2)


def _arguments():
    parser = _ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--version", action="version", version=_VERSION)
    parser.add_argument("--exec-path", required=True)
    parser.add_argument("--arg", action="append", default=[])
    parser.add_argument("--prompt-mode", choices=("stdin", "arg", "flag", "file"), default="stdin")
    parser.add_argument("--prompt-flag")
    parser.add_argument("--prompt-file-flag")
    parser.add_argument("--prompt-end-of-opts", action="store_true")
    parser.add_argument("--schema-mode", choices=("inline_prompt", "file_flag"), default="inline_prompt")
    parser.add_argument("--schema-flag")
    parser.add_argument(
        "--output-mode", choices=("json_stdout", "last_json_line", "output_file"), default="json_stdout"
    )
    parser.add_argument("--output-file-flag")
    parser.add_argument("--output-json-path", type=_parse_path)
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--max-stdin-bytes", type=int, default=_DEFAULT_LIMIT)
    parser.add_argument("--max-output-bytes", type=int, default=_DEFAULT_LIMIT)
    args = parser.parse_args()
    required_flags = (
        (args.prompt_mode == "flag", args.prompt_flag),
        (args.schema_mode == "file_flag", args.schema_flag),
        (args.output_mode == "output_file", args.output_file_flag),
    )
    if any(required != (flag is not None) for required, flag in required_flags):
        parser.error("invalid flag and mode combination")
    if args.prompt_file_flag is not None and args.prompt_mode != "file":
        parser.error("invalid prompt file flag")
    if args.prompt_end_of_opts and args.prompt_mode != "arg":
        parser.error("invalid end of options marker")
    flags = (args.prompt_flag, args.prompt_file_flag, args.schema_flag, args.output_file_flag)
    if any(not flag or "\0" in flag for flag in flags if flag is not None) or any("\0" in arg for arg in args.arg):
        parser.error("invalid argument token")
    if not (0 < args.timeout <= 3600) or not all(
        0 < limit <= _MAX_LIMIT for limit in (args.max_stdin_bytes, args.max_output_bytes)
    ):
        parser.error("invalid timeout or byte limit")
    return args


def _unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def _finite_number(text):
    number = float(text)
    if not math.isfinite(number):
        raise ValueError
    return number


def _json_object(text, *, allow_fence=False):
    if allow_fence:
        fence = _JSON_FENCE.fullmatch(text.strip(" \t\r\n"))
        if fence:
            text = fence[1]
    value = json.loads(
        text, object_pairs_hook=_unique_fields, parse_constant=_finite_number, parse_float=_finite_number
    )
    if not isinstance(value, dict):
        raise TypeError
    return value


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def _path_index(text):
    if re.fullmatch(r"0|[1-9][0-9]*", text) is None:
        raise ValueError
    index = int(text)
    if not 0 <= index <= _MAX_SAFE_INT:
        raise ValueError
    return index


def _parse_path(text):
    # Match the sandbox gateway shim's path grammar and safe integer range.
    if text.lstrip(" \t\r\n").startswith("["):
        parts = json.loads(
            text,
            object_pairs_hook=_unique_fields,
            parse_int=_path_index,
            parse_constant=_finite_number,
            parse_float=_finite_number,
        )
        if (
            not isinstance(parts, list)
            or not parts
            or not all(
                (isinstance(part, str) and part != "") or (type(part) is int and 0 <= part <= _MAX_SAFE_INT)
                for part in parts
            )
        ):
            raise ValueError
        return parts

    parts = []
    for segment in text.split("."):
        match = re.fullmatch(r"([^\[\]\s]+)((?:\[[0-9]+\])*)", segment)
        if match is None:
            raise ValueError
        key, indexes = match.groups()
        parts.append(_path_index(key) if re.fullmatch(r"[+-]?[0-9]+", key) else key)
        parts.extend(_path_index(index) for index in re.findall(r"[0-9]+", indexes))
    return parts


def _result(text, path, *, allow_fence=False):
    value = _json_object(text, allow_fence=allow_fence and path is None)
    if path is not None:
        for part in path:
            if isinstance(part, str) and isinstance(value, dict):
                value = value.get(part)
            elif type(part) is int and isinstance(value, list) and part < len(value):
                value = value[part]
            else:
                raise ValueError
        if isinstance(value, str):
            return _json_object(value, allow_fence=True)
        if not isinstance(value, dict):
            raise ValueError
    return value


def _remaining(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    return remaining


def _read_ready(fd, room):
    try:
        return os.read(fd, min(_CHUNK_SIZE, room))
    except BlockingIOError:
        return None


def _write_ready(fd, data):
    try:
        written = os.write(fd, data[:_CHUNK_SIZE])
    except BlockingIOError:
        return 0
    if not written:
        raise OSError
    return written


def _read_limited(fd, limit, deadline, oversized_message):
    raw = bytearray()
    while len(raw) <= limit:
        readable, _, _ = select.select([fd], [], [], _remaining(deadline))
        if not readable:
            raise TimeoutError
        chunk = _read_ready(fd, limit + 1 - len(raw))
        if chunk == b"":
            return raw
        if chunk is not None:
            raw.extend(chunk)
    raise _Refusal(oversized_message)


def _write_all(fd, data, deadline):
    pending = memoryview(data)
    while pending:
        _, writable, _ = select.select([], [fd], [], _remaining(deadline))
        if not writable:
            raise TimeoutError
        pending = pending[_write_ready(fd, pending) :]
    _remaining(deadline)


def _read_turn(limit, deadline):
    fd = sys.stdin.fileno()
    blocking = os.get_blocking(fd)
    try:
        os.set_blocking(fd, False)
        raw = _read_limited(fd, limit, deadline, "turn input exceeds the byte limit")
    finally:
        os.set_blocking(fd, blocking)
    turn = _json_object(raw.decode("utf-8"))
    if turn.get("egress_bearer") is not None:
        msg = "gateway bearer forbidden in official_binary mode"
        raise _Refusal(msg)
    prompt, schema = turn.get("prompt"), turn.get("schema")
    if (
        turn.keys() - {"prompt", "schema", "egress_bearer"}
        or not isinstance(prompt, str)
        or not isinstance(schema, dict)
    ):
        msg = "invalid turn fields"
        raise _Refusal(msg)
    return prompt, _canonical(schema)


def _require_executable(path):
    msg = "pinned executable is unavailable or noncanonical"
    if not path.startswith("/") or "\0" in path or os.path.normpath(path) != path:
        raise _Refusal(msg)
    try:
        if (
            os.path.realpath(path, strict=True) != path
            or not stat.S_ISREG(os.stat(path, follow_symlinks=False).st_mode)
            or not os.access(path, os.X_OK)
        ):
            raise _Refusal(msg)
    except OSError:
        raise _Refusal(msg) from None


def _prepare_file(directory_fd, name, content, deadline):
    _remaining(deadline)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(name, flags, 0o600, dir_fd=directory_fd)
    try:
        _write_all(fd, content, deadline)
    finally:
        os.close(fd)


def _prepare_child(args, prompt, schema, workspace, directory_fd, deadline):
    argv = [args.exec_path, *args.arg]
    if args.schema_mode == "file_flag":
        _prepare_file(directory_fd, "schema.json", schema, deadline)
        argv.extend((args.schema_flag, os.path.join(workspace, "schema.json")))
    else:
        prompt = f"{prompt}\n\nRespond ONLY with a single JSON object matching this schema:\n{schema.decode('ascii')}"
    if args.output_mode == "output_file":
        _prepare_file(directory_fd, "output.json", b"", deadline)
        argv.extend((args.output_file_flag, os.path.join(workspace, "output.json")))

    rendered = prompt.encode("utf-8")
    if args.prompt_mode == "stdin":
        return argv, rendered
    if args.prompt_mode == "arg":
        if args.prompt_end_of_opts:
            argv.append("--")
        argv.append(rendered)
    elif args.prompt_mode == "flag":
        argv.extend((args.prompt_flag, rendered))
    else:
        _prepare_file(directory_fd, "prompt.txt", rendered, deadline)
        if args.prompt_file_flag is not None:
            argv.append(args.prompt_file_flag)
        argv.append(os.path.join(workspace, "prompt.txt"))
    return argv, None


def _exchange(process, stdin, limit, deadline):
    output = bytearray()
    read_fds = [process.stdout.fileno()]
    os.set_blocking(read_fds[0], False)
    pending = memoryview(stdin if stdin is not None else b"")
    write_fds = []
    if process.stdin is not None:
        if pending:
            write_fds.append(process.stdin.fileno())
            os.set_blocking(write_fds[0], False)
        else:
            process.stdin.close()

    while read_fds or write_fds:
        readable, writable, _ = select.select(read_fds, write_fds, [], _remaining(deadline))
        if not readable and not writable:
            raise TimeoutError
        if readable:
            chunk = _read_ready(readable[0], limit + 1 - len(output))
            if chunk == b"":
                read_fds.clear()
            elif chunk is not None:
                output.extend(chunk)
                if len(output) > limit:
                    msg = "child output exceeds the byte limit"
                    raise _Refusal(msg)
        if writable:
            pending = pending[_write_ready(writable[0], pending) :]
            if not pending:
                process.stdin.close()
                write_fds.clear()
    return output


def _require_successful_exit(pid, deadline):
    # Keep the leader unreaped so its process group cannot be recycled before killpg.
    while True:
        remaining = _remaining(deadline)
        status = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
        if status is not None:
            break
        time.sleep(min(0.01, remaining))
    if status.si_code != os.CLD_EXITED or status.si_status != 0:
        msg = "child exited unsuccessfully"
        raise _Refusal(msg)


def _run_child(argv, stdin, limit, deadline):
    _remaining(deadline)
    # The executable and static argument vector are launcher pins.
    process = subprocess.Popen(  # noqa: S603
        argv,
        stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        start_new_session=True,
        bufsize=0,
    )
    try:
        output = _exchange(process, stdin, limit, deadline)
        _require_successful_exit(process.pid, deadline)
    finally:
        try:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
        finally:
            try:
                # Reaping needs a short, separate bound even after the turn expires.
                process.wait(timeout=_REAP_TIMEOUT)
            finally:
                process.stdout.close()
                if process.stdin is not None:
                    process.stdin.close()
    return output


def _read_output_file(directory_fd, limit, deadline):
    _remaining(deadline)
    fd = os.open("output.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            msg = "child output file is not regular"
            raise _Refusal(msg)
        return _read_limited(fd, limit, deadline, "child output exceeds the byte limit")
    finally:
        os.close(fd)


def _last_json_line(raw, path, deadline):
    end = len(raw)
    while end > 0:
        _remaining(deadline)
        start = raw.rfind(b"\n", 0, end)
        line = raw[start + 1 : end]
        if line.strip():
            with suppress(TypeError, ValueError, RecursionError):
                return _result(line.decode("utf-8"), path)
        end = start
    msg = "child stdout has no matching JSON object line"
    raise _Refusal(msg)


def _write_stdout(output, deadline):
    fd = sys.stdout.fileno()
    blocking = os.get_blocking(fd)
    try:
        os.set_blocking(fd, False)
        _write_all(fd, output, deadline)
    finally:
        os.set_blocking(fd, blocking)


def _run(args):
    deadline = time.monotonic() + args.timeout
    _require_executable(args.exec_path)
    prompt, schema = _read_turn(args.max_stdin_bytes, deadline)
    limit = args.max_output_bytes
    with ExitStack() as cleanup:
        workspace = directory_fd = None
        if args.prompt_mode == "file" or args.schema_mode == "file_flag" or args.output_mode == "output_file":
            _remaining(deadline)
            workspace = tempfile.mkdtemp(prefix="workbay-byos-", dir=os.environ.get("TMPDIR") or None)

            @cleanup.push
            def remove_workspace(exc_type, _exc, _traceback):
                try:
                    try:
                        if directory_fd is not None:
                            os.close(directory_fd)
                    finally:
                        shutil.rmtree(workspace)
                except OSError:
                    # Preserve any failure already raised by the turn.
                    if exc_type is None:
                        msg = "workspace cleanup failed"
                        raise _Refusal(msg) from None

            directory_fd = os.open(workspace, os.O_DIRECTORY | os.O_NOFOLLOW)
        argv, stdin = _prepare_child(args, prompt, schema, workspace, directory_fd, deadline)
        raw = _run_child(argv, stdin, limit, deadline)
        if args.output_mode == "output_file":
            raw = _read_output_file(directory_fd, limit, deadline)
        if args.output_mode == "last_json_line":
            result = _last_json_line(raw, args.output_json_path, deadline)
        else:
            result = _result(raw.decode("utf-8"), args.output_json_path, allow_fence=args.output_mode == "json_stdout")
        output = _canonical(result)
        if len(output) > limit:
            msg = "canonical result exceeds the byte limit"
            raise _Refusal(msg)
    _write_stdout(output, deadline)


def main():
    try:
        _run(_arguments())
    except _Refusal as exc:
        message = str(exc)
    except (TimeoutError, subprocess.TimeoutExpired):
        message = "turn deadline exceeded"
    except (OSError, subprocess.SubprocessError):
        message = "runner I/O failed"
    except (TypeError, ValueError, RecursionError):
        message = "invalid JSON, path, or argument encoding"
    except KeyboardInterrupt:
        message = "runner interrupted"
    except Exception:  # noqa: BLE001 - The CLI boundary only emits fixed diagnostics.
        message = "runner failed"
    else:
        return 0
    _diagnostic(message)
    return 1


if __name__ == "__main__":
    sys.exit(main())
