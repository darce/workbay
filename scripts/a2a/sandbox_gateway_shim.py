#!/usr/bin/python3 -IB
"""Run one sandbox turn through the launcher-mounted Unix gateway.

The launcher pins the route arguments. The bearer authorizes only this HTTP
request, and the launcher attests gate verdicts against gateway evidence.
"""

import argparse
import http.client
import json
import math
import os
import re
import select
import socket
import stat
import sys
import time
from contextlib import closing

_VERSION = "workbay-a2a-sandbox-shim 1.0.0"
_DEFAULT_LIMIT = 1024 * 1024
_MAX_LIMIT = 4 * _DEFAULT_LIMIT
_MAX_SAFE_INT = (1 << 53) - 1
_BEARER = re.compile(r"[A-Za-z0-9_-]{43}")
_JSON_FENCE = re.compile(r"```(?:json)?[ \t]*\r?\n(.*)\r?\n[ \t]*```", re.DOTALL | re.IGNORECASE)


class _Refusal(Exception):
    """A refusal with a fixed diagnostic safe for stderr."""


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        # argparse's default errors quote caller-supplied values.
        self.exit(2, "sandbox gateway shim: invalid command-line arguments\n")


def _arguments():
    parser = _ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--version", action="version", version=_VERSION)
    parser.add_argument("--model", required=True)
    parser.add_argument("--effort", required=True)
    parser.add_argument("--mode", choices=("structured", "gate"), default="structured")
    parser.add_argument("--verdict-path")
    parser.add_argument("--input-field", default="input")
    parser.add_argument("--timeout", type=float, default=55.0)
    parser.add_argument("--max-stdin-bytes", type=int, default=_DEFAULT_LIMIT)
    parser.add_argument("--max-response-bytes", type=int, default=_DEFAULT_LIMIT)
    args = parser.parse_args()
    if not all(value.strip() for value in (args.model, args.effort, args.input_field)):
        parser.error("empty route argument")
    if not (0 < args.timeout <= 300):
        parser.error("invalid timeout")
    if not all(0 < limit <= _MAX_LIMIT for limit in (args.max_stdin_bytes, args.max_response_bytes)):
        parser.error("invalid byte limit")
    if args.mode == "gate" and args.verdict_path is None:
        msg = "gate mode requires --verdict-path"
        raise _Refusal(msg)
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


def _decode(text):
    return json.loads(text, object_pairs_hook=_unique_fields, parse_constant=_finite_number, parse_float=_finite_number)


def _json_object(text):
    value = _decode(text)
    if not isinstance(value, dict):
        raise TypeError
    return value


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def _verdict_index(text):
    if re.fullmatch(r"0|[1-9][0-9]*", text) is None:
        raise ValueError
    index = int(text)
    if not 0 <= index <= _MAX_SAFE_INT:
        raise ValueError
    return index


def _parse_path(text):
    if text.lstrip(" \t\r\n").startswith("["):
        parts = json.loads(
            text,
            object_pairs_hook=_unique_fields,
            parse_int=_verdict_index,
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
        parts.append(_verdict_index(key) if re.fullmatch(r"[+-]?[0-9]+", key) else key)
        parts.extend(_verdict_index(index) for index in re.findall(r"[0-9]+", indexes))
    return parts


def _remaining(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    return remaining


def _read_turn(limit, deadline):
    fd = sys.stdin.fileno()
    raw = bytearray()
    while len(raw) <= limit:
        readable, _, _ = select.select([fd], [], [], _remaining(deadline))
        if not readable:
            raise TimeoutError
        chunk = os.read(fd, min(65536, limit + 1 - len(raw)))
        if not chunk:
            break
        raw.extend(chunk)
    if len(raw) > limit:
        msg = "turn input exceeds the byte limit"
        raise _Refusal(msg)
    turn = _json_object(raw.decode("utf-8"))
    prompt, schema, bearer = (turn.get(key) for key in ("prompt", "schema", "egress_bearer"))
    if not (
        isinstance(prompt, str) and isinstance(schema, dict) and isinstance(bearer, str) and _BEARER.fullmatch(bearer)
    ):
        msg = "invalid turn fields"
        raise _Refusal(msg)
    return prompt, schema, bearer


def _gateway_socket():
    path = os.environ.get("WORKBAY_GATEWAY_SOCKET", "")
    msg = "gateway socket must be an existing canonical absolute Unix socket"
    if not path.startswith("/") or "\0" in path or os.path.normpath(path) != path:
        raise _Refusal(msg)
    try:
        if os.path.realpath(path, strict=True) != path or not stat.S_ISSOCK(os.stat(path).st_mode):
            raise _Refusal(msg)
    except OSError:
        raise _Refusal(msg) from None
    return path


class _DeadlineSocket(socket.socket):
    def __init__(self, deadline):
        super().__init__(socket.AF_UNIX, socket.SOCK_STREAM)
        self.deadline = deadline

    def recv_into(self, buffer, nbytes=0, flags=0):
        # HTTPResponse reads through socket.makefile(). Its buffered reads can
        # wait on many recv calls even while parsing a single header line.
        self.settimeout(_remaining(self.deadline))
        return super().recv_into(buffer, nbytes, flags)


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path, deadline):
        super().__init__("localhost", timeout=_remaining(deadline))
        self.path = path
        self.deadline = deadline

    def connect(self):
        sock = _DeadlineSocket(self.deadline)
        try:
            sock.settimeout(_remaining(self.deadline))
            sock.connect(self.path)
        except OSError:
            sock.close()
            raise
        self.sock = sock

    def send(self, data):
        if self.sock is None:
            self.connect()
        self.sock.settimeout(_remaining(self.deadline))
        super().send(data)


def _read_response(response, limit):
    if int(response.status) != 200:
        msg = "gateway returned a non-200 status"
        raise _Refusal(msg)
    if "Transfer-Encoding" in response.headers:
        msg = "gateway response uses unsupported transfer encoding"
        raise _Refusal(msg)
    lengths = response.headers.get_all("Content-Length", [])
    size = None
    if lengths:
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,16}", lengths[0]):
            msg = "invalid gateway response length"
            raise _Refusal(msg)
        size = int(lengths[0])
        if size > limit:
            msg = "gateway response exceeds the byte limit"
            raise _Refusal(msg)
    body = response.read(limit + 1)
    if len(body) > limit:
        msg = "gateway response exceeds the byte limit"
        raise _Refusal(msg)
    if size is not None and len(body) != size:
        msg = "incomplete gateway response"
        raise _Refusal(msg)
    return body


def _gate_request_id(headers):
    values = headers.get_all("X-WorkBay-Request-Id") or headers.get_all("X-Request-Id", [])
    if len(values) != 1 or not values[0].strip() or any(ord(ch) < 32 for ch in values[0]):
        msg = "gate reply requires one valid request ID"
        raise _Refusal(msg)
    return values[0]


def _call_gateway(path, request, bearer, args, deadline):
    with closing(_UnixHTTPConnection(path, deadline)) as connection:
        connection.putrequest("POST", "/v1/model-call", skip_accept_encoding=True)
        connection.putheader("Content-Length", str(len(request)))
        connection.putheader("Connection", "close")
        connection.putheader("Authorization", f"Bearer {bearer}")
        connection.putheader("Content-Type", "application/json")
        connection.endheaders(request)
        with connection.getresponse() as response:
            body = _read_response(response, args.max_response_bytes)
            request_id = _gate_request_id(response.headers) if args.mode == "gate" else None
    return body, request_id


def _at_path(value, path):
    for part in path:
        if isinstance(part, str) and isinstance(value, dict):
            value = value.get(part)
        elif type(part) is int and isinstance(value, list) and 0 <= part < len(value):
            value = value[part]
        else:
            return None
    return value


def _unambiguous_text(texts):
    if not texts:
        msg = "gateway reply has no model text at the selected path"
        raise _Refusal(msg)
    if len(texts) > 1:
        msg = "gateway reply has ambiguous model text"
        raise _Refusal(msg)
    return next(iter(texts))


def _responses_text(reply):
    output = reply.get("output")
    if not isinstance(output, list) or not output:
        msg = "gateway reply has no model text in Responses output"
        raise _Refusal(msg)
    final_texts = set()
    unphased_texts = set()
    saw_final = False
    for message in output:
        if not isinstance(message, dict) or message.get("type") != "message":
            continue
        if message.get("role", "assistant") != "assistant":
            continue
        phase = message.get("phase")
        if phase == "commentary":
            continue
        if phase not in (None, "final_answer"):
            msg = "gateway reply has an unknown assistant message phase"
            raise _Refusal(msg)
        if message.get("status", "completed") != "completed":
            msg = "gateway assistant message is incomplete or failed"
            raise _Refusal(msg)
        saw_final = saw_final or phase == "final_answer"
        content = message.get("content")
        if not isinstance(content, list):
            continue
        texts = final_texts if phase == "final_answer" else unphased_texts
        for block in content:
            if not isinstance(block, dict):
                continue
            block_type = block.get("type")
            if block_type == "refusal":
                msg = "gateway assistant refused the response"
                raise _Refusal(msg)
            if block_type in (None, "output_text") and isinstance(text := block.get("text"), str):
                texts.add(text)
    candidates = final_texts if saw_final else unphased_texts
    return _unambiguous_text(candidates)


def _anthropic_text(reply):
    if reply.get("stop_reason") in ("max_tokens", "refusal"):
        msg = "gateway reply is incomplete or refused"
        raise _Refusal(msg)
    content = reply.get("content")
    if not isinstance(content, list):
        return None
    return _unambiguous_text(
        {
            text
            for block in content
            if isinstance(block, dict) and block.get("type") == "text" and isinstance(text := block.get("text"), str)
        }
    )


def _automatic_text(reply):
    if (
        reply.get("error") is not None
        or reply.get("incomplete_details") is not None
        or reply.get("status", "completed") != "completed"
    ):
        msg = "gateway reply is incomplete or failed"
        raise _Refusal(msg)
    if "output" in reply:
        return _responses_text(reply)

    choice = _at_path(reply, ("choices", 0))
    if isinstance(choice, dict):
        if choice.get("finish_reason") in ("length", "content_filter"):
            msg = "gateway reply is incomplete or filtered"
            raise _Refusal(msg)
        text = _at_path(choice, ("message", "content"))
        if isinstance(text, str):
            return text
    return _anthropic_text(reply)


def _model_text(reply, path):
    text = _at_path(reply, path) if path is not None else _automatic_text(reply)
    if not isinstance(text, str):
        msg = "gateway reply has no model text at the selected path"
        raise _Refusal(msg)
    return text


def _result(text, request_id):
    if request_id is None:
        fence = _JSON_FENCE.fullmatch(text.strip(" \t\r\n"))
        return _json_object(fence[1] if fence else text)

    # The launcher hashes the UTF-8 form of this exact string.
    text.encode("utf-8")
    result = {"verdict": text, "verdict_request_id": request_id}
    try:
        result["result"] = _json_object(text)
    except (TypeError, ValueError, RecursionError):
        return result
    return result


def _require_no_bearer(bearer, data):
    if bearer in data:
        msg = "refusing to expose the gateway bearer"
        raise _Refusal(msg)


def _write_stdout(output: bytes, deadline: float) -> None:
    fd = sys.stdout.fileno()
    blocking = os.get_blocking(fd)
    view = memoryview(output)
    sent = 0
    try:
        os.set_blocking(fd, False)
        while sent < len(view):
            _, writable, _ = select.select([], [fd], [], _remaining(deadline))
            if not writable:
                raise TimeoutError
            try:
                written = os.write(fd, view[sent:])
            except BlockingIOError:
                continue
            except BrokenPipeError:
                msg = "stdout pipe closed"
                raise _Refusal(msg) from None
            if written == 0:
                msg = "stdout write made no progress"
                raise _Refusal(msg)
            sent += written
        _remaining(deadline)
    finally:
        os.set_blocking(fd, blocking)


def _run(args):
    path = _parse_path(args.verdict_path) if args.verdict_path is not None else None
    deadline = time.monotonic() + args.timeout
    prompt, schema, bearer = _read_turn(args.max_stdin_bytes, deadline)
    schema_json = _canonical(schema).decode("ascii")
    prompt = f"{prompt}\n\nRespond ONLY with a single JSON object matching this schema:\n{schema_json}"
    request = _canonical({"model": args.model, "effort": args.effort, "input": {args.input_field: prompt}})
    credential = bearer.encode("ascii")
    _require_no_bearer(credential, request)
    body, request_id = _call_gateway(_gateway_socket(), request, bearer, args, deadline)
    _require_no_bearer(credential, body)
    text = _model_text(_json_object(body.decode("utf-8")), path)
    output = _canonical(_result(text, request_id))
    _require_no_bearer(credential, output)
    _write_stdout(output, deadline)


def main():
    try:
        _run(_arguments())
    except _Refusal as exc:
        message = str(exc)
    except TimeoutError:
        message = "turn deadline exceeded"
    except (OSError, http.client.HTTPException):
        message = "gateway I/O failed"
    except (TypeError, ValueError, RecursionError):
        message = "invalid JSON or verdict path"
    else:
        return 0
    print(f"sandbox gateway shim: {message}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    sys.exit(main())
