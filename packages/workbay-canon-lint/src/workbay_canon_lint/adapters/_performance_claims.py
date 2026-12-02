"""Recognize high-signal comparisons about runtime, memory, and serving cost."""

import re

METRIC = (
    r"(?:"
    r"(?:p\d{2,3}(?:\.\d+)?\s+)?(?:"
    r"latency|response[- ]times?|wall[- ](?:clock|time)(?:\s+time)?|"
    r"run[- ]?times?|throughput|memory(?:\s+(?:usage|footprint))?|RSS|RAM|heap|"
    r"CPU(?:\s+(?:time|usage))?|GPU(?:\s+(?:time|usage))?|"
    r"costs?(?:\s+per\s+accepted\s+output)?))"
)
NUMBER = r"(?:\d+(?:,\d{3})*(?:\.\d+)?|\.\d+)"
_MODIFIER = r"(?:(?:the|peak|median|mean|average)\s+){0,2}"
PERF_DELTA = (
    rf"(?:\b{NUMBER}\s*(?:%|x|\u00d7)\s*(?:(?:as\s+)?(?:fast|faster|slower)|speed[- ]?ups?|"
    rf"(?:less|more|lower|higher|better)\s+{_MODIFIER}{METRIC})\b|"
    rf"\b{NUMBER}\s*(?:ns|us|\u00b5s|ms|s|milliseconds?|seconds?|minutes?)\s+(?:faster|slower)\b|"
    rf"\b(?:cuts?|reduces?|lowers?|decreases?|drops?|improves?|increases?|boosts?|shrinks?)\s+"
    rf"{_MODIFIER}{METRIC}\s+(?:by\b|(?:from|to)\s+[$\u20ac\u00a3]?{NUMBER})|"
    rf"\b{METRIC}\s+(?:falls?|drops?|rises?|improves?|decreases?|increases?)\s+(?:by\b|(?:from|to)\s+{NUMBER}))"
)

_MEASUREMENT = re.compile(
    rf"^[~\u2248]?\s*[$\u20ac\u00a3]?\s*[+-]?{NUMBER}(?=$|[\s%]|(?:ns|us|\u00b5s|ms|s|[kmgt]i?b|rps|tps)\b)",
    re.IGNORECASE,
)


def starts_with_measurement(text: str) -> bool:
    return bool(_MEASUREMENT.match(text.strip().strip("*_\x60")))
