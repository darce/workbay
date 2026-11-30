"""CLI entry for ``make retrieval-eval`` (implementation note S2).

Offline batch runner. The ``snapshot`` fixture evaluates an out-of-tree
handoff.db and prints the inherited implementation note S3 verdict (finding 7681).

``--ci-gate`` runs the frozen synthetic split and writes Markdown and JSON.
Exit 0 means the quality bounds passed, 1 means regression, and 2 means an
invalid baseline, invalid metrics, or a run that could not complete. Latency
is measured and validated, with no wall-clock cutoff in CI. ``--baseline``
accepts a prior CI JSON report as an additional quality reference.

``--gate MIN_RECALL`` turns the run into a fail-closed process gate (EVALGATE-H-02):

* evaluated and semantic mean_recall_at_10 >= bound -> exit 0
* evaluated and below the bound -> non-zero
* could not evaluate (missing snapshot, provider, or ground truth) -> non-zero,
  with a message naming the missing prerequisite. Never degrades to smoke.

Smoke + ``--gate`` still asserts a real recall bound over the synthetic corpus
and states plainly that it certifies machinery, not retrieval quality.

Usage (via Make)::

    make retrieval-eval
    make retrieval-eval-ci
    make retrieval-eval RETRIEVAL_EVAL_FIXTURE=snapshot

Environment:

    WORKBAY_RETRIEVAL_EVAL_SNAPSHOT  — out-of-tree handoff.db path for
                                       ``--fixture snapshot`` (never committed)
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from itertools import combinations
from math import inf
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from workbay_handoff_mcp.embeddings.eval_retrieval import RetrievalEvalReport


# Frozen identity and quality from the synthetic split. Recall and MRR are
# floors. No-answer false-positive rates are ceilings. Bump the split and
# review the bounds together when changing the CI queries or labels.
_CI_IDENTITY = {
    "schema": "workbay/retrieval-eval@1",
    "mode": "synthetic_smoke",
    "index_mode": "exact_cosine",
    "top_k": 10,
    "split_sha256": "1fcb61805e60cd13185c04c91f884f15c38caac8238031045e2c91a321d92850",
    "answerable_queries": 3,
    "no_answer_queries": 3,
}
_NO_ANSWER_FPR = "no_answer_false_positive_rate"
_REPORT_PATH_COLLISION = "the Markdown output, JSON output and baseline must use distinct paths"
_CI_THRESHOLDS = {
    "recency": {
        "mean_recall_at_5": 2 / 3,
        "mean_recall_at_10": 1.0,
        "mean_mrr": 0.20555555555555557,
        _NO_ANSWER_FPR: 2 / 3,
    },
    "lexical": {
        "mean_recall_at_5": 1.0,
        "mean_recall_at_10": 1.0,
        "mean_mrr": 1.0,
        _NO_ANSWER_FPR: 0.0,
    },
    "semantic": {
        "mean_recall_at_5": 1.0,
        "mean_recall_at_10": 1.0,
        "mean_mrr": 1.0,
        _NO_ANSWER_FPR: 1 / 3,
    },
    "hybrid_rrf": {
        "mean_recall_at_5": 1.0,
        "mean_recall_at_10": 1.0,
        "mean_mrr": 1.0,
        _NO_ANSWER_FPR: 1 / 3,
    },
}


def _ensure_src_importable() -> None:
    """Allow file-path invocation without a PYTHONPATH prefix on the command."""
    src_dir = str(Path(__file__).resolve().parents[2])
    if src_dir not in sys.path:
        sys.path.insert(0, src_dir)


def _load_operator_ground_truth_cases() -> Any:
    """Keep the source checkout's legacy S1 fixture available."""
    tests_dir = str(Path(__file__).resolve().parents[3] / "tests")
    if tests_dir not in sys.path:
        sys.path.insert(0, tests_dir)
    from retrieval_eval_ground_truth import load_ground_truth_cases  # noqa: PLC0415

    return load_ground_truth_cases()


def _load_judgments(path: Path) -> list[dict[str, Any]]:
    from workbay_handoff_mcp.embeddings.eval_retrieval import INTERSECTION_RECORD_TYPES  # noqa: PLC0415

    cases = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(cases, list) or not cases:
        raise ValueError("judgments must be a non-empty JSON array of query cases")
    seen = set()
    for index, case in enumerate(cases, start=1):
        if not isinstance(case, dict) or any(
            not isinstance(case.get(field), str) or not case[field].strip()
            for field in ("query_id", "query", "task_ref")
        ):
            raise ValueError(f"judgment {index} requires a query_id, query and task_ref")
        query_id = case["query_id"]
        if query_id in seen:
            raise ValueError(f"duplicate judgment query_id: {query_id}")
        seen.add(query_id)
        relevant = case.get("relevant")
        if not isinstance(relevant, list) or any(
            not isinstance(ref, list) or len(ref) != 2 or ref[0] not in INTERSECTION_RECORD_TYPES
            or not (type(ref[1]) is int or isinstance(ref[1], str) and ref[1].strip())
            for ref in relevant
        ):
            raise ValueError(f"judgment {query_id} requires a relevant array of [record_type, record_id] pairs")
    return cases


def _apply_recall_gate(report: Any, *, min_recall: float, fixture: str) -> int:
    """Exit 0 iff semantic mean_recall_at_10 meets ``min_recall``; else non-zero."""
    if fixture == "smoke":
        print(
            "gate: smoke fixture certifies machinery, not retrieval quality",
            file=sys.stderr,
        )
    semantic = report.pooled.get("semantic") if report.pooled else None
    if semantic is None:
        print(
            "error: cannot evaluate: semantic arm metrics missing from report",
            file=sys.stderr,
        )
        return 2
    recall = float(semantic.mean_recall_at_10)
    print(f"gate: semantic mean_recall_at_10={recall:.4f} min={min_recall}")
    if recall < min_recall:
        print(
            f"error: semantic mean_recall_at_10={recall:.4f} is below gate {min_recall}",
            file=sys.stderr,
        )
        return 1
    return 0


def _validate_metric(value: Any, label: str, *, maximum: float = 1.0) -> None:
    if type(value) not in (int, float) or not (0 <= value <= maximum and value < inf):
        raise ValueError(f"{label} must be a finite number in range [0, {maximum}]")


def _read_ci_metrics(document: Any, *, label: str) -> dict[str, dict[str, Any]]:
    from workbay_handoff_mcp.embeddings.eval_retrieval import QueryEvalResult, RetrievalEvalReport  # noqa: PLC0415

    if not isinstance(document, dict):
        raise ValueError(f"{label} must be a JSON object")
    for key, expected in _CI_IDENTITY.items():
        actual = document.get(key)
        if type(actual) is not type(expected) or actual != expected:
            message = f"{label} {key} is {actual!r} (expected {expected!r})"
            if key == "index_mode":
                message += ". ANN adoption requires an approximate-index recall evaluation [IDX-01]"
            raise ValueError(message)
    pooled = document.get("pooled")
    if not isinstance(pooled, dict) or pooled.keys() != _CI_THRESHOLDS.keys():
        raise ValueError(f"{label} must contain pooled metrics for all four CI arms")
    for arm, thresholds in _CI_THRESHOLDS.items():
        row = pooled[arm]
        if not isinstance(row, dict):
            raise ValueError(f"{label} {arm} metrics must be an object")
        for metric in thresholds:
            _validate_metric(row.get(metric), f"{label} {arm}.{metric}")
        _validate_metric(row.get("p95_latency_ms"), f"{label} {arm}.p95_latency_ms", maximum=inf)
        if row["mean_recall_at_5"] > row["mean_recall_at_10"]:
            raise ValueError(f"{label} {arm} Recall@5 exceeds Recall@10")

    cases = document.get("cases")
    expected_count = document["answerable_queries"] + document["no_answer_queries"]
    if not isinstance(cases, list) or len(cases) != expected_count:
        raise ValueError(f"{label} must contain {expected_count} query cases")
    split_cases: list[QueryEvalResult] = []
    for case in cases:
        if not isinstance(case, dict) or not isinstance(case.get("query_id"), str):
            raise ValueError(f"{label} query cases must be objects with a query_id")
        case_label = f"{label} {case['query_id']}"
        query = case.get("query")
        task_ref = case.get("task_ref")
        relevant = case.get("relevant")
        if not isinstance(query, str) or not isinstance(task_ref, str) or not isinstance(relevant, list):
            raise ValueError(f"{case_label} must contain a query, task_ref and relevance labels")
        if not all(
            isinstance(ref, (list, tuple)) and len(ref) == 2 and all(isinstance(value, str) for value in ref)
            for ref in relevant
        ):
            raise ValueError(f"{case_label} relevance labels must be pairs of strings")
        split_cases.append(
            QueryEvalResult(
                query_id=case["query_id"],
                query=query,
                task_ref=task_ref,
                relevant=tuple((kind, record_id) for kind, record_id in relevant),
                arms={},
                gate_semantic_vs_lexical={},
                gate_hybrid_vs_lexical={},
            )
        )
        arms = case.get("arms")
        if not isinstance(arms, dict) or arms.keys() != _CI_THRESHOLDS.keys():
            raise ValueError(f"{case_label} must contain all four CI arms")
        for arm, row in arms.items():
            arm_label = f"{case_label} {arm}"
            if not isinstance(row, dict):
                raise ValueError(f"{arm_label} metrics must be an object")
            for metric in ("recall_at_5", "recall_at_10", "mrr"):
                _validate_metric(row.get(metric), f"{arm_label}.{metric}")
            _validate_metric(row.get("latency_ms"), f"{arm_label}.latency_ms", maximum=inf)
            if row["recall_at_5"] > row["recall_at_10"]:
                raise ValueError(f"{arm_label} Recall@5 exceeds Recall@10")
    # The baseline and the active report must both match the pinned digest above.
    if RetrievalEvalReport(cases=split_cases).split_sha256 != document["split_sha256"]:
        raise ValueError(f"{label} split_sha256 does not match its query cases")
    return pooled


def _run_ci_gate(out_path: Path, json_path: Path, baseline_path: Path | None) -> int:
    try:
        from workbay_handoff_mcp.embeddings.eval_retrieval import render_retrieval_eval_markdown  # noqa: PLC0415

        baseline = (
            _read_ci_metrics(json.loads(baseline_path.read_text(encoding="utf-8")), label="baseline")
            if baseline_path is not None
            else None
        )
        report = _run_smoke_eval(top_k=10, ci_gate=True)
        payload = report.as_dict()
        actual = _read_ci_metrics(payload, label="report")

        failures: list[dict[str, Any]] = []
        effective_thresholds: dict[str, dict[str, float]] = {}
        for arm, thresholds in _CI_THRESHOLDS.items():
            effective_thresholds[arm] = {}
            for metric, pinned in thresholds.items():
                ceiling = metric == _NO_ANSWER_FPR
                bound = min if ceiling else max
                threshold = bound(pinned, baseline[arm][metric]) if baseline is not None else pinned
                effective_thresholds[arm][metric] = threshold
                observed = actual[arm][metric]
                if bound(observed, threshold) != observed:
                    failures.append(
                        {
                            "arm": arm,
                            "metric": metric,
                            "observed": observed,
                            "required": "<=" if ceiling else ">=",
                            "threshold": threshold,
                        }
                    )
        status = "regression" if failures else "pass"
        payload["ci_gate"] = {"status": status, "thresholds": effective_thresholds, "failures": failures}
        markdown = render_retrieval_eval_markdown(report)
        markdown += (
            f"\n## CI gate\n\n**{status}**\n\nThe gate compares recall, MRR and the no-answer false-positive rate.\n"
        )
        diagnostics = [
            f"{failure['arm']}.{failure['metric']} = {failure['observed']:.9g} "
            f"(required {failure['required']} {failure['threshold']:.9g})"
            for failure in failures
        ]
        if diagnostics:
            markdown += "\n" + "\n".join(f"- {line}" for line in diagnostics) + "\n"
        _write_reports(out_path, json_path, markdown, payload, baseline_path=baseline_path)
    except (ArithmeticError, ImportError, KeyError, OSError, TypeError, ValueError, sqlite3.Error) as exc:
        print(f"error: CI gate could not evaluate: {exc}", file=sys.stderr)
        return 2
    for line in diagnostics:
        print(f"regression: {line}", file=sys.stderr)
    print(f"CI gate: {status} (synthetic_smoke, regression checks only)")
    return 1 if failures else 0


def _same_existing_file(out: Path, ref: Path) -> bool:
    return out.exists() and ref.exists() and out.samefile(ref)


def _write_reports(
    out_path: Path,
    json_path: Path | None,
    markdown: str,
    payload: dict[str, Any] | None,
    *,
    baseline_path: Path | None = None,
) -> None:
    reports = [(out_path, markdown)]
    if json_path is not None:
        json_text = json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n"
        reports.append((json_path, json_text))
    for path, content in reports:
        path.parent.mkdir(parents=True, exist_ok=True)
        if baseline_path is not None and _same_existing_file(path, baseline_path):
            raise ValueError(_REPORT_PATH_COLLISION)
        path.write_text(content, encoding="utf-8")
        print(f"wrote {path}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="implementation note retrieval-eval harness (S0+S2)")
    parser.add_argument(
        "--fixture",
        default="smoke",
        choices=("smoke", "snapshot"),
        help=(
            "Fixture set to evaluate. 'smoke' is synthetic/non-authoritative; "
            "'snapshot' evaluates WORKBAY_RETRIEVAL_EVAL_SNAPSHOT with operator ground truth."
        ),
    )
    parser.add_argument(
        "--out",
        help="Markdown report path (default: tmp/retrieval-eval-report.md or tmp/retrieval-eval-ci-report.md)",
    )
    parser.add_argument(
        "--json-out",
        default="",
        help="JSON report path (CI defaults to the Markdown path with a .json suffix)",
    )
    parser.add_argument(
        "--top-k",
        type=int,
        default=10,
        help="Ranking depth for arm selection (default 10)",
    )
    gates = parser.add_mutually_exclusive_group()
    gates.add_argument(
        "--gate",
        type=float,
        default=None,
        metavar="MIN_RECALL",
        help=(
            "Fail closed: exit non-zero if semantic mean_recall_at_10 is below this "
            "bound, or if the run cannot evaluate. Does not fall back to smoke."
        ),
    )
    gates.add_argument("--ci-gate", action="store_true", help="Run the offline synthetic CI regression gate")
    parser.add_argument(
        "--baseline", type=Path, help="Prior CI JSON report to compare in addition to the pinned bounds"
    )
    parser.add_argument(
        "--taxonomy-expansion",
        action="store_true",
        help="Compare approved taxonomy expansion with the unexpanded lexical arm on an operator snapshot.",
    )
    parser.add_argument(
        "--judgments", type=Path, metavar="PATH.json",
        help="Operator judgments for a snapshot, as a JSON array of query cases.",
    )
    args = parser.parse_args(argv)
    if args.taxonomy_expansion and args.fixture != "snapshot":
        parser.error("--taxonomy-expansion requires --fixture snapshot")
    if args.judgments is not None and args.fixture != "snapshot":
        parser.error("--judgments requires --fixture snapshot")

    out_path = Path(args.out or ("tmp/retrieval-eval-ci-report.md" if args.ci_gate else "tmp/retrieval-eval-report.md"))
    json_path = Path(args.json_out) if args.json_out else None
    if args.ci_gate:
        if args.fixture != "smoke" or args.top_k != 10:
            parser.error("--ci-gate requires --fixture smoke and --top-k 10")
        if args.out is not None and os.path.basename(args.out) in ("", ".", ".."):
            parser.error("--out must name a file")
        json_path = json_path or out_path.with_suffix(".json")
        paths = [out_path, json_path]
        if args.baseline is not None:
            paths.append(args.baseline)
        try:
            normalized_paths = [Path(os.path.normpath(path)).resolve(strict=False) for path in paths]
            # Resolving the original path preserves symlink traversal before '..'.
            resolved_paths = [path.resolve(strict=False) for path in paths]
            for candidates in (normalized_paths, resolved_paths):
                if candidates[0].is_dir():
                    parser.error("--out must name a file")
                for first, second in combinations(candidates, 2):
                    if first == second or _same_existing_file(first, second):
                        parser.error(_REPORT_PATH_COLLISION)
        except (OSError, RuntimeError) as exc:
            parser.error(f"cannot check report paths: {exc}")
        _ensure_src_importable()
        return _run_ci_gate(out_path, json_path, args.baseline)
    if args.baseline is not None:
        parser.error("--baseline requires --ci-gate")

    # Snapshot cannot-evaluate must name the missing env var even when the
    # embeddings extra is absent — check before importing eval_retrieval.
    snapshot_path = None
    if args.fixture == "snapshot":
        snapshot_path = os.environ.get("WORKBAY_RETRIEVAL_EVAL_SNAPSHOT")
        if not snapshot_path:
            print(
                "error: WORKBAY_RETRIEVAL_EVAL_SNAPSHOT is unset or empty; "
                "required for --fixture snapshot (path to out-of-tree handoff.db)",
                file=sys.stderr,
            )
            return 2

    _ensure_src_importable()

    # Lazy imports so `--help` works without embedding extras.
    from workbay_handoff_mcp.embeddings.eval_retrieval import (  # noqa: PLC0415
        render_retrieval_eval_markdown,
        run_snapshot_eval,
    )

    if args.fixture == "smoke":
        report = _run_smoke_eval(top_k=args.top_k)
    elif args.fixture == "snapshot":
        from workbay_handoff_mcp.embeddings.store import _resolve_provider  # noqa: PLC0415

        try:
            cases = _load_judgments(args.judgments) if args.judgments is not None else _load_operator_ground_truth_cases()
        except ImportError:
            print("error: --judgments PATH.json is required for an installed snapshot evaluation", file=sys.stderr)
            return 2
        except (OSError, ValueError) as exc:
            print(f"error: cannot load judgments: {exc}", file=sys.stderr)
            return 2

        provider = _resolve_provider(inprocess=True)
        if provider is None:
            print(
                "error: embedding provider unavailable (embeddings not provisioned or ONNX artifact absent)",
                file=sys.stderr,
            )
            return 2

        assert snapshot_path is not None  # checked above
        try:
            report = run_snapshot_eval(
                snapshot_path,
                provider=provider,
                cases=cases,
                top_k=args.top_k,
                taxonomy_expansion=args.taxonomy_expansion,
            )
        except (FileNotFoundError, sqlite3.Error, ValueError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
    else:  # pragma: no cover - argparse choices guard this
        print(f"unknown fixture: {args.fixture}", file=sys.stderr)
        return 2

    _write_reports(out_path, json_path, render_retrieval_eval_markdown(report), report.as_dict() if json_path else None)

    # Smoke keeps the deferred sentinel; snapshot prints the real computed verdict.
    if args.fixture == "snapshot":
        print(f"verdict: {report.verdict}")
    elif report.verdict is None:
        print("verdict: deferred (no S1 ground truth; smoke-only machinery proof)")

    if args.gate is not None:
        return _apply_recall_gate(report, min_recall=args.gate, fixture=args.fixture)
    return 0


def _run_smoke_eval(*, top_k: int, ci_gate: bool = False) -> RetrievalEvalReport:
    """Evaluate the bundled synthetic cases in a disposable local database."""
    import tempfile  # noqa: PLC0415

    from workbay_handoff_mcp.embeddings._smoke_corpus import (  # noqa: PLC0415
        SMOKE_FIXTURE_LABEL,
        bound_smoke_cases,
        bound_smoke_ci_cases,
        build_smoke_runtime_corpus,
    )
    from workbay_handoff_mcp.embeddings.eval_retrieval import run_retrieval_eval  # noqa: PLC0415
    from workbay_handoff_mcp.shared_schema import _get_db_connection  # noqa: PLC0415

    with tempfile.TemporaryDirectory(prefix="retrieval-eval-smoke-") as temp:
        provider, _ = build_smoke_runtime_corpus(Path(temp))
        cases = bound_smoke_ci_cases() if ci_gate else bound_smoke_cases()
        with _get_db_connection() as conn:
            return run_retrieval_eval(
                conn,
                provider,
                cases,
                top_k=top_k,
                fixture_label=SMOKE_FIXTURE_LABEL,
                include_recency=ci_gate,
                strict_lexical=ci_gate,
            )


if __name__ == "__main__":
    raise SystemExit(main())
