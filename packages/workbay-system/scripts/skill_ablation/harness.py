"""Run or analyze matched trials of one WorkBay skill at a time.

Each results JSONL line is an object with skill, pair_id, condition, passed,
total_tokens, turns, and wall_seconds. Give each matched fixture and run
configuration its own pair_id within the skill. Remote runs can arrive in any
order. Duplicate and incomplete pairs are input errors.

Analyze from the source tree with
    python packages/workbay-system/scripts/skill_ablation/harness.py \
        --results-jsonl results.jsonl --output-json report.json
"""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from fractions import Fraction
from math import isfinite
from pathlib import Path
from statistics import mean, median
from typing import Literal, Protocol

AblationCondition = Literal["no_skill", "with_skill"]
AblationVerdict = Literal["keep", "trim", "retire", "insufficient_samples"]
DEFAULT_MIN_PAIRS = 5
_CONDITIONS: tuple[AblationCondition, ...] = ("no_skill", "with_skill")
_GAIN_LIMIT = Fraction(3, 2)


class AblationInputError(ValueError):
    """A run, pair, or analysis parameter does not meet the input contract."""

    def __init__(self, context: str, detail: str) -> None:
        super().__init__(f"{context} {detail}")


def _validate_skill(skill: str) -> None:
    if not isinstance(skill, str) or re.fullmatch(r"/wb-[^\s/]+", skill) is None:
        raise AblationInputError("skill", "must be a /wb-* command")


def _validate_pair_id(pair_id: str) -> None:
    if not isinstance(pair_id, str) or not pair_id.strip() or pair_id != pair_id.strip():
        raise AblationInputError("pair_id", "must be a nonempty string without surrounding whitespace")


@dataclass(frozen=True, slots=True)
class RunMetrics:
    passed: bool
    total_tokens: int
    turns: int
    wall_seconds: float

    def __post_init__(self) -> None:
        if not isinstance(self.passed, bool):
            raise AblationInputError("passed", "must be a boolean")
        for name, value in (("total_tokens", self.total_tokens), ("turns", self.turns)):
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise AblationInputError(name, "must be a nonnegative integer")
        seconds = self.wall_seconds
        if (
            not isinstance(seconds, (int, float))
            or isinstance(seconds, bool)
            or seconds < 0
            or (isinstance(seconds, float) and not isfinite(seconds))
        ):
            raise AblationInputError("wall_seconds", "must be a finite nonnegative number")


@dataclass(frozen=True, slots=True)
class AblationRun:
    skill: str
    pair_id: str
    condition: AblationCondition
    metrics: RunMetrics

    def __post_init__(self) -> None:
        _validate_skill(self.skill)
        _validate_pair_id(self.pair_id)
        if self.condition not in _CONDITIONS:
            raise AblationInputError("condition", "must be no_skill or with_skill")
        if not isinstance(self.metrics, RunMetrics):
            raise AblationInputError("metrics", "must be RunMetrics")


class AblationRunner(Protocol):
    """Run an arm in a fresh fixture with the pair's fixed model, seed, and task.

    Load the evaluated skill for the with_skill arm.
    """

    def __call__(self, skill: str, pair_id: str, condition: AblationCondition, /) -> RunMetrics: ...


@dataclass(frozen=True, slots=True)
class SkillAblationStats:
    """Paired outcomes and costs for one skill.

    Cost per accepted output includes tokens from every run in the arm and is
    None when the arm has zero passes.
    """

    skill: str
    n_pairs: int
    pass_rate_baseline: float
    pass_rate_treatment: float
    pass_rate_delta: float
    both_pass: int
    treatment_only_pass: int
    baseline_only_pass: int
    both_fail: int
    median_token_delta: int | float
    mean_token_ratio: float | None
    cost_per_accepted_baseline: float | None
    cost_per_accepted_treatment: float | None
    median_turn_delta: int | float
    zero_baseline_pairs: int
    verdict: AblationVerdict


@dataclass(frozen=True, slots=True)
class AblationReport:
    min_pairs: int
    skills: tuple[SkillAblationStats, ...]

    def to_json(self) -> str:
        return json.dumps(asdict(self), allow_nan=False, indent=2, sort_keys=True) + "\n"

    def to_jsonl(self) -> str:
        """Serialize one skill summary per line, with the applied sample threshold."""
        return "".join(
            json.dumps({"min_pairs": self.min_pairs, **asdict(stats)}, allow_nan=False, sort_keys=True) + "\n"
            for stats in self.skills
        )


def run_ablation(skill: str, pair_ids: Iterable[str], runner: AblationRunner) -> tuple[AblationRun, ...]:
    """Collect two runs per pair, in sorted pair order with the baseline first."""
    _validate_skill(skill)
    identifiers = list(pair_ids)
    for pair_id in identifiers:
        _validate_pair_id(pair_id)
    if len(set(identifiers)) != len(identifiers):
        raise AblationInputError("pair_ids", "must be unique within the skill")
    return tuple(
        AblationRun(skill, pair_id, condition, runner(skill, pair_id, condition))
        for pair_id in sorted(identifiers)
        for condition in _CONDITIONS
    )


def _verdict(
    n_pairs: int,
    min_pairs: int,
    net_passes: int,
    ratio: Fraction | None,
    median_turn_delta: int | float,
    *,
    cost_per_accepted_baseline: Fraction | None,
    cost_per_accepted_treatment: Fraction | None,
) -> AblationVerdict:
    if n_pairs < min_pairs:
        return "insufficient_samples"
    if cost_per_accepted_treatment is None or net_passes < 0:
        return "retire"
    if net_passes > 0:
        if ratio is None or ratio > _GAIN_LIMIT:
            return "trim"
        if (
            cost_per_accepted_baseline is not None
            and cost_per_accepted_treatment > _GAIN_LIMIT * cost_per_accepted_baseline
        ):
            return "trim"
        return "keep"
    if cost_per_accepted_baseline is not None and (
        cost_per_accepted_treatment < cost_per_accepted_baseline
        or (cost_per_accepted_treatment == cost_per_accepted_baseline and median_turn_delta < 0)
    ):
        return "keep"
    return "retire"


def _summarize(skill: str, pairs: list[tuple[RunMetrics, RunMetrics]], min_pairs: int) -> SkillAblationStats:
    n_pairs = len(pairs)
    outcomes = Counter((baseline.passed, treatment.passed) for baseline, treatment in pairs)
    both_pass = outcomes[True, True]
    wins = outcomes[False, True]
    losses = outcomes[True, False]
    baseline_passes = both_pass + losses
    treatment_passes = both_pass + wins
    net_passes = treatment_passes - baseline_passes
    cost_per_accepted_baseline = (
        Fraction(sum(baseline.total_tokens for baseline, _ in pairs), baseline_passes) if baseline_passes else None
    )
    cost_per_accepted_treatment = (
        Fraction(sum(treatment.total_tokens for _, treatment in pairs), treatment_passes) if treatment_passes else None
    )
    median_turn_delta = median(treatment.turns - baseline.turns for baseline, treatment in pairs)
    zero_baselines = sum(baseline.total_tokens == 0 for baseline, _ in pairs)
    # Two zero costs represent a neutral ratio. Any positive cost over zero
    # makes the mean unbounded, represented by null in JSON.
    unbounded = any(baseline.total_tokens == 0 < treatment.total_tokens for baseline, treatment in pairs)
    ratio = (
        None
        if unbounded
        else mean(
            Fraction(treatment.total_tokens, baseline.total_tokens) if baseline.total_tokens else Fraction(1)
            for baseline, treatment in pairs
        )
    )
    return SkillAblationStats(
        skill=skill,
        n_pairs=n_pairs,
        pass_rate_baseline=baseline_passes / n_pairs,
        pass_rate_treatment=treatment_passes / n_pairs,
        pass_rate_delta=net_passes / n_pairs,
        both_pass=both_pass,
        treatment_only_pass=wins,
        baseline_only_pass=losses,
        both_fail=outcomes[False, False],
        median_token_delta=median(treatment.total_tokens - baseline.total_tokens for baseline, treatment in pairs),
        mean_token_ratio=float(ratio) if ratio is not None else None,
        cost_per_accepted_baseline=(
            float(cost_per_accepted_baseline) if cost_per_accepted_baseline is not None else None
        ),
        cost_per_accepted_treatment=(
            float(cost_per_accepted_treatment) if cost_per_accepted_treatment is not None else None
        ),
        median_turn_delta=median_turn_delta,
        zero_baseline_pairs=zero_baselines,
        verdict=_verdict(
            n_pairs,
            min_pairs,
            net_passes,
            ratio,
            median_turn_delta,
            cost_per_accepted_baseline=cost_per_accepted_baseline,
            cost_per_accepted_treatment=cost_per_accepted_treatment,
        ),
    )


def analyze_runs(runs: Iterable[AblationRun], *, min_pairs: int = DEFAULT_MIN_PAIRS) -> AblationReport:
    """Summarize complete pairs per skill, using exact ratios for verdict thresholds."""
    if not isinstance(min_pairs, int) or isinstance(min_pairs, bool) or min_pairs < 1:
        raise AblationInputError("min_pairs", "must be a positive integer")
    arms: dict[tuple[str, str], dict[AblationCondition, RunMetrics]] = defaultdict(dict)
    for run in runs:
        pair = arms[run.skill, run.pair_id]
        if run.condition in pair:
            raise AblationInputError("duplicate", f"{run.condition} run for {run.skill} pair {run.pair_id!r}")
        pair[run.condition] = run.metrics

    by_skill: dict[str, list[tuple[RunMetrics, RunMetrics]]] = defaultdict(list)
    for (skill, pair_id), pair in sorted(arms.items()):
        for condition in _CONDITIONS:
            if condition not in pair:
                raise AblationInputError("missing", f"{condition} run for {skill} pair {pair_id!r}")
        by_skill[skill].append((pair["no_skill"], pair["with_skill"]))
    return AblationReport(min_pairs, tuple(_summarize(skill, pairs, min_pairs) for skill, pairs in by_skill.items()))


def read_results_jsonl(path: Path | str) -> tuple[AblationRun, ...]:
    """Read flat run records. Include the source line in invalid-record errors."""
    runs = []
    with Path(path).open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            try:
                data = json.loads(line)
                if not isinstance(data, dict):
                    raise AblationInputError("record", "must be a JSON object")
                runs.append(
                    AblationRun(
                        skill=data["skill"],
                        pair_id=data["pair_id"],
                        condition=data["condition"],
                        metrics=RunMetrics(data["passed"], data["total_tokens"], data["turns"], data["wall_seconds"]),
                    )
                )
            except (ValueError, KeyError) as exc:
                raise AblationInputError(f"{path}:{line_number}:", str(exc)) from exc
    return tuple(runs)


def write_results_jsonl(path: Path | str, runs: Iterable[AblationRun]) -> None:
    """Write the flat run records accepted by the CLI."""
    records = sorted(runs, key=lambda run: (run.skill, run.pair_id, run.condition))
    with Path(path).open("w", encoding="utf-8", newline="\n") as stream:
        for run in records:
            record = {"skill": run.skill, "pair_id": run.pair_id, "condition": run.condition, **asdict(run.metrics)}
            stream.write(json.dumps(record, allow_nan=False, sort_keys=True) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Analyze paired /wb-* skill ablations from JSONL run records.")
    parser.add_argument("--results-jsonl", type=Path, required=True, help="One run per JSONL record")
    parser.add_argument("--output-json", type=Path, help="Write the summary here (default: stdout)")
    parser.add_argument("--min-pairs", type=int, default=DEFAULT_MIN_PAIRS, help="Minimum pairs for a verdict")
    args = parser.parse_args(argv)
    try:
        report = analyze_runs(read_results_jsonl(args.results_jsonl), min_pairs=args.min_pairs)
        payload = report.to_json()
        if args.output_json is None:
            print(payload, end="")
        else:
            args.output_json.write_text(payload, encoding="utf-8", newline="\n")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
