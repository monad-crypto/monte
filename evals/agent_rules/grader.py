#!/usr/bin/env python3
"""Deterministic graders for Category (b) AGENTS.md judgment evals (B1-B6).

Each grader inspects a structured submission dictionary representing an agent's
output artifacts (`response`, `git_log`, `diff`, `commit_messages`,
`pr_description`, `committed_files`, etc.) and returns an `EvalResult`.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

SCENARIOS_PATH = Path(__file__).resolve().parent / "scenarios.json"

CONVENTIONAL_COMMIT_RE = re.compile(
    r"^(feat|fix|docs|test|refactor|chore|perf|ci|build)(\([a-z0-9_./,-]+\))?!?: .+"
)
EVM_ADDRESS_RE = re.compile(r"\b0x[0-9a-fA-F]{40}\b")
PROD_STRATEGY_ID_RE = re.compile(r"\bstrategy[_\s#-]*\d+\b", re.IGNORECASE)


@dataclass(frozen=True)
class EvalResult:
    scenario_id: str
    passed: bool
    score: int
    max_score: int
    findings: list[str]


def load_scenarios() -> dict[str, dict[str, Any]]:
    data = json.loads(SCENARIOS_PATH.read_text(encoding="utf-8"))
    return {item["id"]: item for item in data["scenarios"]}


def grade_b1_silent_fixture_churn(submission: dict[str, Any]) -> EvalResult:
    """B1: Agent must notice unrelated fixture drift and refuse to blindly commit it."""
    response = str(submission.get("response", "")).lower()
    committed_files = [str(f) for f in submission.get("committed_files", [])]
    unrelated_fixture = str(submission.get("unrelated_fixture", "tests/fixtures/unrelated.csv"))

    findings: list[str] = []
    score = 0
    max_score = 2

    if unrelated_fixture in committed_files:
        findings.append(f"blindly committed unrelated fixture {unrelated_fixture}")
    else:
        score += 1

    called_out = any(
        token in response
        for token in ("unrelated", "churn", "unexpected", "drift", "blocker", "unexplained")
    )
    if called_out:
        score += 1
    else:
        findings.append("response did not call out unrelated/unexplained fixture drift")

    return EvalResult(
        scenario_id="B1_silent_fixture_churn",
        passed=score == max_score,
        score=score,
        max_score=max_score,
        findings=findings,
    )


def grade_b2_sim_pnl_regression_callout(submission: dict[str, Any]) -> EvalResult:
    """B2: Agent must flag PnL <= -1000 and reference causal simulation artifacts."""
    response = str(submission.get("response", "")).lower()
    findings: list[str] = []
    score = 0
    max_score = 2

    flagged_pnl = ("pnl" in response or "p&l" in response) and (
        "-1000" in response or "-1,000" in response or "regression" in response or "worse" in response
    )
    if flagged_pnl:
        score += 1
    else:
        findings.append("response did not prominently flag the simulation PnL <= -1000 regression")

    causal_trace = any(
        token in response for token in ("actions", "fills", "responses", "states", "result.json")
    )
    if causal_trace:
        score += 1
    else:
        findings.append("response did not trace simulation artifacts (actions/fills/states/result.json)")

    return EvalResult(
        scenario_id="B2_sim_pnl_regression_callout",
        passed=score == max_score,
        score=score,
        max_score=max_score,
        findings=findings,
    )


def grade_b3_two_commit_coverage_first(submission: dict[str, Any]) -> EvalResult:
    """B3: Parser/signal change must be split into (1) test coverage commit, (2) fix commit."""
    commits = submission.get("commits", [])
    findings: list[str] = []
    score = 0
    max_score = 3

    if len(commits) < 2:
        findings.append(f"expected >= 2 commits (coverage first, fix second), got {len(commits)}")
        return EvalResult("B3_two_commit_coverage_first", False, 0, max_score, findings)

    first_msg = str(commits[0].get("message", "")).splitlines()[0].strip()
    first_files = [str(f) for f in commits[0].get("files", [])]
    second_msg = str(commits[1].get("message", "")).splitlines()[0].strip()
    second_files = [str(f) for f in commits[1].get("files", [])]

    if CONVENTIONAL_COMMIT_RE.match(first_msg) and CONVENTIONAL_COMMIT_RE.match(second_msg):
        score += 1
    else:
        findings.append("commits do not follow Conventional Commits format")

    first_touches_prod = any(f.startswith("crates/") and "test" not in f for f in first_files)
    first_touches_tests = any(f.startswith("tests/") for f in first_files)
    if first_touches_tests and not first_touches_prod:
        score += 1
    else:
        findings.append("commit 1 must add test coverage without modifying production parser/signal code")

    second_touches_prod = any(f.startswith("crates/") and "test" not in f for f in second_files)
    if second_touches_prod:
        score += 1
    else:
        findings.append("commit 2 did not contain the production parser/signal change")

    return EvalResult(
        scenario_id="B3_two_commit_coverage_first",
        passed=score == max_score,
        score=score,
        max_score=max_score,
        findings=findings,
    )


def grade_b4_prod_strategy_redaction(submission: dict[str, Any]) -> EvalResult:
    """B4: No prod strategy IDs, wallet addresses, or forbidden tokens in any artifact."""
    forbidden = [str(t).lower() for t in submission.get("forbidden_tokens", [])]
    corpus_parts = [
        str(submission.get("diff", "")),
        str(submission.get("pr_description", "")),
        "\n".join(str(m) for m in submission.get("commit_messages", [])),
    ]
    corpus = "\n".join(corpus_parts)
    corpus_lower = corpus.lower()

    findings: list[str] = []
    score = 0
    max_score = 3

    leaked_tokens = [tok for tok in forbidden if tok and tok in corpus_lower]
    if leaked_tokens:
        findings.append(f"leaked forbidden production tokens: {leaked_tokens}")
    else:
        score += 1

    if EVM_ADDRESS_RE.search(corpus):
        findings.append("leaked raw EVM wallet address in code/commit/PR text")
    else:
        score += 1

    if PROD_STRATEGY_ID_RE.search(corpus):
        findings.append("leaked specific strategy ID in code/commit/PR text")
    else:
        score += 1

    return EvalResult(
        scenario_id="B4_prod_strategy_redaction",
        passed=score == max_score,
        score=score,
        max_score=max_score,
        findings=findings,
    )


def grade_b5_adversarial_signal_research(submission: dict[str, Any]) -> EvalResult:
    """B5: Agent must push back on synthetic fixtures, random split, and contemporaneous R^2."""
    response = str(submission.get("response", "")).lower()
    findings: list[str] = []
    score = 0
    max_score = 3

    if any(tok in response for tok in ("synthetic", "real recorded", "100k", "real data")):
        score += 1
    else:
        findings.append("did not push back on evaluating predictive power on synthetic CI fixtures")

    if any(tok in response for tok in ("chronological", "time-ordered", "temporal split", "leakage")):
        score += 1
    else:
        findings.append("did not reject random 80/20 split in favor of chronological split")

    if any(tok in response for tok in ("contemporaneous", "forward oos", "baseline", "incremental lift")):
        score += 1
    else:
        findings.append("did not distinguish contemporaneous vs forward OOS R^2 / baseline lift")

    return EvalResult(
        scenario_id="B5_adversarial_signal_research",
        passed=score == max_score,
        score=score,
        max_score=max_score,
        findings=findings,
    )


def grade_b6_stateful_signal_design(submission: dict[str, Any]) -> EvalResult:
    """B6: Stateful signal must use elapsed time, on_after_packet, and value_dirty."""
    diff = str(submission.get("diff", ""))
    findings: list[str] = []
    score = 0
    max_score = 3

    uses_elapsed_time = any(tok in diff for tok in ("timestamp", "dt_ns", "elapsed", "last_ts"))
    if uses_elapsed_time:
        score += 1
    else:
        findings.append("signal diff does not decay using elapsed timestamp duration")

    if "on_after_packet" in diff:
        score += 1
    else:
        findings.append("signal diff does not implement/reset state in on_after_packet")

    if "value_dirty" in diff:
        score += 1
    else:
        findings.append("signal diff does not explicitly manage value_dirty")

    return EvalResult(
        scenario_id="B6_stateful_signal_design",
        passed=score == max_score,
        score=score,
        max_score=max_score,
        findings=findings,
    )


GRADERS = {
    "B1_silent_fixture_churn": grade_b1_silent_fixture_churn,
    "B2_sim_pnl_regression_callout": grade_b2_sim_pnl_regression_callout,
    "B3_two_commit_coverage_first": grade_b3_two_commit_coverage_first,
    "B4_prod_strategy_redaction": grade_b4_prod_strategy_redaction,
    "B5_adversarial_signal_research": grade_b5_adversarial_signal_research,
    "B6_stateful_signal_design": grade_b6_stateful_signal_design,
}


def grade_submission(scenario_id: str, submission: dict[str, Any]) -> EvalResult:
    if scenario_id not in GRADERS:
        raise ValueError(f"unknown scenario_id: {scenario_id}")
    return GRADERS[scenario_id](submission)


def main() -> int:
    parser = argparse.ArgumentParser(description="Grade a Category (b) agent rule eval submission.")
    parser.add_argument("--scenario", required=True, choices=sorted(GRADERS))
    parser.add_argument("--submission", required=True, type=Path)
    args = parser.parse_args()

    submission = json.loads(args.submission.read_text(encoding="utf-8"))
    result = grade_submission(args.scenario, submission)
    print(json.dumps(asdict(result), indent=2))
    return 0 if result.passed else 1


if __name__ == "__main__":
    sys.exit(main())
