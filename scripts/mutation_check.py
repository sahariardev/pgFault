#!/usr/bin/env python3
"""Prove the test suite has teeth.

Each entry patches one production behaviour, runs the test that is supposed to
guard it, and requires that test to FAIL. A mutation that the suite does not
notice means the suite would let the regression ship.

Run from the repository root:

    python3 scripts/mutation_check.py
"""

from __future__ import annotations

import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

MUTATIONS = [
    {
        "name": "session skip budget is ignored",
        "file": "crates/pgfault-core/src/chaos/session.rs",
        "old": "if state.seen < matcher.skip {",
        "new": "if false && state.seen < matcher.skip {",
        "test": "chaos::session::tests::skip_and_count_are_per_session_and_count_injections",
    },
    {
        "name": "the plan matches every rule regardless of filters",
        "file": "crates/pgfault-core/src/chaos/plan.rs",
        "old": "let winner_index = self.rules.iter().position(|rule| rule.matches(meta))?;",
        "new": "let winner_index = self.rules.iter().position(|_rule| true)?;",
        "test": "chaos::plan::tests::no_match_returns_none",
    },
    {
        "name": "safe mode permits truncation",
        "file": "crates/pgfault-core/src/chaos/action.rs",
        "old": "        ActionSpec::Truncate { bytes } => {\n            if mode == ChaosMode::Safe {",
        "new": "        ActionSpec::Truncate { bytes } => {\n            if false {",
        "test": "chaos::action::tests::truncate_is_refused_in_safe_mode_and_applied_in_raw_mode",
    },
    {
        "name": "the hook stops honouring the suppression window",
        "file": "crates/pgfault-core/src/chaos/hook.rs",
        "old": "if let Some(suppressed) = self.handle_suppression(ctx) {",
        "new": "if let Some(suppressed) = None::<HookDecision> {",
        "test": "chaos::hook::tests::error_response_suppresses_the_backend_response_and_counts_it",
    },
]


def run_test(name: str) -> int:
    return subprocess.call(
        ["cargo", "test", "-p", "pgfault-core", "--lib", name, "--quiet"],
        cwd=ROOT,
    )


def main() -> int:
    missed = 0

    for mutation in MUTATIONS:
        path = ROOT / mutation["file"]
        original = path.read_text(encoding="utf-8")
        old = mutation["old"]
        new = mutation["new"]

        if original.count(old) != 1:
            print(f"FAIL {mutation['name']}: mutation anchor not unique")
            missed += 1
            continue

        print(f"\n=== {mutation['name']} ===")
        try:
            path.write_text(original.replace(old, new), encoding="utf-8")
            status = run_test(mutation["test"])
        finally:
            path.write_text(original, encoding="utf-8")

        if status == 0:
            print(f"MISSED: {mutation['name']} — the test still passed")
            missed += 1
        else:
            print(f"detected by {mutation['test']}")

    if missed:
        print(f"\n{missed} mutation(s) were not detected")
        return 1

    print(f"\nall {len(MUTATIONS)} mutations were detected")
    return 0


if __name__ == "__main__":
    sys.exit(main())
