"""Compare a signal sampling output against its checked-in fixture.

Every run writes the output to the fixture, then fails if that changed it.
The rewrite leaves the change in the working tree for review with
`git diff tests/fixtures`; the failure makes sure a changed fixture is never
missed, locally or in CI, where the checkout holds the committed fixtures.
Once every changed row is explained, commit the fixture and rerun.
"""
from __future__ import annotations

from pathlib import Path
import unittest

REPO = Path(__file__).resolve().parent.parent


def assert_matches_fixture(test: unittest.TestCase, produced: str, fixture: Path) -> None:
    """Write `produced` to `fixture`, and fail if that changed the fixture.

    The failure names the first differing line rather than diffing the whole
    CSV, which `unittest` can take many minutes to do for a large fixture.
    """
    previous = fixture.read_text() if fixture.exists() else None
    if produced == previous:
        return
    fixture.parent.mkdir(parents=True, exist_ok=True)
    fixture.write_text(produced)
    try:
        name = fixture.resolve().relative_to(REPO)
    except ValueError:
        name = fixture
    if previous is None:
        test.fail(f"{name} did not exist and was written; review it and commit it")
    old_lines, new_lines = previous.splitlines(), produced.splitlines()
    line = next(
        (number for number, (old, new) in enumerate(zip(old_lines, new_lines), 1) if old != new),
        min(len(old_lines), len(new_lines)) + 1,
    )
    test.fail(
        f"{name} changed and was rewritten ({len(old_lines)} -> {len(new_lines)} lines, "
        f"first difference at line {line}). Review `git diff {name}`: commit it if "
        "every changed row is explained, otherwise fix the change that caused it."
    )
