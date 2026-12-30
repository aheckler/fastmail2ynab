#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "requests>=2.31.0",
#     "anthropic>=0.119.0",
#     "questionary>=2.0.0",
#     "html2text>=2024.2.26",
#     "claude-preflight",
# ]
#
# [tool.uv.sources]
# claude-preflight = { path = "/Users/Adam/Code/claude-preflight", editable = true }
# ///
"""Tests for what a run shows on screen: columns, the inbox summary, and _Console.

Run with:  uv run test_screen.py
"""

import io
import logging
import os
from datetime import timedelta

from prompt_toolkit.utils import get_cwidth

import fastmail2ynab as fm


class FakeTerminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def _row(payee: str, amount: float = 5.0, account: str = "Card", **more) -> fm.ReviewRow:
    base = fm.ReviewRow(
        fm.local_today().isoformat(), payee, amount, False, 10, account, "a.com", False
    )
    return base._replace(**more)


ROWS = [
    _row("Nintendo", 0.5, "Travel Card", sender_domain="accounts.nintendo.com"),
    _row("Springfield Community Music School", 1930.0, sender_domain="school.example.com"),
    _row("\u65e5\u672c\u98df\u5802", 12.0, "Everyday Cash Back Rewards Card"),
]


def _titles(width: int) -> list[str]:
    columns = fm._fit_columns(ROWS, width - fm.REVIEW_INDENT - 1, show_sender=True)
    return ["".join(text for _, text in fm._review_title(row, columns, width)) for row in ROWS]


def test_review_rows_fit_the_terminal() -> None:
    for width in range(70, 160):
        for title in _titles(width):
            first, *notes = title.split("\n")
            assert fm.REVIEW_INDENT + get_cwidth(first) < width, (width, first)
            assert all(get_cwidth(note) < width for note in notes), (width, notes)


def test_columns_line_up() -> None:
    # The amounts end at the same column, even after a payee in double-width characters
    ends = set()
    for title in _titles(140):
        before, _, after = title.partition("$")
        ends.add(get_cwidth(before + "$" + after.split(" ")[0]))
    assert len(ends) == 1, ends


def test_short_date_adds_a_distant_year() -> None:
    today = fm.local_today()
    assert "," not in fm._short_date((today - timedelta(days=30)).isoformat())
    old = today - timedelta(days=300)
    assert fm._short_date(old.isoformat()).endswith(f", {old.year}")


def test_review_help_wraps() -> None:
    assert all(len(line) < 60 for line in fm._review_help(60).split("\n"))


def test_inbox_summary() -> None:
    parts = [(2, "to review"), (0, "failed"), (1, "not a transaction")]
    expected = "46 emails in the inbox, 3 new: 2 to review, 1 not a transaction"
    assert fm._inbox_summary(46, 3, parts) == expected
    assert fm._inbox_summary(1, 0, []) == "1 email in the inbox, none new"


def _show(stream: io.StringIO, *calls: tuple) -> str:
    """What a console writes for (level, message, extra) calls, with a status line up."""
    console = fm._Console(stream)
    logger = logging.getLogger("test_screen")
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    logger.handlers = [console]
    console.set_status("Working...")
    for level, message, extra in calls:
        logger.log(level, message, extra=extra)
    console.set_status("")
    return stream.getvalue()


CALLS = (
    (logging.INFO, "for the file", fm.FILE_ONLY),
    (logging.INFO, "Added", fm.HEADING),
    (logging.WARNING, "  odd subject: \x1b[2Jhi", None),
)


def test_a_pipe_gets_plain_lines() -> None:
    assert _show(io.StringIO(), *CALLS) == "\nAdded\nWarning: odd subject: [2Jhi\n"


def test_a_terminal_gets_a_status_line_and_color() -> None:
    os.environ.pop("NO_COLOR", None)
    os.environ["TERM"] = "xterm"
    shown = _show(FakeTerminal(), *CALLS)
    assert "Working..." in shown and shown.endswith(fm._Console.CLEAR_LINE), repr(shown)
    assert "\x1b[1;33mWarning: \x1b[0modd" in shown, repr(shown)
    assert "for the file" not in shown and "\x1b[2J" not in shown, repr(shown)


def test_no_color() -> None:
    os.environ["TERM"] = "xterm"
    os.environ["NO_COLOR"] = "1"
    try:
        shown = _show(FakeTerminal(), *CALLS)
    finally:
        del os.environ["NO_COLOR"]
    assert "Working..." in shown
    assert "\x1b" not in shown.replace(fm._Console.CLEAR_LINE, ""), repr(shown)


def main() -> None:
    tests = [fn for name, fn in globals().items() if name.startswith("test_") and callable(fn)]
    for test in tests:
        test()
        print(f"PASS  {test.__name__}")
    print(f"\nAll {len(tests)} test(s) passed.")


if __name__ == "__main__":
    main()
