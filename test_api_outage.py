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
"""Emails are classified several at once, and a Claude outage stops that cleanly.

- The first email goes alone, so the rest can read the prompt cache it writes.
- The rest overlap, never more than CLASSIFY_WORKERS at a time.
- After an outage no new call starts. Calls already in progress finish and count.
  Everything else stays uncached and unprocessed for the next run, and the run
  logs one warning with no traceback.
- An error with one email doesn't stop the others.
- The review list is in inbox order, whatever order Claude finishes in.

The fake client answers by email, and tests hold calls open with events, so the
order of things is fixed and doesn't depend on timing. Fastmail, YNAB, the status
preflight and the database path are stubbed, so the test touches no network and
no real data.

Run with:  uv run test_api_outage.py
"""

import json
import logging
import tempfile
import threading
from collections.abc import Callable
from pathlib import Path

import anthropic
from anthropic.types import Message, TextBlock, Usage

import fastmail2ynab as fm

WAIT = 10  # Seconds before a held call gives up, so a broken test fails instead of hanging


def _reply(merchant: str) -> Message:
    receipt = {
        "checklist": {key: weight > 0 for key, weight in fm.CHECKLIST_WEIGHTS.items()},
        "direction": "outflow",
        "merchant": merchant,
        "amount": 5.0,
        "currency": "USD",
        "date": "2026-10-12",
        "reasoning": "Receipt.",
    }
    return Message.model_construct(
        content=[TextBlock(type="text", text=json.dumps(receipt))],
        stop_reason="end_turn",
        stop_details=None,
        usage=Usage(input_tokens=0, output_tokens=0),
    )


def _outage() -> Exception:
    # The request is only stored on the exception, and the SDK's HTTP library has changed names.
    return anthropic.APIConnectionError(request=None)  # type: ignore[arg-type]


class FakeClaude:
    """Stands in for client.messages. `on` maps an email ID to what its call does first."""

    def __init__(self, on: dict[str, Callable[[], None]] | None = None) -> None:
        self.on = on or {}
        self.lock = threading.Lock()
        self.started: list[str] = []
        self.finished: list[str] = []
        self.running = 0
        self.most_running = 0

    def create(self, **kwargs) -> Message:
        email_json = kwargs["messages"][2]["content"][0]["content"][1]["text"]
        email_id = json.loads(email_json)["subject"]
        with self.lock:
            self.started.append(email_id)
            self.running += 1
            self.most_running = max(self.most_running, self.running)
        try:
            if email_id in self.on:
                self.on[email_id]()
            return _reply(email_id)
        finally:
            with self.lock:
                self.running -= 1
                self.finished.append(email_id)


class Run:
    """What one run did."""

    def __init__(self) -> None:
        self.lines: list[str] = []
        self.offered: list[str] = []
        self.cached: list[str] = []
        self.processed: list[str] = []


def _run(claude: FakeClaude, count: int, already_cached: tuple[str, ...] = ()) -> Run:
    """A whole run over emails e1 to e<count>, stopped at the review list."""
    run = Run()
    emails = [
        fm.Email(f"e{i}", f"e{i}", "a@b.c", "2026-10-12T15:00:00Z", "x")
        for i in range(1, count + 1)
    ]
    handler = logging.Handler(logging.DEBUG)
    handler.emit = lambda record: run.lines.append(  # type: ignore[method-assign]
        f"{record.levelname} {record.getMessage()}"
    )

    def review(pending, _rows) -> None:
        run.offered = [txn.email_id for txn in pending]

    class FakeClient:
        def __init__(self, **_kwargs: object) -> None:
            self.messages = claude

    stubs = {
        "ACCOUNTS": [fm.Account(name="Card", ynab_id="acct-1", default=True)],
        "setup_logging": lambda run_id: None,
        "claude_preflight_or_exit": lambda: None,
        "check_api_health": lambda token: None,
        "load_payees_or_exit": dict,
        "load_existing_rows_or_exit": lambda pending: [],
        "fetch_recent_emails": lambda token: emails,
        "select_transactions_interactive": review,
    }
    real = {name: getattr(fm, name) for name in [*stubs, "DB_PATH"]}
    real_client = fm.anthropic.Anthropic
    with tempfile.TemporaryDirectory() as tmp:
        for name, stub in stubs.items():
            setattr(fm, name, stub)
        fm.anthropic.Anthropic = FakeClient  # type: ignore[misc, assignment]
        fm.DB_PATH = Path(tmp) / "test.db"
        fm.log.setLevel(logging.DEBUG)
        fm.log.addHandler(handler)
        try:
            fm.init_db()
            for email_id in already_cached:
                fm.cache_classification(
                    email_id,
                    fm.ClassificationResult(
                        score=10,
                        merchant=email_id,
                        amount=5.0,
                        date="2026-10-12",
                        checklist={key: weight > 0 for key, weight in fm.CHECKLIST_WEIGHTS.items()},
                    ),
                )
            fm._process_emails_impl(force=False)
            ids = [email.id for email in emails]
            run.cached = [i for i in ids if fm.get_cached_classification(i)]
            run.processed = [i for i in ids if fm.is_processed(i)]
        finally:
            fm.log.removeHandler(handler)
            fm.anthropic.Anthropic = real_client  # type: ignore[misc]
            for name, value in real.items():
                setattr(fm, name, value)
    return run


def _warnings(run: Run) -> list[str]:
    return [line for line in run.lines if line.startswith("WARNING")]


def _outage_warning(left: int) -> str:
    return (
        "WARNING Claude API outage (APIConnectionError); stopped classifying, "
        f"{left} email(s) left for the next run"
    )


def test_first_email_goes_alone_then_the_rest_overlap() -> None:
    # Each group of CLASSIFY_WORKERS calls waits until all of them are in progress,
    # which can only happen if they really overlap.
    together = threading.Barrier(fm.CLASSIFY_WORKERS, timeout=WAIT)
    count = 1 + 2 * fm.CLASSIFY_WORKERS
    claude = FakeClaude()

    def first() -> None:
        assert claude.started == ["e1"], claude.started

    def rest() -> None:
        assert "e1" in claude.finished, claude.finished
        together.wait()

    claude.on = {f"e{i}": rest for i in range(2, count + 1)} | {"e1": first}
    run = _run(claude, count)
    assert claude.most_running == fm.CLASSIFY_WORKERS, claude.most_running
    assert len(run.cached) == count and not _warnings(run), run.lines


def test_review_is_in_inbox_order() -> None:
    e4_done = threading.Event()

    def wait_for_e4() -> None:
        assert e4_done.wait(WAIT)

    claude = FakeClaude({"e2": wait_for_e4, "e3": wait_for_e4, "e4": e4_done.set})
    run = _run(claude, 4)
    assert claude.finished.index("e4") < claude.finished.index("e2"), claude.finished
    assert run.offered == ["e1", "e2", "e3", "e4"], run.offered


def test_outage_keeps_calls_in_progress_and_starts_no_more() -> None:
    # e2 to e7 fill every worker. e2 fails once they are all in progress, and the
    # others finish only after its worker has seen the outage.
    last = 1 + fm.CLASSIFY_WORKERS
    in_progress = threading.Barrier(fm.CLASSIFY_WORKERS, timeout=WAIT)
    outage_seen = threading.Event()
    real_kind = fm.api_error_kind

    def kind_then_release(error: BaseException) -> str | None:
        # Runs in e2's worker, just before it sets the stop flag; the timer gives it time to.
        threading.Timer(0.2, outage_seen.set).start()
        return real_kind(error)

    def fail() -> None:
        in_progress.wait()
        raise _outage()

    def finish_later() -> None:
        in_progress.wait()
        assert outage_seen.wait(WAIT)

    claude = FakeClaude({f"e{i}": finish_later for i in range(3, last + 1)} | {"e2": fail})
    fm.api_error_kind = kind_then_release
    try:
        run = _run(claude, last + 5)
    finally:
        fm.api_error_kind = real_kind
    kept = ["e1", *(f"e{i}" for i in range(3, last + 1))]
    assert sorted(claude.started) == sorted(["e2", *kept]), claude.started
    assert run.cached == run.offered == kept, (run.cached, run.offered)
    assert run.processed == [], run.processed
    # e2 and the five that never started
    assert _warnings(run) == [_outage_warning(6)], _warnings(run)
    assert not any("Traceback" in line for line in run.lines), run.lines


def test_several_outages_log_one_warning() -> None:
    in_progress = threading.Barrier(3, timeout=WAIT)

    def fail() -> None:
        in_progress.wait()
        raise _outage()

    run = _run(FakeClaude({"e2": fail, "e3": fail, "e4": fail}), 4)
    assert run.cached == ["e1"], run.cached
    assert _warnings(run) == [_outage_warning(3)], _warnings(run)


def test_outage_on_the_first_call_makes_no_second_call() -> None:
    def fail() -> None:
        raise _outage()

    claude = FakeClaude({"e1": fail})
    run = _run(claude, 3)
    assert claude.started == ["e1"], claude.started
    assert run.cached == run.processed == run.offered == [], run.cached
    assert _warnings(run) == [_outage_warning(3)], _warnings(run)


def test_error_on_one_email_does_not_stop_the_rest() -> None:
    def fail() -> None:
        raise ValueError("bad email")

    for bad in ("e1", "e3"):
        claude = FakeClaude({bad: fail})
        run = _run(claude, 5)
        kept = [f"e{i}" for i in range(1, 6) if f"e{i}" != bad]
        assert run.cached == run.offered == kept, (bad, run.cached, run.offered)
        assert run.processed == [], run.processed
        errors = [line for line in run.lines if line.startswith("ERROR")]
        assert errors == ["ERROR Error processing email: bad email"], errors


def test_already_classified_email_is_offered_after_an_outage() -> None:
    def fail() -> None:
        raise _outage()

    claude = FakeClaude({"e1": fail})
    run = _run(claude, 3, already_cached=("e3",))
    assert claude.started == ["e1"], claude.started
    assert run.offered == ["e3"], run.offered
    assert _warnings(run) == [_outage_warning(2)], _warnings(run)


def test_ctrl_c_keeps_finished_results_and_starts_no_more() -> None:
    emails = [
        fm.Email(f"e{i}", f"e{i}", "a@b.c", "2026-10-12T15:00:00Z", "x") for i in range(1, 30)
    ]
    release = threading.Event()

    def hold() -> None:
        assert release.wait(WAIT)

    # e2 finishes, then Ctrl+C arrives while the other workers are busy.
    claude = FakeClaude({f"e{i}": hold for i in range(3, 30)})
    client = type("Client", (), {"messages": claude})()
    saved: list[str] = []

    def save(email_id: str, _result: object) -> None:
        saved.append(email_id)
        if email_id == "e2":
            threading.Timer(0.2, release.set).start()
            raise KeyboardInterrupt

    real = fm.cache_classification
    fm.cache_classification = save
    try:
        fm._classify_emails(emails, client, [])  # type: ignore[arg-type]
    except KeyboardInterrupt:
        pass
    else:
        raise AssertionError("Ctrl+C was swallowed")
    finally:
        fm.cache_classification = real
    assert saved == ["e1", "e2"], saved
    # e1, e2, and at most one call per worker that was in progress at the time
    assert len(claude.started) <= 2 + fm.CLASSIFY_WORKERS, claude.started


def main() -> None:
    fm.log.addHandler(logging.NullHandler())
    fm.log.propagate = False
    tests = [fn for name, fn in globals().items() if name.startswith("test_") and callable(fn)]
    for test in tests:
        test()
        print(f"PASS  {test.__name__}")
    print(f"\nAll {len(tests)} test(s) passed.")


if __name__ == "__main__":
    main()
