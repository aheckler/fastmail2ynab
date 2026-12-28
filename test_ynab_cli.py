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
"""Tests for everything between the script and the `ynab` command.

FakeYnab stands in for subprocess.run and answers like ynab-cli 2.1.0: one JSON
document on stdout, or a JSON error on the last line of stderr. So no test
touches YNAB, the Keychain, or the real database.

Run with:  uv run test_ynab_cli.py
"""

import contextlib
import json
import logging
import os
import sqlite3
import subprocess
import tempfile
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from pathlib import Path

import fastmail2ynab as fm

PLAN = "plan-1"
PAYEES = {"Apple": "p-apple", "Duke Energy": "p-duke"}


class FakeYnab:
    """Answers `ynab` commands from a small in-memory plan."""

    def __init__(self) -> None:
        self.calls: list[tuple[list[str], list[dict] | None]] = []
        self.envs: list[dict[str, str]] = []
        self.payees = dict(PAYEES)
        self.used_import_ids: set[str] = set()
        self.merge: set[str] = set()  # import_ids YNAB merges into a hand-entered row
        self.vanish: set[str] = set()  # import_ids YNAB's answer leaves out
        self.bad: set[str] = set()  # outflows the command refuses before sending
        self.fail: dict[str, dict] = {}  # command prefix -> error to answer with
        self.after_create: dict | None = None  # error after YNAB saved the rows
        self.ops: dict[str, dict] = {}
        self.made_payees: set[str] = set()  # refused writes that had already made a payee
        self.existing: list[dict] = []  # what `tx list` answers
        self.scheduled: list[dict] = []  # what `scheduled list` answers

    def __call__(self, command, *, input, env, **_kwargs):
        assert command[: len(fm.YNAB_CLI)] == list(fm.YNAB_CLI)
        args = command[len(fm.YNAB_CLI) :]
        assert args[-4:] == ["--plan", PLAN, "--json", "--no-input"], args
        args = args[:-4]
        rows = json.loads(input) if input else None
        self.calls.append((args, rows))
        self.envs.append(env)
        try:
            for prefix, error in self.fail.items():
                if " ".join(args).startswith(prefix):
                    raise Refused(error)
            answer = self.answer(args, rows)
        except Refused as e:
            stderr = "ynab: a notice\n" + json.dumps({"error": e.error}) + "\n"
            return subprocess.CompletedProcess(command, e.error["exit_code"], "", stderr)
        return subprocess.CompletedProcess(command, 0, json.dumps(answer), "ynab: a notice\n")

    def answer(self, args: list[str], rows: list[dict] | None):
        if args[:2] == ["payees", "list"]:
            listed = [
                {"id": i, "name": n, "transfer_account_id": None} for n, i in self.payees.items()
            ]
            return [
                *listed,
                {"id": "p-xfer", "name": "Transfer : Savings", "transfer_account_id": "a-2"},
                {"id": "p-start", "name": "Starting Balance", "transfer_account_id": None},
            ]
        if args[:2] == ["tx", "list"]:
            assert len(args) == 3 and args[2].startswith("--since="), args
            return self.existing
        if args == ["scheduled", "list"]:
            return self.scheduled
        if args[:2] == ["ops", "show"]:
            undo = {"action": "delete_payees"} if args[2] in self.made_payees else None
            return {"op_id": args[2], "result": self.ops[args[2]], "undo": undo}
        assert args[-1] == "--yes", args
        op_id = f"op-{len(self.ops) + 1}"
        if args[:2] == ["scheduled", "create"]:
            flags = [a.removeprefix("--").partition("=") for a in args[2:]]
            row = {name.replace("-", "_"): value for name, _, value in flags}
            made = self.make(row, f"s-{op_id}")
            result = {"outcome": "created", "scheduled_transaction": made}
        else:
            assert args == ["tx", "create", "--file", "-", "--yes"], args
            assert rows is not None
            for n, row in enumerate(rows, 1):
                if row.get("outflow") in self.bad:
                    raise Refused({"exit_code": 2, "message": f"stdin row {n}: bad amount"})
            result = {"outcome": "created", "transactions": []}
            for n, row in enumerate(rows, 1):
                import_id = row.get("import_id")
                if import_id is None:
                    result["transactions"].append(self.make(row, f"t-plain-{op_id}-{n}"))
                elif import_id in self.used_import_ids:
                    result.setdefault("duplicates", []).append(
                        {"row": f"row {n}", "import_id": import_id}
                    )
                elif import_id in self.merge:
                    result.setdefault("matched", []).append(
                        {"row": f"row {n}", "matched_transaction_id": "t-hand"}
                    )
                elif import_id in self.vanish:
                    result.setdefault("missing", []).append(f"row {n}")
                else:
                    self.used_import_ids.add(import_id)
                    result["transactions"].append(self.make(row, f"t-{import_id}"))
            result["transactions"].reverse()  # YNAB answers sorted by date, not as sent
        self.ops[op_id] = result
        if self.after_create:
            raise Refused({**self.after_create, "op_id": op_id})
        if result.get("duplicates") or result.get("missing"):
            code = 1 if result.get("missing") else 6
            raise Refused({"exit_code": code, "message": "some weren't created", "op_id": op_id})
        return {"op_id": op_id, "applied": True, "result": result}

    def make(self, row: dict, tx_id: str) -> dict:
        if name := row.get("new_payee"):
            taken = {n.casefold() for n in self.payees}
            if name.casefold() in taken and self.payees.get(name) != f"p-new-{name}":
                raise Refused({"exit_code": 2, "message": f"payee {name!r} already has that name"})
            self.payees[name] = f"p-new-{name}"
        payee_id = row.get("payee") or self.payees[row["new_payee"]]
        payee_name = next(n for n, i in self.payees.items() if i == payee_id)
        return {
            "id": tx_id,
            "import_id": row.get("import_id"),
            "payee_id": payee_id,
            "payee_name": payee_name,
        }

    def sent(self) -> list[list[dict]]:
        return [rows for args, rows in self.calls if args[:2] == ["tx", "create"] and rows]


class Refused(Exception):
    def __init__(self, error: dict) -> None:
        self.error = error


OUTAGE = {"exit_code": 5, "message": "HTTP 503: unavailable", "status": 503, "op_id": "op-none"}


@contextlib.contextmanager
def fake_ynab() -> Iterator[FakeYnab]:
    fake = FakeYnab()
    fake.ops["op-none"] = None  # type: ignore[assignment]  # a write YNAB never answered
    real_run, real_plan = fm.subprocess.run, fm.CONFIG["ynab_budget_id"]
    fm.subprocess.run = fake
    fm.CONFIG["ynab_budget_id"] = PLAN
    try:
        yield fake
    finally:
        fm.subprocess.run = real_run
        fm.CONFIG["ynab_budget_id"] = real_plan


def _txn(n: int, payee: str = "Apple", amount: float = 1.0, **extra) -> fm.PendingTransaction:
    fields = {
        "email_id": f"e{n}",
        "account_id": "a-1",
        "amount": amount,
        "date": "2026-12-27",
        "payee_name": payee,
        "memo": fm.TRANSACTION_MEMO,
        "import_id": f"imp-{n}",
        "is_inflow": False,
    }
    return fm.PendingTransaction(**{**fields, **extra})


def _scheduled(n: int, payee: str = "Duke Energy") -> fm.PendingTransaction:
    return _txn(n, payee, 113.07, date="2027-01-05", import_id=None, is_scheduled=True)


def _statuses(write: fm.YnabWrite) -> list[tuple[str, str, str | None]]:
    return [(o.txn.email_id, o.status, o.ynab_id) for o in write.outcomes]


def test_rows_carry_every_field() -> None:
    with fake_ynab() as fake:
        fm.create_transactions(
            [_txn(1, amount=64.18), _txn(2, "Refund Co", 5.0, is_inflow=True)], dict(PAYEES)
        )
    common = {
        "account": "a-1",
        "date": "2026-12-27",
        "memo": "Imported by fastmail2ynab",
        "cleared": "uncleared",
        "approved": False,
    }
    assert fake.sent() == [
        [
            {
                **common,
                "outflow": "64.18",
                "payee": "p-apple",
                "uncategorized": True,
                "import_id": "imp-1",
            },
            {
                **common,
                "inflow": "5.00",
                "new_payee": "Refund Co",
                "category": "Inflow: Ready to Assign",
                "import_id": "imp-2",
            },
        ]
    ], fake.sent()


def test_amounts_are_exact_strings() -> None:
    cases = {
        0.1 + 0.2: "0.30",
        64.18: "64.18",
        1.1: "1.10",
        20: "20.00",
        1234.5: "1234.50",
        2.675: "2.68",
    }
    for amount, text in cases.items():
        assert fm._amount_text(amount) == text, (amount, fm._amount_text(amount))


def test_results_are_matched_by_import_id_not_position() -> None:
    """The fake answers in reverse, as YNAB answers by date."""
    with fake_ynab():
        write = fm.create_transactions([_txn(1), _txn(2), _txn(3)], dict(PAYEES))
    assert _statuses(write) == [(f"e{n}", "created", f"t-imp-{n}") for n in (1, 2, 3)]
    assert write.op_ids == ["op-2"] and not write.stopped


def test_duplicate_is_reported_and_the_rest_land() -> None:
    with fake_ynab() as fake:
        fake.used_import_ids.add("imp-2")
        write = fm.create_transactions([_txn(1), _txn(2)], dict(PAYEES))
    assert _statuses(write) == [("e1", "created", "t-imp-1"), ("e2", "duplicate", None)]
    assert not write.stopped


def test_only_duplicates_leaves_nothing_to_undo() -> None:
    with fake_ynab() as fake:
        fake.used_import_ids.add("imp-1")
        assert fm.create_transactions([_txn(1)], dict(PAYEES)).op_ids == []


def test_merged_import_gets_the_hand_entered_id() -> None:
    with fake_ynab() as fake:
        fake.merge.add("imp-2")
        write = fm.create_transactions([_txn(1), _txn(2)], dict(PAYEES))
    assert _statuses(write) == [("e1", "created", "t-imp-1"), ("e2", "matched", "t-hand")]


def test_unconfirmed_row_is_a_failure_not_an_import() -> None:
    with fake_ynab() as fake:
        fake.vanish.add("imp-1")
        write = fm.create_transactions([_txn(1), _txn(2)], dict(PAYEES))
    assert _statuses(write) == [("e1", "failed", None), ("e2", "created", "t-imp-2")]


def test_one_bad_row_fails_alone() -> None:
    with fake_ynab() as fake:
        fake.bad.add("9.99")
        write = fm.create_transactions([_txn(1), _txn(2, amount=9.99), _txn(3)], dict(PAYEES))
    assert [s for _, s, _ in _statuses(write)] == ["created", "failed", "created"]
    assert [len(rows) for rows in fake.sent()] == [3, 1, 1, 1]
    assert not write.stopped


def test_a_400_from_ynab_reloads_payees_before_retrying() -> None:
    """YNAB can turn down the rows after the command already made their new payee."""
    with fake_ynab() as fake:
        fake.made_payees.add("op-none")
        fake.payees["Bakery"] = "p-bakery"  # made by the refused batch; the caller doesn't know
        error = {"exit_code": 1, "message": "HTTP 400: bad", "status": 400, "op_id": "op-none"}
        real = fake.answer
        fake.answer = _fail_first(real, error)  # type: ignore[method-assign]
        payees = dict(PAYEES)
        write = fm.create_transactions([_txn(1, "Bakery"), _txn(2)], payees)
    assert [s for _, s, _ in _statuses(write)] == ["created", "created"]
    assert fake.sent()[1][0]["payee"] == "p-bakery" and payees["Bakery"] == "p-bakery"
    assert write.op_ids[0] == "op-none" and len(write.op_ids) == 3, write.op_ids  # undoes the payee


def _fail_first(real: Callable, error: dict) -> Callable:
    left = [error]

    def answer(args, rows):
        if args[:2] == ["tx", "create"] and left:
            raise Refused(left.pop())
        return real(args, rows)

    return answer


def test_an_outage_stops_without_retrying_rows() -> None:
    for error in (
        OUTAGE,
        {"exit_code": 4, "message": "no YNAB token found", "status": 0},
        {"exit_code": 5, "message": "refusing to send: 195 requests", "status": 0},
        {"exit_code": 1, "message": "nothing was written: there's no backup of this plan"},
    ):
        with fake_ynab() as fake:
            fake.fail["tx create"] = error
            write = fm.create_transactions([_txn(1), _txn(2)], dict(PAYEES))
        assert write.stopped, error
        assert [s for _, s, _ in _statuses(write)] == ["unsent", "unsent"], error
        assert len(fake.sent()) == 1, error


def test_a_failure_after_ynab_saved_the_rows_still_counts_them() -> None:
    with fake_ynab() as fake:
        fake.after_create = {"exit_code": 1, "message": "YNAB kept a category", "status": 0}
        regular = fm.create_transactions([_txn(1)], dict(PAYEES))
        scheduled = fm.create_scheduled(_scheduled(2), dict(PAYEES))
    assert _statuses(regular) == [("e1", "created", "t-imp-1")]
    assert _statuses(scheduled)[0][1] == "created"
    assert regular.op_ids and scheduled.op_ids


def test_uv_failing_is_not_a_bad_row() -> None:
    """uv exits 2 as well, but with no JSON error, so rows must not be retried."""
    with fake_ynab():
        fm.subprocess.run = lambda command, **_: subprocess.CompletedProcess(
            command, 2, "", "error: project not found"
        )
        write = fm.create_transactions([_txn(1), _txn(2)], dict(PAYEES))
    assert write.stopped


def test_new_payee_is_spelled_one_way_and_remembered() -> None:
    payees = dict(PAYEES)
    with fake_ynab() as fake:
        fm.create_transactions([_txn(1, "Bakery"), _txn(2, "BAKERY")], payees)
        fm.create_scheduled(_scheduled(3, "bakery"), payees)
    assert [row["new_payee"] for row in fake.sent()[0]] == ["Bakery", "Bakery"]
    assert "--payee=p-new-Bakery" in fake.calls[-1][0], fake.calls[-1]


def test_scheduled_command() -> None:
    with fake_ynab() as fake:
        write = fm.create_scheduled(_scheduled(1), dict(PAYEES))
    assert fake.calls[0][0] == [
        "scheduled",
        "create",
        "--frequency=never",
        "--account=a-1",
        "--date=2027-01-05",
        "--outflow=113.07",
        "--memo=Imported by fastmail2ynab",
        "--payee=p-duke",
        "--uncategorized",
        "--yes",
    ], fake.calls[0][0]
    assert _statuses(write) == [("e1", "created", "s-op-2")]


def test_scheduled_timeout_warns_it_may_exist() -> None:
    lines: list[str] = []
    handler = logging.Handler()
    handler.emit = lambda record: lines.append(record.getMessage())  # type: ignore[method-assign]
    fm.log.addHandler(handler)
    try:
        with fake_ynab() as fake:
            fake.fail["scheduled create"] = OUTAGE
            write = fm.create_scheduled(_scheduled(1), dict(PAYEES))
    finally:
        fm.log.removeHandler(handler)
    assert write.stopped
    assert any("may have been created anyway" in line for line in lines), lines


def test_load_payees_leaves_out_internal_ones() -> None:
    with fake_ynab():
        assert fm.load_payees() == PAYEES


def test_secrets_stay_out_of_the_command() -> None:
    added = {name: "x" for name in (*fm.SECRET_NAMES, "VIRTUAL_ENV") if name not in os.environ}
    os.environ.update(added)
    try:
        with fake_ynab() as fake:
            fm.load_payees()
    finally:
        for name in added:
            del os.environ[name]
    [env] = fake.envs
    assert not {"FASTMAIL_TOKEN", "ANTHROPIC_API_KEY", "VIRTUAL_ENV"} & set(env)
    assert "PATH" in env


def _choose(merchant: str | None, matched: str | None = None) -> tuple[str, bool]:
    result = fm.ClassificationResult(score=10, merchant=merchant, matched_payee=matched)
    return fm.choose_payee(result, fm._payee_lookup([*PAYEES, "The Museum of " + "x" * 50]))


def test_choose_payee() -> None:
    assert _choose("Apple Store", "Apple") == ("Apple", False)
    assert _choose("DUKE  ENERGY") == ("Duke Energy", False)  # YNAB has it, Claude didn't say so
    assert _choose("Bakery") == ("Bakery", True)
    assert _choose("Bakery", "Invented Payee") == ("Bakery", True)
    assert _choose("Transfer : Savings") == ("Unknown", True)
    assert _choose(None) == ("Unknown", True)
    # An existing payee's long name is never cut; a new one is, with no trailing space.
    assert _choose(None, "The Museum of " + "x" * 50) == ("The Museum of " + "x" * 50, False)
    assert _choose("y" * 49 + " z") == ("y" * 49, True)


def test_old_payee_cache_is_dropped_and_markers_kept() -> None:
    real_db = fm.DB_PATH
    with tempfile.TemporaryDirectory() as tmp:
        fm.DB_PATH = Path(tmp) / "test.db"
        try:
            with sqlite3.connect(fm.DB_PATH) as conn:
                conn.execute("CREATE TABLE ynab_payees (payee_id TEXT PRIMARY KEY, name TEXT)")
                conn.execute("CREATE TABLE ynab_sync_state (key TEXT PRIMARY KEY, value TEXT)")
                conn.executemany(
                    "INSERT INTO ynab_sync_state VALUES (?, 'x')",
                    [("payees_server_knowledge",), ("cache_backfill_checklist_v2",)],
                )
            fm.init_db()
            fm.init_db()
            with sqlite3.connect(fm.DB_PATH) as conn:
                tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")}
                keys = [r[0] for r in conn.execute("SELECT key FROM ynab_sync_state")]
        finally:
            fm.DB_PATH = real_db
    assert "ynab_payees" not in tables
    assert keys == ["cache_backfill_checklist_v2"], keys


def _in_ynab(amount: int, payee: str, day: str = "2026-12-19", **extra) -> dict:
    """One row as `ynab tx list` gives it, typed by hand unless extra says otherwise."""
    row = {
        "date": day,
        "amount": amount,
        "payee_name": payee,
        "account_id": "a-1",
        "account_name": "YNAB Card",
        "transfer_account_id": None,
        "import_id": None,
        "matched_transaction_id": None,
    }
    return {**row, **extra}


def _in_schedule(amount: int, payee: str, day: str, **extra) -> dict:
    """One row as `ynab scheduled list` gives it."""
    row = _in_ynab(amount, payee, **extra)
    del row["date"], row["import_id"], row["matched_transaction_id"]
    return {**row, "date_next": day}


def test_load_existing_rows() -> None:
    with fake_ynab() as fake:
        fake.existing = [
            _in_ynab(-1000, "Apple"),
            _in_ynab(-2000, "Apple", import_id="recon-1"),
            _in_ynab(-3000, "Apple", matched_transaction_id="t-9"),
            _in_ynab(-4000, None),  # type: ignore[arg-type]  # YNAB allows a blank payee
        ]
        fake.scheduled = [
            _in_schedule(-5000, "Transfer : Savings", "2027-01-05", transfer_account_id="a-2")
        ]
        rows = fm.load_existing_rows(date(2026, 12, 10))
    assert fake.calls[0][0] == ["tx", "list", "--since=2026-12-10"]
    assert [r.can_absorb for r in rows] == [True, False, False, True, True, True]
    assert rows[3].payee == ""
    # A scheduled transfer is listed once, but it will touch both accounts.
    assert [(r.account_id, r.account, r.payee, r.amount) for r in rows[4:]] == [
        ("a-1", "YNAB Card", "Transfer : Savings", -5000),
        ("a-2", "Savings", "Transfer : YNAB Card", 5000),
    ]
    assert all(r.is_scheduled and r.is_transfer for r in rows[4:])


def test_separate_transaction_has_no_import_id() -> None:
    with fake_ynab() as fake:
        payees = dict(PAYEES)
        write = fm.create_separately(_txn(1, "Bakery", import_id=None), payees)
    [[row]] = fake.sent()
    assert "import_id" not in row, row
    assert (row["cleared"], row["approved"], row["uncategorized"]) == ("uncleared", False, True)
    assert _statuses(write) == [("e1", "created", "t-plain-op-2-1")]
    assert write.op_ids == ["op-2"]
    assert payees["Bakery"] == "p-new-Bakery"


def test_separate_transaction_timeout_warns_it_may_exist() -> None:
    lines: list[str] = []
    handler = logging.Handler()
    handler.emit = lambda record: lines.append(record.getMessage())  # type: ignore[method-assign]
    fm.log.addHandler(handler)
    try:
        with fake_ynab() as fake:
            fake.fail["tx create"] = OUTAGE
            write = fm.create_separately(_txn(1, import_id=None), dict(PAYEES))
    finally:
        fm.log.removeHandler(handler)
    assert _statuses(write) == [("e1", "unsent", None)] and write.stopped
    assert any("may have been created anyway" in line for line in lines), lines


def test_separate_transaction_refused_or_unconfirmed_is_a_failure() -> None:
    with fake_ynab() as fake:
        fake.bad.add("1.00")
        write = fm.create_separately(_txn(1, import_id=None), dict(PAYEES))
        assert _statuses(write) == [("e1", "failed", None)] and not write.stopped
        fake.bad.clear()
        fake.ops["op-lost"] = {"outcome": "created", "transactions": [], "missing": ["row 1"]}
        fake.fail["tx create"] = {"exit_code": 1, "message": "no answer", "op_id": "op-lost"}
        write = fm.create_separately(_txn(1, import_id=None), dict(PAYEES))
        assert _statuses(write) == [("e1", "failed", None)] and not write.stopped


def _run_import(
    fake: FakeYnab,
    merchants: list[str],
    select: Callable = lambda pending, rows: pending,
    amounts: dict[str, float] | None = None,
) -> tuple[list[str], list[str], list[str]]:
    """A whole run with everything but the ynab layer stubbed.

    The email dated 2026-12-20 for merchants[n] is for n + 1 dollars. select stands
    in for the review list. amounts replaces the amount of some emails.

    Returns (processed email IDs, archived email IDs, log lines).
    """
    emails = [
        fm.Email(f"m{i}", f"Receipt {i}", "a@shop.com", "2026-12-20T15:00:00Z", "x")
        for i in range(len(merchants))
    ]
    results = {
        e.id: fm.ClassificationResult(
            score=10, merchant=m, amount=1.0 + i, currency="USD", date="2026-12-20"
        )
        for i, (e, m) in enumerate(zip(emails, merchants, strict=True))
    }
    for email_id, amount in (amounts or {}).items():
        results[email_id].amount = amount
    archived: list[str] = []
    lines: list[str] = []
    handler = logging.Handler()
    handler.emit = lambda record: lines.append(record.getMessage())  # type: ignore[method-assign]
    stubs = {
        "ACCOUNTS": [fm.Account(name="Card", ynab_id="a-1", default=True)],
        "setup_logging": lambda run_id: None,
        "claude_preflight_or_exit": lambda: None,
        "check_api_health": lambda token: None,
        "fetch_recent_emails": lambda token: emails,
        "classify_email": lambda email, *_: results[email.id],
        "select_transactions_interactive": select,
        "archive_fastmail_emails": lambda token, ids: archived.extend(ids) or len(ids),
    }
    real = {name: getattr(fm, name) for name in [*stubs, "DB_PATH"]}
    with tempfile.TemporaryDirectory() as tmp:
        for name, stub in stubs.items():
            setattr(fm, name, stub)
        fm.DB_PATH = Path(tmp) / "test.db"
        fm.log.setLevel(logging.DEBUG)
        fm.log.addHandler(handler)
        try:
            fm._process_emails_impl(force=False)
            processed = [e.id for e in emails if fm.is_processed(e.id)]
        finally:
            fm.log.removeHandler(handler)
            for name, value in real.items():
                setattr(fm, name, value)
    return processed, archived, lines


def test_whole_run_marks_archives_and_prints_undo() -> None:
    with fake_ynab() as fake:
        processed, archived, lines = _run_import(fake, ["Apple", "Bakery"])
    assert processed == archived == ["m0", "m1"]
    assert "  ynab ops undo op-2" in lines, lines
    assert any("2 added, 0 already in YNAB" in line for line in lines), lines


def test_whole_run_leaves_unsent_and_bad_emails_for_next_time() -> None:
    with fake_ynab() as fake:
        fake.fail["tx create"] = OUTAGE
        processed, archived, lines = _run_import(fake, ["Apple", "Bakery"])
    assert processed == archived == []
    assert any("2 transaction(s) not imported" in line for line in lines), lines
    with fake_ynab() as fake:
        fake.bad.add("2.00")
        processed, archived, _ = _run_import(fake, ["Apple", "Bakery"])
    assert processed == archived == ["m0"]


def test_whole_run_starts_a_duplicate_unchecked() -> None:
    seen: dict[str, fm.ReviewRow] = {}

    def review(pending, rows):
        seen.update(rows)
        return [t for t in pending if not rows[t.email_id].likely_duplicate]

    with fake_ynab() as fake:
        fake.existing = [_in_ynab(-1000, "Apple", import_id="recon-1")]
        processed, archived, lines = _run_import(fake, ["Apple", "Bakery"], review)
    assert seen["m0"].duplicate == "already in YNAB: Dec 19, Apple, $1.00"
    assert seen["m0"].likely_duplicate and not seen["m1"].duplicate
    assert processed == ["m0", "m1"] and archived == ["m1"]
    assert any(line.startswith("1 likely duplicate(s)") for line in lines), lines
    assert any("Duplicate check: likely, left out: Apple" in line for line in lines), lines


def test_whole_run_keeps_a_lookalike_from_being_merged() -> None:
    with fake_ynab() as fake:
        # $1.00 has a hand-entered lookalike, $2.00 a scheduled one, and $3.00 none.
        fake.existing = [_in_ynab(-1000, "Duke Energy")]
        fake.scheduled = [_in_schedule(-2000, "Duke Energy", "2026-12-30")]
        processed, archived, lines = _run_import(fake, ["Apple", "Bakery", "Cafe"])
    assert processed == sorted(archived) == ["m0", "m1", "m2"]
    # The one with an import_id goes first; then the others, one per command.
    assert [[row["outflow"] for row in rows] for rows in fake.sent()] == [
        ["3.00"],
        ["1.00"],
        ["2.00"],
    ]
    assert ["import_id" in rows[0] for rows in fake.sent()] == [True, False, False]
    assert any("Keeping Apple separate" in line for line in lines), lines
    assert any("3 added" in line for line in lines), lines


def test_whole_run_stops_before_review_if_ynab_cannot_be_read() -> None:
    reviewed: list[bool] = []

    def review(pending, _rows):
        reviewed.append(True)
        return pending

    for command in ("tx list", "scheduled list"):
        with fake_ynab() as fake:
            fake.fail[command] = OUTAGE
            try:
                _run_import(fake, ["Apple"], review)
            except SystemExit as e:
                assert e.code == 1
            else:
                raise AssertionError(f"kept going after {command} failed")
        assert not reviewed and not fake.sent()


def test_an_absurd_amount_skips_one_email_not_the_run() -> None:
    for absurd in (float("inf"), float("nan"), 1e30, -1e30):
        with fake_ynab() as fake:
            processed, archived, lines = _run_import(
                fake, ["Apple", "Bakery"], amounts={"m0": absurd}
            )
        assert processed == ["m0", "m1"] and archived == ["m1"], absurd
        assert any("Impossible amount" in line for line in lines), lines


def test_window_never_starts_in_the_future() -> None:
    today = fm.local_today()
    for days, expected in ((60, today), (3, today - timedelta(days=7))):
        with fake_ynab() as fake:
            due = (today + timedelta(days=days)).isoformat()
            fm.load_existing_rows_or_exit([_txn(1, date=due, import_id=None, is_scheduled=True)])
        assert fake.calls[0][0][2] == f"--since={expected.isoformat()}"


def test_a_scheduled_lookalike_in_the_same_run_is_a_merge_risk() -> None:
    due = (fm.local_today() + timedelta(days=5)).isoformat()
    pending = [
        _txn(1, "Apple", 9.0, date=fm.local_today().isoformat()),
        _txn(2, "Duke Energy", 9.0, date=due, import_id=None, is_scheduled=True),
    ]
    risk = fm.merge_risk(pending[0], [fm._as_existing(pending[1], "Card")])
    assert risk is not None and risk.is_scheduled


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
