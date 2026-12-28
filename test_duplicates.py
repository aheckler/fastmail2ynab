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
"""Tests for the duplicate check and the protection against YNAB's own merging.

- `find_duplicates` decides which rows start unchecked, and which get a note.
- `merge_risk` decides which transactions go to YNAB without an import_id.

Both are pure functions, so nothing here touches YNAB.

Run with:  uv run test_duplicates.py
"""

from datetime import date, timedelta

import fastmail2ynab as fm

DAY = date(2026, 12, 20)


def _old(amount: int = -12340, payee: str = "Corner Market", days: int = 0, **extra):
    """A transaction already in YNAB, `days` after DAY."""
    row = fm.ExistingRow(
        date=DAY + timedelta(days=days),
        amount=amount,
        payee=payee,
        account_id="a-1",
        account="YNAB Card",
        is_transfer=False,
        is_scheduled=False,
        can_absorb=True,
    )
    return row._replace(**extra)


def _new(n: int = 1, amount: float = 12.34, payee: str = "Corner Market", **extra):
    fields = {
        "email_id": f"e{n}",
        "account_id": "a-1",
        "amount": amount,
        "date": DAY.isoformat(),
        "payee_name": payee,
        "memo": "",
        "import_id": f"imp-{n}",
        "is_inflow": False,
    }
    return fm.PendingTransaction(**{**fields, **extra})


def _find(pending, existing=(), **row_extra: dict) -> dict[str, fm.DuplicateMatch]:
    """find_duplicates with review rows made to match. row_extra: e1={"flagged": True}."""
    rows = {
        t.email_id: fm.ReviewRow(
            date=t.date,
            payee=t.payee_name,
            amount=t.amount,
            is_inflow=t.is_inflow,
            score=10,
            account="Card",
            sender_domain="shop.com",
            flagged=False,
        )._replace(**row_extra.get(t.email_id, {}))
        for t in pending
    }
    return fm.find_duplicates(list(pending), rows, list(existing))


def _likely(pending, existing=(), **row_extra: dict) -> list[str]:
    return sorted(e for e, m in _find(pending, existing, **row_extra).items() if m.likely)


def test_same_amount_payee_and_account_is_likely() -> None:
    match = _find([_new()], [_old(days=-1)])["e1"]
    assert match == ("already in YNAB: Dec 19, Corner Market, $12.34", True), match
    assert _likely([_new(payee="CORNER market")], [_old()]) == ["e1"]


def test_window_is_ten_days_either_way() -> None:
    for days in (-10, 10):
        assert _likely([_new()], [_old(days=days)]) == ["e1"], days
    for days in (-11, 11):
        assert _find([_new()], [_old(days=days)]) == {}, days


def test_a_different_payee_or_account_only_gets_a_note() -> None:
    for old in (_old(payee="Gas Station"), _old(payee=""), _old(account_id="a-2")):
        match = _find([_new()], [old])["e1"]
        assert not match.likely, old
        assert match.reason.startswith("same amount in YNAB: Dec 20, "), match
        assert match.reason.endswith("$12.34, YNAB Card"), match
    assert "no payee" in _find([_new()], [_old(payee="")])["e1"].reason


def test_other_amounts_and_directions_do_not_match() -> None:
    assert _find([_new()], [_old(amount=-12350), _old(amount=12340)]) == {}
    assert _likely([_new(is_inflow=True)], [_old(amount=12340)]) == ["e1"]


def test_transfer_matches_in_either_direction_on_the_same_account() -> None:
    transfer = _old(payee="Transfer : Checking", is_transfer=True)
    for amount in (12340, -12340):
        assert _likely([_new(payee="Card Bank")], [transfer._replace(amount=amount)]) == ["e1"]
    other_side = transfer._replace(account_id="a-2")
    assert _likely([_new(payee="Card Bank")], [other_side]) == []


def test_scheduled_transactions_count() -> None:
    match = _find([_new()], [_old(days=3, is_scheduled=True)])["e1"]
    assert match == ("scheduled in YNAB: Dec 23, Corner Market, $12.34", True), match
    note = _find([_new()], [_old(payee="Gym", is_scheduled=True)])["e1"]
    assert note.reason.startswith("same amount scheduled in YNAB: ") and not note.likely


def test_a_likely_match_beats_a_closer_possible_one() -> None:
    existing = [_old(payee="Gas Station"), _old(days=-9), _old(days=4)]
    match = _find([_new()], existing)["e1"]
    assert match.likely and "Dec 24" in match.reason, match


def test_two_emails_in_one_run_keep_the_first() -> None:
    pending = [_new(1), _new(2, date="2026-12-21"), _new(3, amount=5.0)]
    matches = _find(pending)
    assert list(matches) == ["e2"]
    assert matches["e2"] == ("same as another row here: Dec 20, Corner Market, $12.34", True)


def test_two_emails_in_one_run_keep_the_known_payee() -> None:
    pending = [_new(1), _new(2, payee="corner market")]
    assert _likely(pending, e1={"new_payee": True}) == ["e1"]


def test_same_amount_on_two_accounts_is_two_transactions() -> None:
    pending = [_new(1, 1.0, "Employer"), _new(2, 1.0, "Employer", account_id="a-2")]
    assert _find(pending) == {}


def test_when_ynab_has_it_neither_copy_is_kept() -> None:
    assert _likely([_new(1), _new(2)], [_old()]) == ["e1", "e2"]


def test_a_possible_injection_is_never_the_copy_to_keep() -> None:
    assert _likely([_new(1), _new(2)], e1={"flagged": True}) == []


def test_merge_risk_ignores_the_payee_and_counts_transfers() -> None:
    for old in (
        _old(),
        _old(payee="Gas Station"),
        _old(payee="Transfer : Checking", is_transfer=True),
        _old(payee="Gym", is_scheduled=True),
        _old(days=-10),
        _old(days=10),
    ):
        assert fm.merge_risk(_new(), [old]) == old


def test_merge_risk_needs_a_plain_match() -> None:
    for old in (
        _old(can_absorb=False),
        _old(account_id="a-2"),
        _old(amount=12340),
        _old(amount=-12350),
        _old(days=-11),
        _old(days=11),
    ):
        assert fm.merge_risk(_new(), [old]) is None, old


def main() -> None:
    tests = [fn for name, fn in globals().items() if name.startswith("test_") and callable(fn)]
    for test in tests:
        test()
        print(f"PASS  {test.__name__}")
    print(f"\nAll {len(tests)} test(s) passed.")


if __name__ == "__main__":
    main()
