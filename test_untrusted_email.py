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
"""Tests for the code-side checks that back up the classifier on untrusted email.

Any sender can put an email in the inbox, so the review step and the payee
choice must not take Claude's word for everything:

- `_validated_payee` keeps matched_payee only if it names a real YNAB payee.
- The review list shows the sender's domain, flags a possible injection, and
  prints no escape codes from an email.
- `contains_instructions_to_ai` survives the classification cache round trip.

The cache test points DB_PATH at a scratch file, so the real database is
never touched.

Run with:  uv run test_untrusted_email.py
"""

import tempfile
from pathlib import Path

import fastmail2ynab as fm

PAYEES = ["Apple", "Duke Energy", "eBay", "EBay Motors"]


def test_payee_exact_match_is_kept() -> None:
    lookup = fm._payee_lookup(PAYEES)
    assert fm._validated_payee("Apple", lookup) == "Apple"
    assert fm._validated_payee("eBay", lookup) == "eBay"


def test_payee_case_mismatch_returns_ynab_spelling() -> None:
    lookup = fm._payee_lookup(PAYEES)
    assert fm._validated_payee("duke energy", lookup) == "Duke Energy"
    assert fm._validated_payee("APPLE", lookup) == "Apple"


def test_invented_payee_is_dropped() -> None:
    lookup = fm._payee_lookup(PAYEES)
    assert fm._validated_payee("Apple Secure Billing", lookup) is None
    assert fm._validated_payee("", lookup) is None
    assert fm._validated_payee(None, lookup) is None


def test_sender_domain() -> None:
    assert fm.sender_domain("billing@Apple-Secure-Verify.xyz") == "apple-secure-verify.xyz"
    assert fm.sender_domain("unknown") == "unknown"
    assert fm.sender_domain("") == "unknown"


def _row(flagged: bool, new_payee: bool = False) -> fm.ReviewRow:
    return fm.ReviewRow(
        date="2026-11-27",
        payee="Apple",
        amount=499.0,
        is_inflow=False,
        score=10,
        account="Fidelity Card",
        sender_domain="apple-secure-verify.xyz",
        flagged=flagged,
        new_payee=new_payee,
    )


def _title(row: fm.ReviewRow, width: int = 120) -> str:
    columns = fm._fit_columns([row], width - fm.REVIEW_INDENT - 1, show_sender=True)
    return "".join(text for _, text in fm._review_title(row, columns, width))


def test_review_row_shows_sender_at_any_width() -> None:
    title = _title(_row(flagged=False))
    assert "\n" not in title and title.endswith("apple-secure-verify.xyz"), title
    assert "-$499.00" in title and "Fidelity Card" in title, title
    assert "from apple-secure-verify.xyz" in _title(_row(flagged=False), width=50)


def test_long_sender_keeps_the_registered_domain() -> None:
    row = _row(flagged=False)._replace(sender_domain="apple.com.id.receipts.secure-verify.xyz")
    title = _title(row)
    assert "secure-verify.xyz" in title and "apple.com.id" not in title, title


def test_review_row_flags_injection() -> None:
    assert fm.INJECTION_NOTE in _title(_row(flagged=True))
    assert "injection" not in _title(_row(flagged=False))


def test_review_row_marks_a_new_payee() -> None:
    assert "new payee" in _title(_row(flagged=False, new_payee=True))
    assert "new payee" not in _title(_row(flagged=False))


def test_review_row_names_a_lookalike() -> None:
    row = _row(flagged=False)._replace(duplicate="already in YNAB: Nov 26, Apple")
    _, second = _title(row).split("\n")
    assert second.strip() == "already in YNAB: Nov 26, Apple"


def test_escape_codes_never_reach_the_screen() -> None:
    row = _row(flagged=False)._replace(payee="Ap\x1b[2Jple\u202e", duplicate="x\x1b[8my")
    assert "\x1b" not in _title(row) and "\u202e" not in _title(row)


def test_flag_survives_cache_round_trip() -> None:
    real_db = fm.DB_PATH
    with tempfile.TemporaryDirectory() as tmp:
        fm.DB_PATH = Path(tmp) / "test.db"
        try:
            fm.init_db()
            checklist = {key: weight > 0 for key, weight in fm.CHECKLIST_WEIGHTS.items()}
            for email_id, flagged in (("flagged", True), ("clean", False)):
                fm.cache_classification(
                    email_id,
                    fm.ClassificationResult(
                        score=10, checklist=checklist, contains_instructions_to_ai=flagged
                    ),
                )
                cached = fm.get_cached_classification(email_id)
                assert cached is not None, email_id
                assert cached.contains_instructions_to_ai is flagged, (email_id, cached)
        finally:
            fm.DB_PATH = real_db


def main() -> None:
    tests = [
        test_payee_exact_match_is_kept,
        test_payee_case_mismatch_returns_ynab_spelling,
        test_invented_payee_is_dropped,
        test_sender_domain,
        test_review_row_shows_sender_at_any_width,
        test_long_sender_keeps_the_registered_domain,
        test_review_row_flags_injection,
        test_review_row_marks_a_new_payee,
        test_review_row_names_a_lookalike,
        test_escape_codes_never_reach_the_screen,
        test_flag_survives_cache_round_trip,
    ]
    for test in tests:
        test()
        print(f"PASS  {test.__name__}")
    print(f"\nAll {len(tests)} test(s) passed.")


if __name__ == "__main__":
    main()
