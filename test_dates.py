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
"""Dates are local, not UTC.

YNAB dates mean the day where you are, and the ynab command refuses a
transaction dated after today. In UTC, an evening in Indiana is already
tomorrow, so UTC dates would misdate evening emails and break evening runs.

Run with:  uv run test_dates.py
"""

import os
import time
from datetime import UTC, datetime

import fastmail2ynab as fm


class FakeDatetime(datetime):
    """datetime whose now() is a fixed moment."""

    moment = datetime(2026, 1, 1, tzinfo=UTC)

    @classmethod
    def now(cls, tz=None):
        return cls.moment.astimezone(tz) if tz else cls.moment.astimezone().replace(tzinfo=None)


def _at(moment: str) -> None:
    FakeDatetime.moment = datetime.fromisoformat(moment)


def test_evening_email_keeps_its_local_date() -> None:
    _at("2026-12-28T15:00:00+00:00")
    # 9:17 PM on December 27 in Indiana (winter, UTC-5)
    assert fm.validate_transaction_date(None, "2026-12-28T02:17:00Z") == ("2026-12-27", False)
    # 8:30 PM on July 4 (summer, UTC-4), then 7:30 PM
    assert fm.validate_transaction_date(None, "2026-07-05T00:30:00Z") == ("2026-07-04", False)
    assert fm.validate_transaction_date(None, "2026-07-04T23:30:00Z") == ("2026-07-04", False)


def test_daytime_email_is_unchanged() -> None:
    _at("2026-12-28T15:00:00+00:00")
    assert fm.validate_transaction_date(None, "2026-12-27T15:00:00Z") == ("2026-12-27", False)


def test_evening_run_uses_the_local_today() -> None:
    for moment, today, tomorrow in (
        ("2026-12-28T02:00:00+00:00", "2026-12-27", "2026-12-28"),  # 9 PM in winter
        ("2026-07-05T01:00:00+00:00", "2026-07-04", "2026-07-05"),  # 9 PM in summer
    ):
        _at(moment)
        assert fm.local_today().isoformat() == today
        assert fm.validate_transaction_date(today, moment) == (today, False)
        assert fm.validate_transaction_date(tomorrow, moment) == (tomorrow, True)
        # An email that just arrived is never dated in the future.
        assert fm.validate_transaction_date(None, moment) == (today, False)


def test_received_date_is_local() -> None:
    for received_at, expected in (
        ("2026-12-28T02:17:00Z", "2026-12-27"),  # 9:17 PM the day before, in winter
        ("2026-07-05T00:30:00Z", "2026-07-04"),  # 8:30 PM the day before, in summer
        ("2026-12-01T15:00:00Z", "2026-12-01"),
    ):
        received = fm.received_date(received_at)
        assert received is not None and received.isoformat() == expected, received
    for bad in ("", "garbage", None):
        assert fm.received_date(bad) is None, bad  # type: ignore[arg-type]


def test_unusable_dates_fall_back_to_the_email() -> None:
    _at("2026-12-28T15:00:00+00:00")
    for bad in ("not a date", "2015-01-01", "2028-01-01"):
        assert fm.validate_transaction_date(bad, "2026-12-27T15:00:00Z") == ("2026-12-27", False)
    assert fm.validate_transaction_date(None, "garbage") == (None, False)


def main() -> None:
    real_datetime, real_tz = fm.datetime, os.environ.get("TZ")
    os.environ["TZ"] = "America/Indiana/Indianapolis"
    time.tzset()
    fm.datetime = FakeDatetime  # type: ignore[misc]
    try:
        for test in (
            test_evening_email_keeps_its_local_date,
            test_daytime_email_is_unchanged,
            test_evening_run_uses_the_local_today,
            test_received_date_is_local,
            test_unusable_dates_fall_back_to_the_email,
        ):
            test()
            print(f"PASS  {test.__name__}")
    finally:
        fm.datetime = real_datetime  # type: ignore[misc]
        os.environ.pop("TZ") if real_tz is None else os.environ.update(TZ=real_tz)
        time.tzset()
    print("\nAll tests passed.")


if __name__ == "__main__":
    main()
