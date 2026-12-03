from datetime import datetime as D

import pytest

from talkdisk_cron import Cron, CronError, validate

T = D(2026, 12, 3, 10, 7)  # a Thursday


@pytest.mark.parametrize("expr,want", [
    ("*/15 * * * *", D(2026, 12, 3, 10, 15)),
    ("0 9 * * MON-FRI", D(2026, 12, 4, 9, 0)),
    ("30 2 1 * *", D(2027, 1, 1, 2, 30)),
    ("0 0 * * 0", D(2026, 12, 6, 0, 0)),
    ("0 0 * * 7", D(2026, 12, 6, 0, 0)),
    ("0 12 15 * FRI", D(2026, 12, 4, 12, 0)),        # day-of-month OR day-of-week
    ("5/20 * * * *", D(2026, 12, 3, 10, 25)),
    ("0 0 29 2 *", D(2028, 2, 29, 0, 0)),
    ("0 8-18/2 * * *", D(2026, 12, 3, 12, 0)),
    ("0 0 1 jan,jul *", D(2027, 1, 1, 0, 0)),
    ("59 23 31 12 *", D(2026, 12, 31, 23, 59)),
])
def test_next_after(expr, want):
    assert Cron(expr).next_after(T) == want


def test_matches():
    c = Cron("0 9 * * 1-5")
    assert c.matches(D(2026, 12, 3, 9, 0)) and not c.matches(D(2026, 12, 5, 9, 0))


@pytest.mark.parametrize("expr", ["* * * *", "* * * * * *", "@daily", "60 * * * *", "* 24 * * *",
                                  "0 0 0 * *", "*/0 * * * *", "5-1 * * * *", "0 0 30 2 *", "a * * * *",
                                  "1,,2 * * * *", "0 0 L * *", "0 0 ? * *"])
def test_rejected(expr):
    with pytest.raises(CronError):
        validate(expr)
