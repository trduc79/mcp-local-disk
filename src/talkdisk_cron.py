"""Standard 5-field cron expressions (stdlib only), shared by DEV and PROD.

    minute  hour  day-of-month  month  day-of-week
    0-59    0-23  1-31          1-12   0-7 (0 and 7 = Sunday)

Supported per field: `*`, `5`, `1-5`, `*/15`, `10-50/10`, `1,15,30`, and names
(JAN-DEC, SUN-SAT). If both day-of-month and day-of-week are restricted, a day
matches when EITHER matches (standard Vixie cron behaviour).

Not supported on purpose: seconds/year fields, @macros (@daily ...), L, W, #, ?.
"""

import re
from datetime import datetime, timedelta

_FIELDS = (  # name, min, max
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day-of-month", 1, 31),
    ("month", 1, 12),
    ("day-of-week", 0, 7),
)
_NAMES = {
    3: {m: i + 1 for i, m in enumerate(
        ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"])},
    4: {d: i for i, d in enumerate(["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"])},
}


class CronError(ValueError):
    pass


def _value(tok, idx):
    name, lo, hi = _FIELDS[idx]
    up = tok.upper()
    if idx in _NAMES and up in _NAMES[idx]:
        return _NAMES[idx][up]
    if not re.fullmatch(r"\d+", tok):
        raise CronError("%s: %r is not a number" % (name, tok))
    v = int(tok)
    if not lo <= v <= hi:
        raise CronError("%s: %d out of range %d-%d" % (name, v, lo, hi))
    return v


def _parse_field(text, idx):
    name, lo, hi = _FIELDS[idx]
    values = set()
    for part in text.split(","):
        if not part:
            raise CronError("%s: empty list item in %r" % (name, text))
        rng, _, step_s = part.partition("/")
        step = 1
        if step_s:
            if not re.fullmatch(r"\d+", step_s) or int(step_s) == 0:
                raise CronError("%s: bad step %r" % (name, step_s))
            step = int(step_s)
        if rng == "*":
            start, end = lo, hi
        elif "-" in rng:
            a, _, b = rng.partition("-")
            start, end = _value(a, idx), _value(b, idx)
            if start > end:
                raise CronError("%s: range %r goes backwards" % (name, rng))
        else:
            start = _value(rng, idx)
            end = hi if step_s else start  # "5/15" means 5,20,35,50
        values.update(range(start, end + 1, step))
    if idx == 4 and 7 in values:  # 7 is Sunday too
        values.discard(7)
        values.add(0)
    return frozenset(values), text.strip() != "*"


class Cron:
    def __init__(self, expr):
        if not isinstance(expr, str):
            raise CronError("cron expression must be a string")
        parts = expr.split()
        if len(parts) != 5:
            raise CronError("cron expression needs exactly 5 fields "
                            "(minute hour day-of-month month day-of-week), got %d: %r"
                            % (len(parts), expr))
        self.expr = " ".join(parts)
        parsed = [_parse_field(p, i) for i, p in enumerate(parts)]
        (self.minutes, _), (self.hours, _), (self.doms, self.dom_restricted), \
            (self.months, _), (self.dows, self.dow_restricted) = parsed

    def matches(self, dt):
        if dt.minute not in self.minutes or dt.hour not in self.hours or dt.month not in self.months:
            return False
        dom_ok = dt.day in self.doms
        dow_ok = (dt.isoweekday() % 7) in self.dows  # Monday=1 ... Sunday=0
        if self.dom_restricted and self.dow_restricted:
            return dom_ok or dow_ok
        return dom_ok and dow_ok

    def next_after(self, dt, limit_days=366 * 5):
        """First matching minute strictly after `dt` (same tz-awareness as dt)."""
        t = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
        end = t + timedelta(days=limit_days)
        while t < end:
            if t.month not in self.months:
                # jump to the first day of next month
                t = (t.replace(day=1, hour=0, minute=0) + timedelta(days=32)).replace(day=1)
                continue
            if not self._day_ok(t):
                t = t.replace(hour=0, minute=0) + timedelta(days=1)
                continue
            if t.hour not in self.hours:
                t = t.replace(minute=0) + timedelta(hours=1)
                continue
            if t.minute in self.minutes:
                return t
            t += timedelta(minutes=1)
        raise CronError("%r never matches within %d days" % (self.expr, limit_days))

    def _day_ok(self, t):
        dom_ok = t.day in self.doms
        dow_ok = (t.isoweekday() % 7) in self.dows
        if self.dom_restricted and self.dow_restricted:
            return dom_ok or dow_ok
        return dom_ok and dow_ok


def validate(expr):
    """Raise CronError if invalid or never fires; return the normalised expression."""
    c = Cron(expr)
    c.next_after(datetime(2000, 1, 1))
    return c.expr
