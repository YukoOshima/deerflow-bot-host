"""Five-field cron expressions in UTC: numbers, `*`, ranges, lists and steps. No names, macros, seconds or time zones."""
import re
from calendar import monthrange
from dataclasses import dataclass
from datetime import UTC, date, datetime

FIELDS = (('minute', 0, 59), ('hour', 0, 23), ('day of month', 1, 31), ('month', 1, 12), ('day of week', 0, 6))
MAX_LENGTH = 256
HORIZON_MONTHS = 40 * 12
ITEM = re.compile('(?:[*]|([0-9]{1,2})(?:-([0-9]{1,2}))?)(?:/([0-9]{1,2}))?')


def _values(field, name, low, high):
    found = set()
    for item in field.split(','):
        match = ITEM.fullmatch(item)
        if not match:
            raise ValueError(f'bad cron {name}: expected numbers, *, ranges, lists or steps')
        first, last, step = match.groups()
        start, stop = (low, high) if first is None else (int(first), int(last or first))
        if not low <= start <= stop <= (7 if name == 'day of week' else high):
            raise ValueError(f'bad cron {name}: a value or range is out of bounds')
        if step is not None and not 1 <= int(step) <= stop - start:
            raise ValueError(f'bad cron {name}: a step needs a range that is at least as wide')
        found.update(range(start, stop + 1, int(step or 1)))
    return found


@dataclass(frozen=True)
class Cron:
    expression: str
    minutes: tuple
    hours: tuple
    days: frozenset
    months: frozenset
    weekdays: frozenset
    either_day: bool

    def _on(self, day):
        in_month, in_week = day.day in self.days, day.isoweekday() % 7 in self.weekdays
        return in_month or in_week if self.either_day else in_month and in_week

    def following(self, moment):
        """The first match after `moment`, in epoch seconds.

        The search goes by month and day and ends after 40 years, the longest gap of any date that exists: a February 29
        on a given weekday, across a century without a leap year.
        """
        start = datetime.fromtimestamp(moment // 60 * 60 + 60, UTC)
        for offset in range(HORIZON_MONTHS + 1):
            year, month = divmod(start.year * 12 + start.month - 1 + offset, 12)
            if month + 1 not in self.months:
                continue
            for number in range(1 if offset else start.day, monthrange(year, month + 1)[1] + 1):
                day = date(year, month + 1, number)
                if not self._on(day):
                    continue
                earliest = (start.hour, start.minute) if day == start.date() else (0, 0)
                for hour in self.hours:
                    for minute in self.minutes:
                        if (hour, minute) >= earliest:
                            return int(datetime(year, month + 1, number, hour, minute, tzinfo=UTC).timestamp())
        raise ValueError('the cron expression matches no date')


def parse(expression):
    if not isinstance(expression, str) or len(expression) > MAX_LENGTH:
        raise ValueError(f'a cron expression is text of at most {MAX_LENGTH} characters')
    fields = expression.split()
    if len(fields) != len(FIELDS):
        raise ValueError('a cron expression has five fields: minute, hour, day of month, month and day of week')
    minutes, hours, days, months, weekdays = (_values(field, *bounds) for field, bounds in zip(fields, FIELDS))
    return Cron(' '.join(fields), tuple(sorted(minutes)), tuple(sorted(hours)), frozenset(days), frozenset(months),
                frozenset(number % 7 for number in weekdays), not fields[2].startswith('*') and not fields[4].startswith('*'))


def timestamp(due):
    return datetime.fromtimestamp(due, UTC).strftime('%Y-%m-%dT%H:%MZ')
