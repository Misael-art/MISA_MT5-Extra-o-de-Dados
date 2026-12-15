"""Calendário de entrada de robots/input_presets.py (Extração 760f466).

A linha Plus compartilha a representação, a validação e a âncora de um intervalo noturno.
Quem chama informa o relógio da respectiva fonte.
"""
from dataclasses import dataclass
from datetime import timedelta


@dataclass(frozen=True)
class EntryCalendar:
    ranges: tuple
    weekdays: tuple
    month_days: tuple

    @classmethod
    def from_dict(cls, data):
        try:
            windows = tuple(tuple(pair) for pair in data["ranges"])
            weekdays, days = map(tuple, (data["weekdays"], data["month_days"]))
            if (not 1 <= len(windows) <= 24 or any(len(pair) != 2 for pair in windows)
                    or any(type(x) is not int or not 0 <= x < 1440 for pair in windows for x in pair)
                    or any(a == b for a, b in windows) and len(windows) != 1
                    or not weekdays or any(type(x) is not int or not 0 <= x <= 6 for x in weekdays)
                    or not days or any(type(x) is not int or not 1 <= x <= 31 for x in days)):
                raise ValueError
        except (TypeError, KeyError, ValueError) as error:
            raise ValueError("Confira as faixas de entrada, os dias da semana e os dias de 1 a 31.") from error
        return cls(tuple(sorted(set(windows))), tuple(sorted(set(weekdays))), tuple(sorted(set(days))))

    def to_dict(self):
        return dict(ranges=[list(window) for window in self.ranges], weekdays=list(self.weekdays),
                    month_days=list(self.month_days))

    def allows(self, stamp):
        minute = stamp.hour * 60 + stamp.minute
        for start, end in self.ranges:
            if not (start == end or start <= minute < end or start > end and (minute >= start or minute < end)):
                continue
            anchor = stamp - timedelta(days=1) if start > end and minute < end else stamp
            if anchor.weekday() in self.weekdays and anchor.day in self.month_days:
                return True
        return False
