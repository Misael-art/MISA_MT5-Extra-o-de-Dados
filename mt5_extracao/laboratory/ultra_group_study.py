"""Projeta a primeira intenção observada por responsável e abertura de barra.

A origem são livros individuais. Só o passe conjunto observa a nova trajetória do motor.
"""
from collections import Counter

from ..composition import ultra_groups
from ..experiments.schema import digest
from ..timeframes import parse


class Selection:
    def __init__(self, catalogue, magic_base, alternatives=None):
        root = catalogue["plan_sha256"]
        self.routes, self.assigned = ultra_groups.group(catalogue["routes"], root, magic_base)
        interval = parse(catalogue["timeframe"])
        if not interval or not interval.minutes or 1440 % interval.minutes:
            raise ValueError("O grupo requer barras que dividam o dia do servidor.")
        self.width = interval.minutes * 60_000
        self.catalogue = root
        self.rows = {}
        self.previous = None
        self.alternatives = alternatives
        self.suppressed = Counter()
        self.total = 0

    def add(self, i, trades):
        owner = self.assigned[i]
        self.previous = digest([self.previous, i, trades])
        for row in trades:
            if row["owner"] != i:
                raise ValueError("Livro de uma condição diferente.")
            self.total += 1
            key = owner, row["entry_msc"] // self.width
            if key in self.rows:
                if self.alternatives is not None and key not in self.alternatives:
                    self.alternatives[key] = dict(row, owner=owner, condition=i)
                if self.rows[key]["condition"] >= i or "pool" not in self.routes[owner]:
                    raise ValueError("Entrada repetida dentro da mesma barra da condição.")
                self.suppressed[str(owner)] += 1
                continue
            self.rows[key] = dict(row, owner=owner, condition=i)

    def summary(self):
        return dict(rule=ultra_groups.RULE, catalogue=self.catalogue, origins=len(self.assigned),
                    owners=len(self.routes), all_entries=self.total, unique=len(self.rows),
                    first_in_bar=dict(self.suppressed), original_books=self.previous)
