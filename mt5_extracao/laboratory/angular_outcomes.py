"""Leitura descritiva dos eventos angulares e preços de um relatório congelado."""
from datetime import datetime
from statistics import median

from . import angular


def describe(report):
    """Compara a direção do ângulo nos eventos com uma referência sem evento."""
    channels = {}
    for channel in report["channels"]:
        spec = angular.FEATURES.get(channel.get("feature"))
        if not spec or not channel.get("angular"):
            continue
        source, output = spec
        if source not in channels or output == "angle":
            channels[source] = channel["angular"]
    if not channels:
        return []

    times = [datetime.fromisoformat(value.replace("Z", "+00:00")) for value in report["times"]]
    closes = [price[3] for price in report["prices"]]
    blocks = []
    block = 0
    for index, time in enumerate(times):
        if index and (time - times[index - 1] != angular.STEP or time.date() != times[index - 1].date()):
            block += 1
        blocks.append(block)

    def direction(point):
        if not point or point["event"] is None:
            return None
        if point["event"] == 0:
            return "reference"
        return "up" if point["angle"] > 0 else "down" if point["angle"] < 0 else "flat"

    directions = {source: [direction(point) for point in points] for source, points in channels.items()}
    if len(channels) > 1:
        def combined(entries):
            if None in entries:
                return None
            events = [entry for entry in entries if entry != "reference"]
            if len(events) < 2:
                return None if events else "reference"
            return events[0] if len(set(events)) == 1 else "mixed"

        directions["coincident"] = [combined(entries) for entries in zip(*directions.values(), strict=True)]

    def metrics(samples, reversals):
        n = len(samples)
        return dict(n=n, median_return=median(samples) if n else None,
                    up_rate=sum(value > 0 for value in samples) / n if n else None,
                    reversal_n=len(reversals), reversal_rate=sum(reversals) / len(reversals) if reversals else None)

    output = []
    for horizon in (1, 4, 8):
        for source, signs in directions.items():
            categories = ("up", "down", "mixed", "flat", "reference") if source == "coincident" else ("up", "down", "flat", "reference")
            samples = {key: [] for key in categories}
            reversals = {key: [] for key in categories}
            for index, sign in enumerate(signs):
                future = index + horizon
                if sign is None or future >= len(times) or blocks[future] != blocks[index]:
                    continue
                price, later = closes[index], closes[future]
                if price is None or later is None or price <= 0 or later <= 0:
                    continue
                samples[sign].append(later / price - 1)
                past = index - horizon
                if past >= 0 and blocks[past] == blocks[index] and closes[past] and price != closes[past]:
                    reversals[sign].append((later - price) * (price - closes[past]) < 0)
            output.extend(dict(source=source, horizon=horizon, direction=sign, **metrics(samples[sign], reversals[sign]))
                          for sign in categories if sign != "flat" or samples[sign])
    return output
