"""Comparação de resultados já medidos. Não inicia testes, não altera a carteira."""
from datetime import date

from .comparison_sources import INVALID, events, sources
from .comparison_stats import LIMIT, MOMENTS, boundaries, day, require, series
from .studies import StudyError


def catalog(db, config_path, config=None):
    items = {}
    skipped = 0
    for item, _ in sources(db, config_path, None, config):
        if item is None:
            skipped += 1
            continue
        key = item["id"]
        items[key] = {k: v for k, v in item.items() if k != "net"}
    return dict(items=list(items.values()), skipped=skipped, limit=LIMIT, moments=MOMENTS)


def _legacy(item, row, ranges, side):
    """Um diagnóstico diário antigo só permite a leitura do ciclo integral."""
    require(not side, "O diagnóstico antigo não discriminou o lado de cada ciclo. Use ambos os lados.")
    saved = dict(count=row["cycles"], net=row["net"]/100 if row["cycles"] else None,
                 rate=row["win_rate"], pf=row["pf"], dd=row["dd"]/100 if row["cycles"] else None,
                 no_loss=not row["losses"] and row["wins"] > 0)
    return dict(id=item["id"], side=0, basis="intraciclo", totals=saved,
                points=[dict(saved, partial=a != b) if a <= day(item["start"]) <= b else None for a,b in ranges])


def compare(db, config_path, body, config=None):
    require(isinstance(body, dict) and set(body) == {"runs", "start", "end", "interval"},
            "Confira a seleção e o período.")
    runs = body["runs"]
    require(isinstance(runs, list) and 1 <= len(runs) <= LIMIT, f"Selecione de 1 a {LIMIT} séries.")
    for r in runs:
        require(isinstance(r, dict) and set(r) == {"id", "side"} and type(r["id"]) is str and
                1 < len(r["id"]) < 240 and ":" in r["id"] and type(r["side"]) is int and r["side"] in (-1, 0, 1))
    keys = {r["id"] for r in runs}
    require(len({(r["id"], r["side"]) for r in runs}) == len(runs), "A mesma série já está selecionada.")
    try:
        matches = {item["id"]: (item, raw) for item, raw in sources(db, config_path, keys, config)
                   if item and item["id"] in keys}
        require(keys == set(matches), "Uma execução mudou ou não está mais disponível. Atualize a lista.")
        currencies = {item["currency"] for item, _ in matches.values()}
        require(len(currencies) == 1, "Escolha execuções com a mesma moeda. O comparador não faz conversão.")
        start, end = (date.fromisoformat(body[k]) for k in ("start", "end"))
        ranges = boundaries(start, end, body["interval"])
        results = []
        books = {}
        for r in runs:
            key, side = r["id"], r["side"]
            item, raw = matches[key]
            require(start <= day(item["end"]) and end >= day(item["start"]),
                    "O período não intercepta todas as séries. Ajuste as datas ou a seleção.")
            if key.startswith("ultra:") and "closed_cycles" not in raw:
                result = _legacy(item, raw, ranges, side)
            else:
                if key not in books:
                    books[key] = events(db, item, raw)
                result = series(item, books[key], ranges, side)
                if key.startswith("ultra:") and "dd" in raw and not side and result["totals"]["count"]:
                    result["totals"]["dd"] = raw["dd"]/100
                    result["basis"] = "intraciclo"
                    for point in result["points"]:
                        if point and point["count"]:
                            point["dd"] = raw["dd"]/100
            results.append(result)
        return dict(currency=currencies.pop(), series=results,
                    periods=[dict(start=a.isoformat(), end=b.isoformat()) for a,b in ranges])
    except StudyError:
        raise
    except INVALID as error:
        raise StudyError("comparacao_invalida", "Confira as datas e os registros originais da comparação.") from error
