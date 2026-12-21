"""Operar em leitura no MT5 Plus: o histórico do dia das operações gravadas da conta.

O histórico vem dos fatos nativos da conta já gravados (``collector.account_facts``, sincronizados em Performance) e da
mesma projeção de operações de Performance e Calendário (``collector.projection.operations``). "Do dia" é o dia do
servidor: o MT5 grava o horário do servidor como se fosse UTC, então o início do dia é calculado com o relógio
declarado em ``[APP] broker_utc_offset`` (sem ele, UTC, e a resposta diz isso). Nada aqui envia, altera ou cancela
ordens; a boleta chega com o executor MQL5 sobre a Safety (F6).
"""
import time


def server_day_start(config, now=None):
    """(início do dia do servidor em epoch "servidor como UTC", horas de diferença declaradas ou None)."""
    raw = (config.get("APP", "broker_utc_offset", fallback="") if config is not None else "").strip()
    try:
        offset = float(raw) if raw else None
    except ValueError:
        offset = None
    if offset is not None and not -14 <= offset <= 14:
        offset = None
    server_now = (time.time() if now is None else now) + (offset or 0.0) * 3600
    return int(server_now // 86400 * 86400), offset


def day_history(config, facts: dict, now=None) -> dict:
    """Operações com entrada ou saída no dia do servidor, como na lista de operações de Performance."""
    from mt5_extracao.collector import projection
    start, offset = server_day_start(config, now)
    ops = projection.operations(facts["deals"])
    today = [o for o in ops if (o.get("exit_time") or 0) >= start or (o.get("entry_time") or 0) >= start]
    today.sort(key=lambda o: (o.get("exit_time") or o.get("entry_time") or 0), reverse=True)
    closed = [o for o in today if o.get("net") is not None]
    return {"account": facts["account"], "day_start": start, "broker_utc_offset": offset,
            "clock_note": None if offset is not None else "Relógio do servidor não declarado ([APP] broker_utc_offset): "
                                                          "o dia foi contado em UTC.",
            "operations": today, "deals": len(facts["deals"]),
            "totals": {"operations": len(today), "closed": len(closed), "open": sum(o["status"] == projection.OPEN for o in today),
                       "net": round(sum(o["net"] for o in closed), 10) if closed else 0.0}}
