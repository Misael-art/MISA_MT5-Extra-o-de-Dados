"""Evidência local de uso anterior. Uma exposição desconhecida não é classificada como inédita."""
import json

import pandas as pd
from sqlalchemy import inspect, text


def _cross(first, last, window):
    try:
        a, b = pd.Timestamp(first), pd.Timestamp(last)
        if pd.isna(a) or pd.isna(b) or b < a:
            return True
        # Uma série diária pode conter o fechamento da tarde. Comparar datas
        # inteiras também impede contornar a proteção trocando apenas o TF.
        return a.date() <= pd.Timestamp(window["last"]).date() and pd.Timestamp(window["first"]).date() <= b.date()
    except (ValueError, TypeError, OverflowError):
        return True


def ensure_unseen(conn, symbol, windows, *, own=None, manifests=(), include_own=True):
    """Inspeção conservadora dos registros disponíveis na origem local, em qualquer resolução."""
    tables = set(inspect(conn).get_table_names())

    def check(first, last, reason):
        for role, window in windows.items():
            if _cross(first, last, window):
                prefix = "confirmação" if role == "validation" else "reserva"
                raise ValueError(f"Janela de {prefix} já exposta a {reason}. Separe datas inéditas.")

    for name in ("_robot_runs", "_strategy_validation"):
        if name in tables:
            rows = conn.execute(text(f"SELECT DISTINCT data_start,data_end FROM {name} WHERE symbol=:s"),
                                dict(s=symbol))
            for first, last in rows:
                check(first, last, "teste ou validação")
    if "_strategy_verdicts" in tables:
        for raw in conn.execute(text("SELECT payload_json FROM _strategy_verdicts WHERE symbol=:s AND kind='screen'"),
                                dict(s=symbol)).scalars():
            saved = json.loads(raw)["payload"]
            check(saved.get("data_start"), saved.get("data_end"), "triagem registrada")
    known = {}
    if "_dataset_manifests" in tables:
        for ident, raw in conn.execute(text("SELECT manifest_id,payload_json FROM _dataset_manifests")):
            summary = json.loads(raw)
            if summary["symbol"] != symbol:
                continue
            period = summary["period"]
            known[ident] = period
            if ident not in manifests:
                check(period["first"], period["last"], "uma captura de dados anterior")
    if "_plus_individual_results" in tables:
        for raw in conn.execute(text("SELECT summary_json FROM _plus_individual_results")).scalars():
            row = json.loads(raw)
            if row["symbol"] == symbol:
                period = known.get(row["manifest"], {})
                check(period.get("first"), period.get("last"), "ensaio individual")
    if "_experiment_protocols" not in tables:
        return
    for ident, raw in conn.execute(text("SELECT protocol_id,context_json FROM _experiment_protocols")):
        context = json.loads(raw)
        if (context.get("identity") or {}).get("symbol") != symbol:
            continue
        if ident != own:
            for scope in context.get("roles", {}).values():
                check(scope["first"], scope["last"], "outro protocolo")
    if own and include_own:
        for raw in conn.execute(text("SELECT payload_json FROM _experiment_events "
                                     "WHERE protocol_id=:id AND kind='data_access'"), dict(id=own)).scalars():
            scope = json.loads(raw)["scope"]
            check(scope["first"], scope["last"], "leitura anterior")


def attempts(conn, symbol, start, finish):
    """Limite inferior. Não somar duas vezes um run que aparece no lote e no histórico."""
    tables = set(inspect(conn).get_table_names())
    count = 0
    for table in ("_robot_runs", "_strategy_validation"):
        if table in tables:
            count += conn.execute(text(f"SELECT COUNT(*) FROM {table} WHERE symbol=:s "
                                       "AND data_end>=:a AND data_start<=:b"),
                                  dict(s=symbol, a=start, b=finish)).scalar_one()
    return count
