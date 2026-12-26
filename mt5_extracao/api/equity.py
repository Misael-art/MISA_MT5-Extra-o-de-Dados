"""Leitura de patrimônio. Nenhuma alteração no terminal."""
import time

from sqlalchemy.exc import SQLAlchemyError

from mt5_extracao.collector import equity


def read(ctx, expected=None, *, latest=False, hour=None, asof=None):
    db = ctx.db
    if db is None:
        return {"available": False, "reason": "Base de dados indisponível."}
    try:
        account = ctx.gateway.status(fresh=True).get("account")
        received = time.time_ns() // 1_000_000
        scope = equity.identity(account)
        if hour is not None:
            if expected is not None or latest or (asof is not None and asof > received // 1000):
                raise ValueError("Janela de patrimônio inválida. Confira o relógio e reabra o período.")
            history = equity.intraday(db.engine, scope, received // 1000 if asof is None else asof, hour)
            if scope != equity.identity(ctx.gateway.status(fresh=True).get("account")):
                raise ValueError("A identidade mudou. Reabra o período na conta atual.")
            return dict(available=True, **history)
        if expected is not None:
            if expected != scope or scope != equity.identity(ctx.gateway.status(fresh=True).get("account")):
                raise ValueError("Identidade alterada. Confira a conta antes de gravar.")
            inserted = equity.record(db.engine, scope, account, received)
        result = equity.history(db.engine, scope, limit=1 if latest else 3600)
        if latest:
            return dict(available=True, scope=scope, latest=result["latest"])
        if expected is not None:
            result["inserted"] = inserted
        age_ms = received - result["latest"]["received_ms"] if result["latest"] else None
        return dict(available=True, age_ms=age_ms, **result)
    except ValueError as exc:
        return {"available": False, "reason": str(exc)}
    except SQLAlchemyError:
        return {"available": False, "reason": "Não foi possível conferir a base de patrimônio."}
