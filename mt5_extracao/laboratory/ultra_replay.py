"""Conferência de duas execuções independentes já encerradas no Tester privado."""
from ..experiments.schema import digest
from ..robots import ultra_attempts as attempts
from . import champion_portfolio as portfolio


def _proof(plan, item, receipt):
    comp = receipt["comparison"]
    tape, times = comp["tick_comparison"], comp["performance"]
    gap = receipt["attribution"]
    attempts.require(
        item["state"] == "verified" and receipt["session"] == item["session"] and
        receipt["preset"]["policy"] == plan and receipt["status"] == comp["status"] == "portfolio_matches" and
        receipt["activation_authorized"] is False and receipt["economic_approval"] is False and
        not comp["issues"] and comp["synchronization"]["complete"] and
        tape["status"] == "tick_stream_matches" and tape["account_margin_mode"] == 2 and
        times["latency"] and times["equity"] and times["ticks"] == tape["observed_ticks"] and
        not times["late_ticks"] and not times["late_bars"] and
        not gap["differences"] and gap["journal_verified"] and gap["matched"] >= 2 and
        comp["peak"]["chronological"] >= 2 and comp["final"]["settled"] and
        comp["final"]["pending_orders"] == comp["final"]["open_positions"] == 0,
        "O passe não comprovou equivalência, latência e liquidação integral.")
    # A assinatura da tentativa muda o fonte principal e o binário. O fechamento da
    # biblioteca e do molde, o JSON do preset e as decisões precisam ser idênticos.
    return dict(market=receipt["manifest_hash"], tape=tape["tape_sha256"], build=tape["terminal_build"],
                preset=receipt["preset_sha256"], package=receipt["package_sha256"],
                sources=receipt["source_closure_sha256"], deals=digest(comp["deals"]),
                decisions=digest(comp["synchronization"]), owners=digest(comp["owners"]),
                peak=digest(comp["peak"]), totals=digest(comp["totals"]), final=digest(comp["final"]),
                positions=digest(gap["positions"]), equity=digest(times["equity"]))


def verify(db, config, key, check):
    plan = portfolio.read(db,key)
    latest = attempts.recent(db,key)[:2]
    if len(latest)!=2 or any(row["state"]!="verified" for row in latest):
        raise ValueError("Conclua duas tentativas consecutivas, cada uma confirmada em perfil privado.")
    passes = []
    for row in latest:
        check()
        item = attempts.read(db,row["attempt"])
        attempts.require(item["plan"]==key and digest(item)==row["signature"])
        receipt = attempts.evidence(db,config,item)
        try:
            proof = _proof(plan,item,receipt)
        except (KeyError,TypeError) as exc:
            raise ValueError("Recibo incompleto ou anterior à conferência de latências.") from exc
        passes.append((item,proof))
    first,second = passes
    attempts.require(first[0]["session"] and second[0]["session"] and
                     first[0]["session"] != second[0]["session"] and
                     first[0]["attempt"] != second[0]["attempt"], "Repetição da mesma sessão.")
    changed = [k for k,v in first[1].items() if second[1][k]!=v]
    if changed:
        raise ValueError("Os passes do Tester divergem em " + ", ".join(changed))
    attempts.require(latest==attempts.recent(db,key)[:2],"As tentativas mudaram durante a leitura.")
    return dict(plan=key, attempts=[p[0]["attempt"] for p in passes], receipts=[p[0]["receipt"] for p in passes],
                signature=digest(first[1]), technical_replay=True, activation_authorized=False, economic_approval=False)
