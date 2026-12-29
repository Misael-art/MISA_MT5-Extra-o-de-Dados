"""Configuração explícita do ensaio. Sem campos de conta, diretório ou código nativo."""
from ..composition import ultra_gradients as grid
from ..laboratory import ultra_history, ultra_diagnostic, ultra_session, ultra_ao_ac
from ..laboratory.ultra_catalog import MARKET_NATIVE


def parse(body):
    if (set(body)-{"entry_window","tariff"}!={"action","symbol","timeframe","day","variants","acknowledge"} or
            body["action"]!="ultra_gradient" or body["acknowledge"] is not True or
            not isinstance(body["variants"],list) or not 2<=len(body["variants"])<=32):
        raise ValueError("Confirme a seleção de dois a 32 participantes no diagnóstico DEMO.")
    cell, = ultra_diagnostic.matrix([body["symbol"]],[body["timeframe"]],[body["day"]])
    tariff=body.get("tariff","average")
    if tariff!="average" and not (tariff=="raw_3" and cell["symbol"]=="EURUSD"):
        raise ValueError("Selecione uma estimativa de comissão compatível com a série.")
    entry_window=body.get("entry_window",ultra_session.ALL)
    ultra_session.filters(entry_window)
    selected={}
    seen=set()
    for raw in body["variants"]:
        if (type(raw) is not dict or set(raw)!={"strategy","mode","levels","distance","target_milli_r",
                "weights","risk_bp","partial"} or type(raw["strategy"]) is not str or
                raw["strategy"] not in (*MARKET_NATIVE,ultra_ao_ac.KEY) or type(raw["risk_bp"]) is not int or
                not 1<=raw["risk_bp"]<=50 or type(raw["weights"]) is not list):
            raise ValueError("Confira a estratégia, o risco e as unidades do Gradiente.")
        if raw["mode"]==grid.CONTROL:
            spec=grid.control()
            if (raw["strategy"]!=ultra_ao_ac.KEY or raw["partial"] is not None or
                    any(type(raw[k]) is not int or raw[k]!=0 for k in ("levels","distance","target_milli_r"))
                    or raw["weights"]!=[1] or type(raw["weights"][0]) is not int):
                raise ValueError("Entrada única do AO/AC não admite degraus, alvo ou parcial.")
        else:
            spec=grid.plan(raw["mode"],raw["levels"],raw["distance"],weights=raw["weights"],
                           target_milli_r=raw["target_milli_r"],partial=raw["partial"])
        if raw["strategy"]==ultra_ao_ac.KEY:
            ultra_ao_ac.validate(cell["symbol"],cell["timeframe"],spec,raw["risk_bp"])
        key=raw["strategy"],spec["mode"]
        if key in seen:
            raise ValueError("Remova o Gradiente repetido da mesma estratégia.")
        seen.add(key)
        selected.setdefault(raw["strategy"],[]).append(dict(method=spec,risk_bp=raw["risk_bp"]))
    if len(selected)<2:
        raise ValueError("Selecione pelo menos dois Experts diferentes para o comparativo.")
    return dict(action=body["action"],cell=cell,selection=selected,tariff=tariff,entry_window=entry_window,acknowledge=True)


def execute(ctx, robots, request, guard, progress):
    from ..robots import ultra_market_runner
    cell=request["cell"]
    selection=request["selection"]
    progress("Conferindo a origem DEMO e os ticks da base selecionada…")
    observed=ctx.gateway.diagnostic_observation(cell["symbol"])
    window=ultra_history.local_window(ctx.db,observed,cell["symbol"],cell["start"],cell["end"],guard.check)
    return ultra_market_runner.diagnostic(ctx,robots,window,sum(map(len,selection.values())),
             acknowledge=request["acknowledge"],guard=guard,progress=progress,gradients=selection,
             selected_only=True,tariff=request["tariff"],entry_window=request["entry_window"],timeframe=cell["timeframe"])
