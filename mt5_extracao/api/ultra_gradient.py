"""Configuração explícita do ensaio. Sem campos de conta, diretório ou código nativo."""
from ..composition import ultra_gradients as grid
from ..laboratory import ultra_history, ultra_diagnostic
from ..laboratory.ultra_catalog import MARKET_NATIVE


def parse(body):
    if (set(body)!={"action","symbol","timeframe","day","variants","acknowledge"} or
            body["action"]!="ultra_gradient" or body["acknowledge"] is not True or
            not isinstance(body["variants"],list) or not 2<=len(body["variants"])<=32):
        raise ValueError("Confirme a seleção de dois a 32 participantes no diagnóstico DEMO.")
    cell, = ultra_diagnostic.matrix([body["symbol"]],[body["timeframe"]],[body["day"]])
    selected={}
    seen=set()
    for raw in body["variants"]:
        if (type(raw) is not dict or set(raw)!={"strategy","mode","levels","distance","target_milli_r",
                "weights","risk_bp","partial"} or type(raw["strategy"]) is not str or
                raw["strategy"] not in MARKET_NATIVE or type(raw["risk_bp"]) is not int or
                not 1<=raw["risk_bp"]<=50 or type(raw["weights"]) is not list):
            raise ValueError("Confira a estratégia, o risco e as unidades do Gradiente.")
        spec=grid.plan(raw["mode"],raw["levels"],raw["distance"],weights=raw["weights"],
                       target_milli_r=raw["target_milli_r"],partial=raw["partial"])
        key=raw["strategy"],spec["mode"]
        if key in seen:
            raise ValueError("Remova o Gradiente repetido da mesma estratégia.")
        seen.add(key)
        selected.setdefault(raw["strategy"],[]).append(dict(method=spec,risk_bp=raw["risk_bp"]))
    if len(selected)<2:
        raise ValueError("Selecione pelo menos dois Experts diferentes para o comparativo.")
    return dict(action=body["action"],cell=cell,selection=selected,acknowledge=True)


def execute(ctx, robots, request, guard, progress, *, only_missing=False):
    from ..robots import ultra_market_runner
    cell=request["cell"]
    selection=request["selection"]
    progress("Conferindo a origem DEMO e os ticks da base selecionada…")
    observed=ctx.gateway.diagnostic_observation(cell["symbol"])
    window=ultra_history.local_window(ctx.db,observed,cell["symbol"],cell["start"],cell["end"],guard.check)
    return ultra_market_runner.diagnostic(ctx,robots,window,sum(map(len,selection.values())),
             acknowledge=request["acknowledge"],guard=guard,progress=progress,gradients=selection,
             selected_only=True,only_missing=only_missing,timeframe=cell["timeframe"])
