import pytest

from mt5_extracao.robots import ultra_gradients as native
from mt5_extracao.composition import ultra_gradients as grid


@pytest.mark.parametrize("mode",grid.MODES)
def test_native_grid_configuration_is_typed(mode):
    spec=grid.plan(mode,2,123,weights=[1,2,3],target_milli_r=1500)
    step=native.configure(2,97,spec)
    assert "ug[2],97,"+native.NATIVE[mode]+",2,123,1500" in step
    assert (',"1,2,3,2,3"' if mode=="gradiente_reposicao" else ',"1,2,3"') in step
    for i,m in ((-1,97),(0,False),(32,97),(0,"1);")):
        with pytest.raises(ValueError):
            native.configure(i,m,spec)
    with pytest.raises(ValueError):
        native.configure(0,97,dict(spec,weights=[1,2,"3"]))
    text=native.TEMPLATE.read_text()
    assert all(x in text for x in ("MQL_TESTER","ACCOUNT_TRADE_MODE_DEMO","ACCOUNT_MARGIN_MODE_RETAIL_HEDGING",
                                   "UGLevel","UGReady","UGAverage","UGShift","UGTrailing"))
    assert "OrderSend" not in text


def test_every_filled_level_is_tracked_and_managed_only_by_ticket():
    text=native.MANAGER.read_text()
    for token in ("POSITION_IDENTIFIER","UGOwn(s,i)","UltraClose(exec,s.magic,s.ticket[i]",
                  "UltraProtect(exec,s.magic,s.ticket[i]", "UGAverage(s)", "UGFault(s,",
                  "s.closed=ultra_bar", "s.ticket[i]!=0","s.identifier[j]==id"):
        assert token in text
    assert "OrderSend" not in text and "PositionSelect(_Symbol)" not in text


def test_host_includes_pending_budget_and_keeps_execution_guard():
    from mt5_extracao.robots import ultra_market_portfolio as host
    src=(native.TEMPLATE.parent/"UltraMarketPortfolio.mq5.tmpl").read_text(encoding="utf-8-sig")
    merged=native.adapt_host(src,"guard.mqh",host._replace)
    assert "UGPending" not in src and "UGPending(magic,leg,reserved" in merged
    assert all(t in merged for t in ("own_loss","reserved+exposed+risk","gross+margin+held_margin",
                                     "exec.EntryIntent(intent","risk.CheckEntry(","exec.OpenObserved(",
                                     "guard.BudgetRoom(","if(!tracked)","POSITION_IDENTIFIER"))
    assert merged.count("$includes")==1 and "OrderSend(" not in merged
    with pytest.raises(ValueError):
        native.adapt_host(src.replace("UltraFitLot","changed"),"guard.mqh",host._replace)
