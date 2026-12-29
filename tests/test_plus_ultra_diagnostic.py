import pytest

from mt5_extracao.laboratory import ultra_diagnostic as diagnostic
from mt5_extracao.robots import ultra_market_runner as runner


def test_diagnostic_grid_stays_separate_and_deterministic():
    initial=[dict(strategy=k,parameters={f:2.},inputs={n:"2"},package="qa")
             for k,f,n in [("bb_rsi","bb_k","InpBbDeviation"),("squeeze","kc_mult","InpKeltnerMult")]]
    scaled=diagnostic.expand(initial,4096)
    assert len({r["origin"] for r in scaled[2:]}) == 4094
    assert scaled[2]["parameters"]["bb_k"] == 1.0001 and initial[0]["parameters"] == {"bb_k":2.}
    assert diagnostic.expand(initial,8) == scaled[:8]
    for size in (1,True,4097):
        with pytest.raises(ValueError):
            diagnostic.expand(initial,size)


def test_no_diagnostic_promotion_or_start_without_consent():
    with pytest.raises(ValueError, match="Confirme"):
        runner.diagnostic(None,[],{},4096,acknowledge=False,guard=None,progress=print)
    with pytest.raises(ValueError,match="completa"):
        diagnostic.measure(dict(preset=dict(policy=dict(study={}))),None,None,None,None,None,None,None)
    with pytest.raises(ValueError,match="mesma origem"):
        diagnostic.benchmark([],dict(purpose="economic"),{},4096)


def test_current_chart_mode_is_not_backdated_and_does_not_cover_other_gaps():
    from mt5_extracao.laboratory.ultra_market import CONTRACT
    observed = dict.fromkeys(CONTRACT,0)
    old = observed.copy()
    del old["chart_mode"]
    assert diagnostic.verify_current(old,observed)==["chart_mode"] and "chart_mode" not in old
    with pytest.raises(ValueError):
        diagnostic.verify_current(old,dict(observed,chart_mode=1))
    del old["trade_mode"]
    with pytest.raises(ValueError):
        diagnostic.verify_current(old,observed)
