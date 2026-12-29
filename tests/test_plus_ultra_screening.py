import pytest
from mt5_extracao.laboratory import ultra_screening as gate, ultra_forward


def test_short_window_never_promotes_any_variant():
    sample=dict(cycles=110,net=100,stressed=50,dd=8,gross_win=210,gross_loss=-110)
    changes=({},dict(net=0),dict(stressed=-1),dict(cycles=1),dict(cycles=0),dict(dd=300),
             dict(gross_win=111))
    report=dict(estimated=True,economic_approval=False,activation_authorized=False,deposit=1000,
                rows=[dict(sample,**v) for v in changes])
    assert [r["screen"] for r in gate.screen(report)["rows"]]==["exige validação futura",
        "líquido não positivo","sensível a custos","amostra curta","sem amostra","queda excessiva","fator insuficiente"]
    assert not report["screening"]["economic_approval"]
    with pytest.raises(ValueError):
        gate.screen(dict(report,estimated=False))


def test_only_formally_verified_attempt_is_offered_to_existing_forward_gate(monkeypatch):
    calls=[]
    def evaluate(db,config,attempt,check):
        calls.append(attempt)
        if attempt=="first":
            raise ValueError("precisa de dois passes")
        return dict(reservation="a"*64,passed=True,adverse=dict(passed=True))
    monkeypatch.setattr(ultra_forward,"assess",evaluate)
    def run(state,key):
        return gate.automatic(None,None,dict(attempt=key,state=state),lambda:None)
    assert run("insufficient","benchmark")["state"]=="pendente"
    assert "dois" in run("verified","first")["reason"]
    result=run("verified","second")
    assert calls==["first","second"] and result["passed"] and not result["economic_approval"]
    assert result["activation_authorized"] is False
