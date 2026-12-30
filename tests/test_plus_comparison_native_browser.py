"""A API, a fila, o gráfico e o navegador são reais. Somente o catálogo nativo e o passe são dublês."""
from pathlib import Path

import pytest

from mt5_extracao.api import comparison, comparison_native as native
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_comparison import sample


def setup_native(page,ctx,monkeypatch,kind):
    sample(Path(ctx.config_path).parent)
    ids=[r["id"] for r in comparison.catalog(ctx.db,ctx.config_path)["items"]]
    calls=[]
    def options(db,config,selected,day):
        if selected!=kind:
            return dict(items=[])
        rows=[]
        for i,k in enumerate(ids):
            scope=dict(symbol="EURUSD",timeframe="M1")
            target=(dict(action="tester_demo",run_id=str(i)*32,robot="r",package="b"*64,
                         fingerprint="c"*64,acknowledge=True,mode="backtest") if selected=="tester" else
                    dict(action="ultra_tester",attempt=str(i)*32,signature="b"*64,acknowledge=True))
            rows.append(native._entry("Revisão "+str(i),scope,ids=[k]) if i==0 or i in calls else
                        native._entry("Revisão "+str(i),scope,target=target))
        return dict(items=rows)
    def execute(ctx,request,**kw):
        target=request["target"]
        i=int((target.get("run_id") or target["attempt"])[0])
        assert i not in calls
        calls.append(i)
        return dict(ids=[ids[i]],reused=False)
    monkeypatch.setattr(native,"options",options)
    monkeypatch.setattr(native,"execute",execute)
    page.route("backtests")
    page.click("Comparar resultados")
    page.text("3 execuções disponíveis")
    return calls


@pytest.mark.parametrize("kind,label",[("tester","Strategy Tester"),("ultra","Ultra Presets")])
def test_pending_mixed_updates_graph_and_second_click_only_reads(chrome_plus,monkeypatch,kind,label):
    page,ctx=chrome_plus
    calls=setup_native(page,ctx,monkeypatch,kind)
    page.click("Executar pendentes")
    page.click(label)
    page.click("Marcar disponíveis")
    page.text("2 a executar · 1 já realizado")
    assert page.js("document.querySelector('.cmp-native-confirm button.cmp-start').disabled")
    page.click("Confirmo as sessões")
    page.click("Executar 2 pendentes")
    page.text("2 novos · 1 reutilizado")
    page.text("Seleção conferida.")
    wait_for("três séries do lote",lambda:page.js("document.querySelectorAll('.cmp-matrix thead th').length===4"))
    assert calls==[1,2]
    page.click("Executar pendentes")
    page.click(label)
    page.click("Marcar disponíveis")
    page.text("0 a executar · 3 já realizados")
    page.click("Mostrar no gráfico")
    page.text("0 novos · 3 reutilizados")
    page.text("Seleção conferida.")
    assert calls==[1,2] and not page.errors


def test_cancel_before_next_job_keeps_reused_results(chrome_plus,monkeypatch):
    import time
    page,ctx=chrome_plus
    calls=setup_native(page,ctx,monkeypatch,"ultra")
    def wait_for_cancel(ctx,request,*,guard,progress,check):
        calls.append(request["target"]["attempt"])
        progress("Aguardando cancelamento no ensaio")
        until=time.monotonic()+15
        while time.monotonic()<until:
            check()
            time.sleep(.04)
        raise ValueError("Fim da espera")
    monkeypatch.setattr(native,"execute",wait_for_cancel)
    page.click("Executar pendentes")
    page.click("Ultra Presets")
    page.click("Marcar disponíveis")
    page.click("Confirmo as sessões")
    page.click("Executar 2 pendentes")
    page.text("Aguardando cancelamento no ensaio")
    page.click("Cancelar pendências")
    page.text("Envio interrompido.")
    assert calls==["1"*32]
    assert page.js("document.querySelectorAll('.cmp-matrix thead th').length===2")
    assert not page.errors


def test_return_only_observes_job_already_accepted(chrome_plus,monkeypatch):
    import threading
    page,ctx=chrome_plus
    calls=setup_native(page,ctx,monkeypatch,"tester")
    original=native.execute
    release=threading.Event()
    def paused(ctx,request,**kw):
        kw["progress"]("Ensaio exclusivo em curso")
        assert release.wait(20)
        return original(ctx,request,**kw)
    monkeypatch.setattr(native,"execute",paused)
    page.click("Executar pendentes")
    page.click("Strategy Tester")
    page.click("Marcar disponíveis")
    page.click("Confirmo as sessões")
    page.click("Executar 2 pendentes")
    page.text("Ensaio exclusivo em curso")
    try:
        page.route("dados")
        page.text("Histórico de barras do MT5")
        page.route("backtests")
        page.text("Ensaio exclusivo em curso")
    finally:
        release.set()
    page.text("1 novo · 1 reutilizado · 1 pendente")
    page.text("Revise os itens restantes")
    assert calls==[1] and not page.errors
