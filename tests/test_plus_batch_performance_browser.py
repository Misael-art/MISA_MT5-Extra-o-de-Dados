"""Resultado e barra de progresso com paginação independente e ações ligadas ao ID certo."""
import pytest

from mt5_extracao.api.backtests_view import BacktestBatches
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_list_and_live_monitor_do_not_expand_the_full_grid(chrome_plus, monkeypatch):
    page, ctx = chrome_plus
    ctx.db.save_ohlcv_data("SERIE", "5 minutos", _bars(300))
    rows = [dict(robot="python:ema_atr", variant="Lote QA", symbol=f"Ativo{i:03}", timeframe="M5", skipped=False,
                 run=dict(run_id=f"{i:032x}", source="backtest", metrics=dict(trades=0))) for i in range(71)]
    stats = dict(total=71, tested=71, failed=0, skipped=0)
    result = dict(summary=stats, batch=rows, exclusions=[dict(reason="missing",reasons=[dict(message="Cobertura ausente")])],
                  batch_status="completed", remaining=0)
    job = dict(state="concluido", batch_id="1"*32, total=71, current=71, lines=[], result=result,
               requested=72, archived=True, job_id=None, excluded=1)
    monkeypatch.setattr(BacktestBatches, "latest",
                        lambda self, db, **kw: self._screen(job, kw.get("offset",0),kw.get("limit")))
    page.route("backtests")
    page.text("Ativo049")
    page.text("1 a 50 de 71")
    assert not page.js("document.body.innerText.includes('Ativo050')")
    page.click("Exclusões por motivo principal")
    page.text("Cobertura ausente")
    page.click("Próximos")
    page.text("Ativo070")
    page.text("51 a 71 de 71")
    keys = [("robô", f"Símbolo{i:03}", "M1") for i in range(106)]
    monitor = ctx.backtest_monitor.add("Controle", keys)
    try:
        with monitor.track(keys[-1]):
            page.js("""window.dispatchEvent(new Event("backtest-request"))""")
            wait_for("Resumo", lambda: page.js("!!document.querySelector('#backtest-monitor:not([hidden]) .bt-summary')"))
            # A abertura partindo do fim do formulário precisa ficar dentro da janela.
            page.js("window.scrollTo({top:document.documentElement.scrollHeight,behavior:'instant'})")
            assert page.js("scrollY > innerHeight / 2")
            page.js("""document.querySelector('.bt-summary').click()""")
            page.text("Atualização até o quadro seguinte p95")
            page.text("1 a 50 de 106")
            wait_for("Monitor expandido na janela", lambda: page.js("""(() => {
              const area = document.querySelector("#bt-details .bt-scroll").getBoundingClientRect();
              const bar = document.querySelector(".bt-summary").getBoundingClientRect();
              return bar.top >= -1 && area.height > 0 && area.bottom <= innerHeight + 1;
            })()"""))
            assert page.js("document.querySelectorAll('#bt-details tbody tr').length") == 50
            page.click("Em curso")
            page.text("101 a 106 de 106")
            page.text("Símbolo105")
            assert page.js("""(() => {
                const box = document.querySelector('#bt-details .bt-scroll');
                const area = box.getBoundingClientRect(), line = box.querySelector('tbody tr:last-child').getBoundingClientRect();
                return line.bottom <= area.bottom + 1 && line.top >= area.top;
            })()""")
            page.js("""document.querySelector('#bt-details button[aria-label^="Pausar robô"][aria-label*="Símbolo100"]').click()""")
            wait_for("Retomada da linha selecionada", lambda: page.js(
                """!!document.querySelector('#bt-details button[aria-label^="Retomar robô"][aria-label*="Símbolo100"]')"""))
            assert monitor.deferred(keys[100]) and not monitor.deferred(keys[0])
            page.capture("monitor-pagina")
        assert not page.errors
    finally:
        monitor.end()
    page.js("""window.dispatchEvent(new Event("backtest-request"))""")
    wait_for("Medição encerrada", lambda: page.js(
        """document.querySelector('#bt-latency').dataset.finished === 'true'"""))
    frozen = page.js("document.querySelector('#bt-latency').textContent")
    assert "p95" in frozen
    page.js("""(() => {
        performance.clearResourceTimings();
        window.dispatchEvent(new Event("backtest-request"));
    })()""")
    wait_for("Releitura do lote finalizado", lambda: page.js(
        """performance.getEntriesByType("resource").some(r=>r.name.includes('/api/backtests/monitor?'))"""))
    page.call("Runtime.evaluate", awaitPromise=True,
              expression="new Promise(ok => requestAnimationFrame(() => requestAnimationFrame(() => requestAnimationFrame(() => ok(true)))))")
    assert page.js("document.querySelector('#bt-latency').textContent") == frozen
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_short_batch_is_seen_when_first_poll_is_before_submission(chrome_plus, monkeypatch):
    """O preparo pode terminar depois de uma consulta que encontrou a fila vazia."""
    from threading import Event
    from mt5_extracao.robots import backtest
    page, ctx = chrome_plus
    assert ctx.db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    ctx.db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                         volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                         currency_profit="BRL"), source="synthetic_test")
    arrived, idle, release, calculating, seen, finish = [Event() for _ in range(6)]
    submit, run = BacktestBatches.submit, backtest.run_python
    snapshot = ctx.backtest_monitor.snapshot

    def delayed(self, *args, **kw):
        arrived.set()
        if not release.wait(15):
            raise RuntimeError("A primeira consulta não chegou.")
        return submit(self, *args, **kw)

    def checked(*args, **kw):
        frame = snapshot(*args, **kw)
        if arrived.is_set() and not release.is_set() and not frame["total"]:
            idle.set()
        if frame["active"] and frame["total"]:
            seen.set()
        return frame

    def active(*args, **kw):
        calculating.set()
        if not finish.wait(18):
            raise RuntimeError("A janela não conseguiu exibir a atividade.")
        return run(*args, **kw)

    monkeypatch.setattr(BacktestBatches, "submit", delayed)
    monkeypatch.setattr(ctx.backtest_monitor, "snapshot", checked)
    monkeypatch.setattr(backtest, "run_python", active)
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    for label in ("Limpar seleção","Tendência EMA+ATR","SERIE","M5","Revisar lote"):
        page.click(label)
    page.text("1 de 1 na fila")
    try:
        page.click("Confirmar execução")
        assert idle.wait(10)
        release.set()
        assert calculating.wait(10)
        # O intervalo ocioso de quatro segundos perderia todo este lote.
        assert seen.wait(2)
        wait_for("Monitor ativo", lambda: page.js("!document.querySelector('#backtest-monitor').hidden"))
        page.js("document.querySelector('.bt-summary').click()")
        page.text("Atualização até o quadro seguinte p95")
    finally:
        release.set()
        finish.set()
    page.text("Concluído · 1/1 · lote")
    assert not page.errors
