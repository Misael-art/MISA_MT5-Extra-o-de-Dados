"""Campanhas locais com cálculos históricos sintéticos. Sem terminal."""
import json

import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for  # noqa: F401
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_campaign_keeps_comparison_and_confirmation_on_the_reviewed_plan(chrome_plus, tmp_path):
    page, ctx = chrome_plus
    ctx.config.read_dict({"ROBOTS": {"batch_max_workers": "1"}})
    for symbol, drift in (("EURUSD", 0), ("GBPUSD", 5)):
        ctx.db.save_ohlcv_data(symbol, "15 minutos", _bars(840, "15min", drift=drift))
        ctx.db.save_symbol_spec(symbol, dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                             volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                             currency_profit="BRL"), source="synthetic_test")
    page.route("laboratorio")
    page.click("Validar e comparar")
    page.text("Preparar plano")
    panel = 'section[aria-label="Campanhas"]'

    def set_field(name, value):
        wait_for(name, lambda: page.js("""(() => {
          const el = document.querySelector('%s [aria-label="' + %s + '"]');
          if (!el || el.disabled) return false;
          el.value = %s;
          if (el.value !== %s) return false;
          el.dispatchEvent(new Event('change', {bubbles:true}));
          return true;
        })()""" % (panel, json.dumps(name), json.dumps(value), json.dumps(value))))

    def saved(symbol):
        return wait_for("plano de " + symbol, lambda: page.js("""(() => {
          const row = [...document.querySelectorAll('%s details tbody tr')].find(
            tr => tr.cells[2]?.innerText === '%s');
          return row?.querySelector('button')?.innerText;
        })()""" % (panel, symbol)))

    set_field("Robô da campanha", "python:ema_atr")
    set_field("Ativos da campanha", "EURUSD")
    set_field("Tempos gráficos", "M15")
    set_field("De", "2025-01-06")
    set_field("Até", "2025-01-14")
    page.click("Preparar plano")
    page.text("Plano pronto")
    page.click("Planos salvos")
    first = saved("EURUSD")
    set_field("Ativos da campanha", "GBPUSD")
    set_field("Tempos gráficos", "Todos")
    set_field("De", "2025-01-07")
    page.text("Prepare ou reabra o plano para conferir a seleção.")
    assert page.js("""[...document.querySelectorAll('%s button')].every(b =>
        b.textContent !== 'Executar plano' || b.hidden || b.disabled)""" % panel)
    page.click("Preparar plano")
    page.text("Plano pronto")
    second = saved("GBPUSD")
    assert second != first
    page.js("""(() => {
      const read = window.fetch;
      window.fetch = async (...args) => {
        if (!String(args[0]).endsWith('/comparison')) return read(...args);
        window.fetch = read;
        const response = await read(...args);
        return new Promise(resolve => { window.showOldPlan = () => resolve(response); });
      };
    })()""")
    page.click("Comparar resultados")
    wait_for("comparação retida", lambda: page.js("typeof window.showOldPlan === 'function'"))
    page.click(first)
    page.text(f"Plano {first} reaberto.")
    assert page.js("""document.querySelector('[aria-label="Ativos da campanha"]').value""") == "EURUSD"
    assert page.js("""document.querySelector('section[aria-label="Campanhas"] [aria-label="Tempos gráficos"]').value""") == "M15"
    for field, value in (("De", "2025-01-06"), ("Até", "2025-01-14")):
        assert page.js("""document.querySelector('%s [aria-label="%s"]').value""" % (panel, field)) == value
    page.call("Runtime.evaluate", expression="""(async () => {
      window.showOldPlan();
      await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
    })()""", awaitPromise=True)
    assert not page.js("""!!document.querySelector('%s a[download]')""" % panel)
    page.click("Executar plano")
    page.text("Executar o plano " + first)
    page.click("Confirmar")
    page.text("1/1 concluído(s)")
    page.click("Comparar resultados")
    page.text("COMPARAÇÃO DO LOTE")
    page.call("Browser.setDownloadBehavior", behavior="allow", downloadPath=str(tmp_path))
    page.click("Baixar comparação HTML")
    file = wait_for("comparação exportada", lambda: next(tmp_path.glob("*.html"), None))
    report = file.read_text(encoding="utf-8-sig")
    assert "EURUSD" in report and "GBPUSD" not in report and "M15" in report
    page.capture("comparacao")
