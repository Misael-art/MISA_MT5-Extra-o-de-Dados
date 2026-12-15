"""Janela sintética, congelamento e reabertura no Laboratório do Plus."""
import json

import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for  # noqa: F401
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_angular_study_reopens_past_bar_update(chrome_plus, tmp_path):
    page, ctx = chrome_plus
    bars = _bars(841, "15min")
    ctx.db.save_ohlcv_data("EURUSD", "15 minutos", bars.iloc[:840])
    assert ctx.inventory(fresh=True)["items"][0]["timeframe_name"] == "M15"
    page.route("laboratorio")
    page.text("Analisar · estudo persistido")
    wait_for("série EURUSD gravada", lambda: page.js(
        """document.querySelector('select[aria-label="Série gravada"]')?.value === "EURUSD|M15" """))
    page.click("Selecionar piloto de angulação")
    page.click("Calcular estudo")
    page.text("ainda não salvo")
    page.click("Salvar estudo")
    page.text("revisão 1 reaberto sem recalcular")
    page.text("Íntegro")
    chart = """document.querySelector('[data-loaded^="study|"]')?.dataset.loaded"""
    original = wait_for("análise congelada", lambda: page.js(chart))
    page.call("Browser.setDownloadBehavior", behavior="allow", downloadPath=str(tmp_path))
    page.click("Exportar JSON")
    file = wait_for("JSON do relatório", lambda: next(tmp_path.glob("*.json"), None))
    report = json.loads(file.read_text(encoding="utf-8-sig"))
    assert original == "study|" + report["analysis_id"]
    assert len(report["times"]) == 500 and len(report["channels"]) == 6
    assert all(channel["events"]["confirmations"] for channel in report["channels"])
    page.capture("congelado")
    ctx.db.save_ohlcv_data("EURUSD", "15 minutos", bars.iloc[840:])
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova sessão visual", lambda: page.js("performance.timeOrigin") != before)
    page.text("Fonte ampliada")
    current = """document.querySelector('select[aria-label="Série gravada"]').selectedOptions[0].innerText"""
    assert page.js(current) == "EURUSD · M15 · 841 barras"
    page.text("revisão 1 reaberto sem recalcular")
    assert wait_for("gráfico reaberto", lambda: page.js(chart)) == original
    page.click("Conferir com o serviço canônico")
    page.text("Igual ao serviço canônico")
    page.capture("ampliada")
    page.js("""document.querySelector('[data-loaded^="study|"]').scrollIntoView({block:"center"})""")
    page.capture("grafico")

    # O índice pode chegar antes do catálogo. A prévia automática não deve
    # sobrescrever a escolha feita enquanto carregava o formulário.
    page.route("performance")
    wait_for("saída do estudo", lambda: page.js(
        """!document.querySelector('[aria-label="Estudos salvos"]')"""))
    page.js("""(() => {
        localStorage.removeItem("mt5p.study.open");
        const saved = new Promise(resolve => { window.releaseSaved = resolve; });
        const fetchReal = window.fetch;
        const gate = new Promise(resolve => { window.releaseCatalog = resolve; });
        window.fetch = async (...args) => {
            const url = String(args[0]);
            const reply = await fetchReal(...args);
            if (url.includes('/api/studies/catalog')) await gate;
            if (url.includes('?view=tela')) await saved;
            return reply;
        };
    })()""")
    page.route("laboratorio")
    wait_for("índice de estudos", lambda: page.js(
        """!!document.querySelector('[aria-label="Estudos salvos"] tbody button')"""))
    page.js("""document.querySelector('[aria-label="Estudos salvos"] tbody button').click()""")
    page.text("Reabrindo o estudo gravado")
    page.js("releaseCatalog()")
    wait_for("catálogo carregado", lambda: page.js(
        """document.querySelector('select[aria-label="Série gravada"]')?.value === "EURUSD|M15" """))
    page.js("releaseSaved()")
    page.text("revisão 1 reaberto sem recalcular")
    assert page.js(chart) == original
