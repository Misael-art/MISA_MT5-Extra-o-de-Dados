"""Período explícito nas telas que consomem a mesma série. Sem terminal e sem coleta."""
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


def _value(page, label):
    return page.js(f"""document.querySelector('[aria-label="{label}"]')?.value""")


def _set(page, label, value):
    assert page.js(f"""(() => {{
      const node = document.querySelector('[aria-label="{label}"]');
      node.value = "{value}";
      node.dispatchEvent(new Event("change", {{ bubbles: true }}));
      return node.value === "{value}";
    }})()""")


def _range(page, first, last, start="2025-01-07", end="2025-01-09"):
    wait_for(first, lambda: _value(page, first) == start)
    assert _value(page, last) == end


def _open_table(page, symbol, tf="M5"):
    wait_for("Abrir período de " + symbol, lambda: page.js(f"""(() => {{
      const row = document.querySelector('[aria-label="Marcar {symbol} {tf}"]')?.closest("tr");
      const button = row?.querySelector('button[aria-label^="Exportar "]');
      if (!button) return false;
      button.click();
      return true;
    }})()"""))


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_series_interval_survives_chart_return_multiple_exports_and_resample(chrome_plus):
    page, ctx = chrome_plus
    for symbol in ("EURUSD", "GBPUSD"):
        assert ctx.db.save_ohlcv_data(symbol, "5 minutos", _bars(1440))
    page.route("dados")
    _open_table(page, "EURUSD")
    _range(page, "De", "Até", "2025-01-06", "2025-01-10")
    _set(page, "De", "2025-01-07")
    _set(page, "Até", "2025-01-08")
    page.js("""document.querySelector('[aria-label="Exportar série"]').scrollIntoView({block:'center'})""")
    page.capture("periodo-na-origem")
    page.click("Gráfico no período")
    page.text("576 de 1.000 barras")
    _range(page, "De no gráfico", "Até no gráfico", end="2025-01-08")
    assert "date_from=2025-01-07" in page.js("location.hash")
    _set(page, "Até no gráfico", "2025-01-09")
    page.text("864 de 1.000 barras")
    assert "date_to=2025-01-09" in page.js("location.hash")
    page.click("Voltar à lista de Dados")
    _open_table(page, "GBPUSD")
    _range(page, "De", "Até", "2025-01-06", "2025-01-10")
    _open_table(page, "EURUSD")
    _range(page, "De", "Até")
    page.click("Usar como origem da montagem")
    _range(page, "Resample de", "Resample até")
    assert _value(page, "Ativos do resample") == "EURUSD"
    assert _value(page, "Timeframe de origem") == "M5"
    assert not page.js("""document.querySelector('[aria-label="Timeframes a montar"] input:checked') !== null""")
    page.click("Iniciar exportação múltipla com esta série")
    _range(page, "Exportação de", "Exportação até")
    _set(page, "Formato da exportação múltipla", "csv")
    assert page.js("""(() => {
      const node = document.querySelector('[aria-label="Tabelas a exportar"]');
      [...node.options].find(o=>o.innerText.includes("GBPUSD")).selected=true;
      node.dispatchEvent(new Event("change"));
      window.oldTables = node;
      return node.selectedOptions.length === 2;
    })()""")
    page.click("Atualizar lista")
    wait_for("atualização da lista", lambda: page.js("!window.oldTables.isConnected"))
    _range(page, "De", "Até")
    _range(page, "Resample de", "Resample até")
    _range(page, "Exportação de", "Exportação até")
    link = page.js("""document.querySelector('[aria-label="Exportar múltiplas tabelas"] a').href""")
    query = parse_qs(urlsplit(link).query)
    assert query["start"] == ["2025-01-07"] and query["end"] == ["2025-01-09"]
    assert len(set(query["table"])) == 2 and query["format"] == ["csv"]
    assert _value(page, "Modo de extração") == "update"
    assert page.js("""!document.querySelector('[aria-label="Marcar EURUSD M5"]').checked""")
    page.js("""document.querySelector('[aria-label="Marcar EURUSD M5"]').click()""")
    page.click("Revisar lote")
    _range(page, "Data inicial da bateria", "Data final da bateria")
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
@pytest.mark.parametrize("count, expected", [(384, "Íntegro"), (480, "Fonte ampliada")])
def test_period_study_saved_reopen_backtest_and_export(chrome_plus, count, expected):
    page, ctx = chrome_plus
    # A seleção de indicadores do piloto de angulação exige EURUSD M15.
    assert ctx.db.save_ohlcv_data("EURUSD", "15 minutos", _bars(count, "15min"))
    page.route("dados")
    _open_table(page, "EURUSD", "M15")
    _set(page, "De", "2025-01-07")
    _set(page, "Até", "2025-01-09")
    page.click("Estudar no período")
    _range(page, "De no estudo", "Até no estudo")
    page.click("Selecionar piloto de angulação")
    page.click("Calcular estudo")
    page.text("ainda não salvo")
    page.click("Salvar estudo")
    page.text("revisão 1 reaberto sem recalcular")
    page.route("dados")
    page.text("Minha base local")
    page.route("laboratorio")
    page.text("revisão 1 reaberto sem recalcular")
    page.text(expected)
    page.text("288 barras fechadas até o corte")
    _range(page, "De no estudo", "Até no estudo")
    page.click("Backtest no período")
    _range(page, "Data inicial", "Data final")
    page.text("REVISÃO ANTES DE EXECUTAR")
    page.text("2025-01-07 00:00:00 → 2025-01-09 23:45:00")
    page.text("288 de 288 verificadas")
    page.text("Contrato ausente")
    page.click("Usar a fonte e o período")
    page.click("Exportar ou montar barras")
    _range(page, "De", "Até")
    assert _value(page, "Período da exportação") == "custom"
    page.click("Gráfico no período")
    page.text("288 de 1.000 barras")
    page.click("Período da base")
    page.click("Usar a fonte e o período")
    page.click("Estudar")
    _range(page, "De no estudo", "Até no estudo")
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_batch_repair_link_keeps_custom_interval_without_starting_download(chrome_plus):
    page, ctx = chrome_plus
    assert ctx.db.save_ohlcv_data("EURUSD", "1 minuto", _bars(7200, "min"))
    assert ctx.db.save_ohlcv_data("GBPUSD", "5 minutos", _bars(1440))
    page.route("backtests")
    page.click("Tendência EMA+ATR")
    page.click("EURUSD")
    assert page.js("""(() => { const box=document.querySelector('[aria-label="TF M5"]');box.click();return box.checked; })()""")
    _set(page, "Data inicial do lote", "2025-01-07")
    _set(page, "Data final do lote", "2025-01-09")
    page.click("Revisar lote")
    page.text("0 de 1 na fila")
    page.text("Derivar de M1")
    href = page.js("""document.querySelector('a[href*="abrir=coleta"]').getAttribute("href")""")
    assert "date_from=2025-01-07" in href and "date_to=2025-01-09" in href
    page.click("Derivar de M1")
    _range(page, "Resample de", "Resample até")
    assert _value(page, "Ativos do resample") == "EURUSD"
    assert _value(page, "Timeframe de origem") == "M1"
    assert page.js("""document.querySelector('[aria-label="Timeframes a montar"] input:checked').value""") == "M5"
    page.js(f"location.hash='{href}'")
    _range(page, "Data inicial no servidor", "Data final no servidor")
    assert _value(page, "Símbolo para extração") == "EURUSD"
    assert _value(page, "Timeframe para extração") == "M5"
    assert _value(page, "Modo de extração") == "history"
    assert len(ctx.db.data_inventory()) == 2
    assert not page.errors
    page.js("history.back()")
    _range(page, "Resample de", "Resample até")
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_batch_build_uses_request_interval_and_resets_consent_on_change(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("MOEDA", "1 minuto", _bars(4320, "min"))
    page.route("backtests")
    page.click("Tendência EMA+ATR")
    page.click("MOEDA")
    assert page.js("""(() => { const box=document.querySelector('[aria-label="TF M5"]');box.click();return box.checked; })()""")
    _set(page, "Data inicial do lote", "2025-01-07")
    _set(page, "Data final do lote", "2025-01-07")
    page.click("Revisar lote")
    page.click("Montar séries ausentes da base local")
    page.text("Período do pedido de 2025-01-07 a 2025-01-07")
    page.click("Autorizo criar as séries")
    page.click("Montar toda a origem")
    assert page.js("document.querySelector('.derive-missing button').disabled")
    page.click("Montar toda a origem")
    assert not db.find_table_for_symbol("MOEDA", "5 minutos")
    page.click("Autorizo criar as séries")
    page.click("Montar selecionadas e revisar (1)")
    page.text("1 de 1 séries criadas")
    built = db.load_ohlcv("MOEDA", "5 minutos")
    assert len(built) == 288
    assert str(built.time.iloc[0]).startswith("2025-01-07")
    _range(page, "Data inicial do lote", "Data final do lote", end="2025-01-07")
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_period_is_bound_to_asset_and_source_when_switching_in_place(chrome_plus):
    page, ctx = chrome_plus
    assert ctx.db.save_ohlcv_data("EURUSD", "5 minutos", _bars(1440))
    assert ctx.db.save_ohlcv_data("EURUSD", "15 minutos", _bars(384, "15min"))
    assert {r["symbol"] for r in ctx.inventory(fresh=True)["items"]} == {"EURUSD"}
    assert ctx.db.save_ohlcv_data("GBPUSD", "5 minutos", _bars(864, start="2025-01-13"))

    page.route("dados")
    _open_table(page, "EURUSD")
    _set(page, "De", "2025-01-07")
    _set(page, "Até", "2025-01-09")
    page.click("Gráfico no período")
    page.text("864 de 1.000 barras")
    _range(page, "De no gráfico", "Até no gráfico")
    assert "GBPUSD" in page.js("""[...document.querySelector('select[aria-label="Ativo"]').options].map(o=>o.value)""")
    _set(page, "Ativo", "GBPUSD")
    _range(page, "De no gráfico", "Até no gráfico", "2025-01-13", "2025-01-15")
    assert "date_from=" not in page.js("location.hash")
    _set(page, "Ativo", "EURUSD")
    _range(page, "De no gráfico", "Até no gráfico")
    _set(page, "Timeframe", "M15")
    _range(page, "De no gráfico", "Até no gráfico", "2025-01-06", "2025-01-09")
    assert _value(page, "Período do gráfico") == "full"
    _set(page, "Timeframe", "M5")
    _range(page, "De no gráfico", "Até no gráfico")
    assert "date_to=2025-01-09" in page.js("location.hash")
    page.click("Período da base")
    page.click("Usar a fonte e o período")
    page.click("Estudar")
    _range(page, "De no estudo", "Até no estudo")
    wait_for("inventário do estudo", lambda: _value(page, "Série gravada") == "EURUSD|M5")
    _set(page, "Série gravada", "GBPUSD|M5")
    _range(page, "De no estudo", "Até no estudo", "2025-01-13", "2025-01-15")
    _set(page, "Série gravada", "EURUSD|M5")
    _range(page, "De no estudo", "Até no estudo")
    page.click("Backtest no período")
    _range(page, "Data inicial", "Data final")
    wait_for("ativo inicial", lambda: _value(page, "Ativo") == "EURUSD")
    _set(page, "Ativo", "GBPUSD")
    _range(page, "Data inicial", "Data final", "2025-01-13", "2025-01-15")
    _set(page, "Ativo", "EURUSD")
    _range(page, "Data inicial", "Data final")
    assert not page.errors
