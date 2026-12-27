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


def _preset_setup(page, ctx, tmp_path, monkeypatch):
    from mt5_extracao.api import presets
    from mt5_extracao.composition import native
    from mt5_extracao.robots import catalog, mql
    source = tmp_path / "HDK_S09_Referencia.mq5"
    source.write_text("// fonte sintética do formulário\n")
    robot = catalog.Robot(native.ROBOT_KEY, catalog.MQL5, "S09", version=native.ROBOT_VERSION, path=str(source),
                          files=[str(source)], inputs=[mql.MqlInput(n, k, "0") for n, k in native.INPUT_TYPES.items()])
    monkeypatch.setattr(native, "APPROVED_FINGERPRINT", catalog.fingerprint(robot))
    monkeypatch.setattr(catalog, "load_catalog", lambda config=None, db=None, *, summary_runs=None: [robot])
    monkeypatch.setattr(presets, "CATALOG_SECONDS", 0)
    for symbol in ("EURUSD", "GBPUSD"):
        assert ctx.db.save_ohlcv_data(symbol, "15 minutos", _bars(120, "15min"))
    page.route("laboratorio")
    page.click("Compor")
    page.text("Perfil nativo aprovado")
    _select_series(page, "EURUSD")
    return robot


def _select_series(page, symbol):
    wait_for(symbol, lambda: page.js(f"""(() => {{
      const control = document.querySelector('[aria-label="Ativo / TF do preset"]');
      if (!control?.options.length) return false;
      control.value = '{symbol}|M15';
      control.dispatchEvent(new Event('change'));
      return !!control.value;
    }})()"""))


def _delay_preset(page, route):
    page.js("""(() => {
      const original = window.fetch;
      window.fetch = async (...args) => {
        if (!String(args[0]).startsWith(%s)) return original(...args);
        window.fetch = original;
        const response = await original(...args);
        const bytes = await response.text();
        return new Promise(resolve => {
          window.releasePreset = () => resolve(new Response(bytes, {status:response.status,
            headers:{'Content-Type':'application/json'}}));
        });
      };
    })()""" % json.dumps(route))


def _release_preset(page):
    page.call("Runtime.evaluate", expression="""(async () => {
      window.releasePreset();
      await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
    })()""", awaitPromise=True)


def _create_default(page):
    page.click("Criar Default")
    page.click("Confirmar")


def _open_or_create(page):
    page.click("Abrir presets")
    _create_default(page)


def _package(page):
    return page.js("""document.querySelector('[aria-label="Compor"] a[download]:not([hidden])')?.getAttribute('href')""")


def test_preset_context_rejects_delayed_open(chrome_plus, tmp_path, monkeypatch):
    page, ctx = chrome_plus
    _preset_setup(page, ctx, tmp_path, monkeypatch)
    _delay_preset(page, "/api/presets/list?")
    page.click("Abrir presets")
    wait_for("primeiro preset retido", lambda: page.js("typeof window.releasePreset === 'function'"))
    _select_series(page, "GBPUSD")
    page.click("Abrir presets")
    _create_default(page)
    page.text("preset(s) de S09 em GBPUSD M15")
    package = wait_for("pacote GBPUSD", lambda: _package(page))
    _release_preset(page)
    assert page.js("document.querySelector('[aria-label=Compor]').innerText.includes('S09 em GBPUSD M15')")
    assert _package(page) == package
    _select_series(page, "EURUSD")
    assert not _package(page)
    assert page.js("document.querySelector('[aria-label=Compor]').innerText.includes('Abrir presets')")
    assert not page.errors


def test_preset_change_during_check_never_saves_previous_values(chrome_plus, tmp_path, monkeypatch):
    from mt5_extracao.presets import manual
    page, ctx = chrome_plus
    robot = _preset_setup(page, ctx, tmp_path, monkeypatch)
    _open_or_create(page)
    wait_for("pacote EURUSD", lambda: _package(page))
    page.js("""document.querySelector('[aria-label="Nome do Manual"]').value = 'Janela'""")
    page.click("Salvar como Manual")
    page.text("Editar este Manual")

    def fast(value):
        page.js(f"""(() => {{
          const control = document.querySelector('[aria-label="Parâmetro fast"]');
          control.value = '{value}';
          control.dispatchEvent(new Event('input', {{bubbles:true}}));
        }})()""")

    _delay_preset(page, "/api/presets/check")
    fast("12")
    page.click("Salvar revisão")
    wait_for("conferência pendente", lambda: page.js("typeof window.releasePreset === 'function'"))
    fast("14")
    _release_preset(page)
    page.text("Valores alterados durante a conferência")
    assert manual.list_manual(ctx.db, robot.key, "EURUSD", "M15")[0].identity.revision == 1
    page.click("Salvar revisão")
    page.text("Revisão v2 de Janela salva")
    wait_for("revisão 2", lambda: "revision=2" in (_package(page) or ""))
    assert page.js("""document.querySelector('[aria-label="Parâmetro fast"]').value""") == "14"
    page.js("""document.querySelector('[aria-label="Parâmetro fast"]').scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("manual-revisao")
    assert not page.errors


def test_preset_evidence_is_tied_to_dates_and_deposit(chrome_plus, tmp_path, monkeypatch):
    page, ctx = chrome_plus
    _preset_setup(page, ctx, tmp_path, monkeypatch)
    _open_or_create(page)
    from urllib.parse import parse_qs, urlsplit
    from mt5_extracao.strategies import research
    initial = wait_for("pacote inicial", lambda: _package(page))
    args = parse_qs(urlsplit(initial).query)
    assert args["model"] == ["4"]
    assert args["start"] == ["2025-01-06"] and args["end"] == ["2025-01-08"]
    assert float(args["deposit"][0]) == research.backtest_config(ctx.config).initial_equity
    assert page.js("document.querySelector('[aria-label=\"Fim do teste\"]').value") == "2025-01-07"
    draft = """document.querySelector('[aria-label="Exportar sem alterar contexto"]').click()"""
    page.js(draft)
    assert not {"start", "end", "deposit", "model"}.intersection(parse_qs(urlsplit(_package(page)).query))
    page.js(draft)
    assert _package(page) == initial

    def set_field(label, value):
        page.js(f"""(() => {{
          const control = document.querySelector('[aria-label="Compor"] input[aria-label="{label}"]');
          control.value='{value}';
          control.dispatchEvent(new Event('input', {{bubbles:true}}));
        }})()""")

    set_field("Início do teste", "2025-02-01")
    assert not _package(page)
    set_field("Fim do teste", "2025-02-01")
    assert "end=2025-02-02" in _package(page)
    set_field("Início do teste", "2025-01-01")
    set_field("Fim do teste", "2025-02-01")
    set_field("Depósito simulado", 10000)
    link = _package(page)
    assert "deposit=10000" in link
    _delay_preset(page, link.replace("/package.zip?", "/evidence?"))
    page.click("Consultar resultados salvos")
    wait_for("prova retida", lambda: page.js("typeof window.releasePreset === 'function'"))
    set_field("Depósito simulado", 11000)
    _release_preset(page)
    assert "deposit=11000" in _package(page)
    assert not page.js("document.querySelector('[aria-label=Compor]').innerText.includes('Sem evidência nativa salva')")
    page.click("Consultar resultados salvos")
    page.text("Sem evidência nativa salva para esta revisão/contexto.")
    set_field("Fim do teste", "2025-02-02")
    assert not page.js("document.querySelector('[aria-label=Compor]').innerText.includes('Sem evidência nativa salva')")
    assert not page.errors


def test_manifest_renders_each_method_and_preserves_stage(chrome_plus):
    from mt5_extracao.capabilities import manifest
    page, _ = chrome_plus
    data = manifest.build()["entries"]
    page.route("laboratorio")
    page.click("Compor")
    page.text(f"{len(data)} de {len(data)} entradas")
    rendered = page.js("""[...document.querySelectorAll('button[data-method]')].map(button => {
      button.click();
      const group = document.querySelector('fieldset[data-method]');
      return [group.dataset.method, group.disabled,
        [...group.querySelectorAll('[data-param]')].map(f => [f.dataset.param, f.type, f.value === "" ? null : JSON.parse(f.value)])];
    })""")
    assert rendered == [[row["key"], row["stage"] != "Pesquisa" or bool(row.get("blocked")),
                         [[p["name"], "select-one" if p["kind"] == "bool" else "number",
                           p["default"]] for p in row["params"]]]
                        for row in data]
    row = next(r for r in data if r["stage"] == "Pesquisa" and not r.get("blocked")
               and any(p["kind"] == "int" and p["default"] is not None for p in r["params"]))
    key = next(p["name"] for p in row["params"] if p["kind"] == "int" and p["default"] is not None)
    page.js(f"""document.querySelector('button[data-method="{row["key"]}"]').click()""")
    page.js(f"""(() => {{
        const el = document.querySelector('fieldset[data-method] [data-param="{key}"]');
        el.value = '4.5';
        el.dispatchEvent(new Event('input', {{bubbles:true}}));
    }})()""")
    assert page.js("""!!document.querySelector('fieldset[data-method] :invalid')""")
    page.js(f"""(() => {{
        const el = document.querySelector('fieldset[data-method] [data-param="{key}"]');
        el.value = '37';
        el.dispatchEvent(new Event('input', {{bubbles:true}}));
        el.scrollIntoView({{block:"center",behavior:"instant"}});
    }})()""")
    assert page.js("""!document.querySelector('fieldset[data-method] :invalid')""")
    page.text("→ 37")
    page.capture("metodo")
    page.click("Restaurar valores declarados")
    assert not page.js("""document.querySelector('fieldset[data-method]').innerText.includes('→ 37')""")
    assert not page.errors


def test_manual_fields_use_manifest_limits_and_preserve_original(chrome_plus, tmp_path, monkeypatch):
    from mt5_extracao.presets import manual
    page, ctx = chrome_plus
    robot = _preset_setup(page, ctx, tmp_path, monkeypatch)
    _open_or_create(page)
    wait_for("pacote EURUSD", lambda: _package(page))
    page.js("""document.querySelector('[aria-label="Nome do Manual"]').value = 'Limites'""")
    page.click("Salvar como Manual")
    page.text("Editar este Manual")
    assert page.js("""(() => {
      const control = document.querySelector('[aria-label="Parâmetro fast"]');
      return [control.min, control.step, control.value];
    })()""") == ["1", "1", "20"]
    page.js("""(() => {
      const control = document.querySelector('[aria-label="Parâmetro fast"]');
      control.value = "1.5";
      control.dispatchEvent(new Event("input", {bubbles:true}));
      control.scrollIntoView({block:"center",behavior:"instant"});
    })()""")
    page.click("Salvar revisão")
    page.text("Edição recusada. fast exige um inteiro")
    assert manual.list_manual(ctx.db, robot.key, "EURUSD", "M15")[0].identity.revision == 1
    assert page.js("""document.querySelector('[aria-label="Parâmetro fast"]').getAttribute('aria-invalid')""") == "true"
    page.capture("campo-manual")
    assert not page.errors


def test_signal_identity_clears_while_typing_and_reconnects_as_history(chrome_plus, monkeypatch):
    from mt5_extracao.strategies.super_atr_cross import SuperAtrCross
    from tests.market_data import random_walk
    from tests.test_super_atr_signals import Terminal
    page, ctx = chrome_plus
    bars = random_walk(900, vol=.001, start_price=1.1, freq="1min", wick=.0001)
    expected = SuperAtrCross(timeframe_maior="M15").gerar_sinais(bars)
    indexes = list(expected.index[(expected.entry_long | expected.entry_short) & (expected.index > 250)])
    first, second = next((i, j) for i, j in zip(indexes, indexes[1:]) if expected.entry_long.iat[i])
    terminal = Terminal(bars, first)
    monkeypatch.setattr(ctx.gateway, "account_identity", terminal.identity)
    monkeypatch.setattr(ctx.gateway, "rates", lambda symbol, tf, count: terminal.rates(symbol, count))
    page.route("robos")
    page.click("Super ATR")
    page.text("histórico do terminal")
    terminal.current = first + 1
    page.text("observado ao vivo")
    page.text("Saída da venda")
    terminal.current = second
    page.text("Última M1 fechada às " + bars.time.iat[second].strftime("%Y-%m-%d %H:%M"))
    terminal.current = second + 1
    page.text("Saída da compra")
    page.text(bars.time.iat[second + 1].strftime("%Y-%m-%d %H:%M") + " · observado ao vivo")
    page.text("Posição sinalizada · Venda")
    assert page.js("""(() => {
      const input = document.querySelector('[aria-label="Ativo dos sinais"]');
      input.value = "GBPUSD";
      input.dispatchEvent(new Event("input", {bubbles:true}));
      const box = input.closest("section");
      return !box.querySelector("table") && !box.innerText.includes("Posição sinalizada");
    })()""")
    page.js("""(() => {
      const input = document.querySelector('[aria-label="Ativo dos sinais"]');
      input.value = "EURUSD";
      input.dispatchEvent(new Event("change", {bubbles:true}));
    })()""")
    page.text("Posição sinalizada · Venda")
    terminal.account = None
    page.text("Conecte o MetaTrader 5")
    terminal.account = (2, "Demo")
    page.text("histórico do terminal")
    assert page.js("""[...document.querySelectorAll('[aria-label="Sinais em tempo real"] tbody tr')].every(
        row => row.lastElementChild.innerText === 'Histórico')""")
    page.js("""document.querySelector('[aria-label="Sinais em tempo real"]').scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("sinais-reconexao")
    assert not page.errors

def test_lab_stages_preserve_selection_and_use_context_without_implicit_write(chrome_plus):
    from sqlalchemy import inspect
    page,ctx=chrome_plus
    for symbol,tf in (("EURUSD","5 minutos"),("EURUSD","15 minutos"),("GBPUSD","5 minutos")):
        assert ctx.db.save_ohlcv_data(symbol,tf,_bars(135,"5min" if tf=="5 minutos" else "15min"))
    page.route("laboratorio")
    wait_for("opções de estudo",lambda:page.js("document.querySelector('[aria-label=\"Série gravada\"]').options.length>=3"))
    page.js("""(()=>{const e=document.querySelector('[aria-label="Série gravada"]');e.value='EURUSD|M5';e.dispatchEvent(new Event('change'));const b=document.querySelector('[aria-label="Barras da janela"]');b.value=100;b.dispatchEvent(new Event('change'))})()""")
    page.text("EURUSD · M5 · Preparação")
    page.click("Compor")
    page.text("Estudo: EURUSD M5")
    wait_for("opções de composição",lambda:page.js("document.querySelector('[aria-label=\"Ativo / TF do preset\"]').options.length>=3"))
    page.js("""(()=>{const e=document.querySelector('[aria-label="Ativo / TF do preset"]');e.value='EURUSD|M15';e.dispatchEvent(new Event('change'))})()""")
    page.text("Preset: EURUSD M15")
    page.click("Usar contexto do estudo")
    assert page.js("document.querySelector('[aria-label=\"Ativo / TF do preset\"]').value")=="EURUSD|M5"
    assert not inspect(ctx.db.engine).has_table("_preset_revisions")
    page.click("Validar e comparar")
    page.text("A triagem lê o histórico próprio do serviço")
    page.click("Usar contexto do estudo")
    assert page.js("document.querySelector('[aria-label=\"Timeframe da triagem\"]').value")=="M5"
    assert page.js("document.querySelector('[aria-label=\"Símbolos (separados por vírgula)\"]').value")=="EURUSD"
    page.click("Analisar")
    assert page.js("document.querySelector('[aria-label=\"Série gravada\"]').value")=="EURUSD|M5"
    assert page.js("document.querySelector('[aria-label=\"Barras da janela\"]').value")=="100"
    page.js("""(()=>{const e=document.querySelector('[aria-label="Estratégia (intenções do gerador)"]');e.value=[...e.options].filter(o=>o.value).sort((a,b)=>b.text.length-a.text.length)[0].value;e.dispatchEvent(new Event('change'))})()""")
    assert page.js("document.querySelectorAll('.lab-strategy-fields input,.lab-strategy-fields select').length>0")
    page.call("Emulation.setDeviceMetricsOverride",width=1280,height=800,deviceScaleFactor=1,mobile=False)
    page.js("document.documentElement.style.setProperty('--scale','1.3')")
    assert page.js("document.documentElement.scrollWidth===document.documentElement.clientWidth && document.querySelector('#main').scrollWidth===document.querySelector('#main').clientWidth")
    assert not page.errors
