"""Aba Dados em janela, usando somente a base da composição descartável."""
import hashlib
import json
from types import SimpleNamespace

import pytest

from mt5_extracao.api.terminal import TerminalGateway
from mt5_extracao.timeframes import Timeframe
from tests.fakes import FakeMT5
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for  # noqa: F401
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("failure", [False, True])
def test_data_preserves_filter_and_fresh_rows_after_delayed_first_reply(chrome_plus, failure):
    page, ctx = chrome_plus
    # A primeira resposta fica retida no cliente, inclusive no caso de erro.
    # O servidor calcula de fato os dois inventários em bases distintas no tempo.
    page.js("""(() => {
      const read = window.fetch;
      window.fetch = async (...args) => {
        if (!String(args[0]).startsWith('/api/data/base?')) return read(...args);
        window.fetch = read;
        const reply = await read(...args);
        const body = await reply.text();
        return new Promise(resolve => {
          window.releaseInventory = () => resolve(new Response(body, {status: %d}));
        });
      };
    })()""" % (503 if failure else 200))
    page.route("dados")
    wait_for("primeira resposta retida", lambda: page.js("typeof window.releaseInventory === 'function'"))
    page.js("""(() => {
      const input = document.querySelector('[aria-label="Filtrar ativo"]');
      input.focus(); input.value = 'eur'; input.dispatchEvent(new Event('input'));
    })()""")
    ctx.db.save_ohlcv_data("EURUSD", "15 minutos", _bars(120, "15min"))
    ctx.db.save_ohlcv_data("GBPUSD", "15 minutos", _bars(120, "15min"))
    page.click("Atualizar lista")
    page.text("1 visível(is) no filtro")
    page.call("Runtime.evaluate", expression="""(async () => {
      window.releaseInventory();
      await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
    })()""", awaitPromise=True)
    assert page.js("""document.querySelector('[aria-label="Filtrar ativo"]').value""") == "eur"
    assert page.js("""[...document.querySelectorAll('#main tbody tr')].some(r=>r.innerText.includes('EURUSD'))""")
    assert not page.js("""[...document.querySelectorAll('#main tbody tr')].some(r=>r.innerText.includes('GBPUSD'))""")
    assert not page.errors


def test_inventory_opens_exact_new_series_even_with_old_chart_catalog(chrome_plus):
    page, ctx = chrome_plus
    page.route("dados")
    assert ctx.db.save_ohlcv_data("EURUSD", "15 minutos", _bars(130, "15min"))
    stale = ctx.inventory(fresh=True)
    assert [i["timeframe_name"] for i in stale["items"]] == ["M15"]
    assert ctx.db.save_ohlcv_data("EURUSD", "1 minuto", _bars(180, "min"))
    page.click("Atualizar lista")
    page.text("EURUSD M1")
    page.js("""(() => { const f=document.querySelector('[aria-label="Filtrar ativo"]'); f.value='eur'; f.dispatchEvent(new Event('input')); })()""")
    wait_for("marcar M1", lambda: page.js("""(() => {
      const box = document.querySelector('[aria-label="Marcar EURUSD M1"]');
      if (!box) return false;
      box.click(); return true;
    })()"""))
    wait_for("abrir M1", lambda: page.js("""(() => {
      const link = document.querySelector('[aria-label="Gráfico de EURUSD M1"]');
      if (!link) return false;
      link.click();
      return true;
    })()"""))
    wait_for("série exata", lambda: page.js("""!!document.querySelector('[data-loaded="EURUSD|M1"]')"""))
    assert page.js("""document.querySelector('[aria-label="Origem das barras"]').value === "base" """)
    page.text("180 de 1.000 barras")
    page.text("última barra:")
    assert page.js("""document.querySelector('.operate-chart-frame').getBoundingClientRect().top >= document.querySelector('#topbar').getBoundingClientRect().bottom - 1""")
    page.click("Voltar à lista de Dados")
    page.text("EURUSD M1")
    assert page.js("""document.querySelector('[aria-label="Filtrar ativo"]').value === 'eur' && document.querySelector('[aria-label="Marcar EURUSD M1"]').checked""")
    page.js("location.hash='#/operar?symbol=EURUSD&tf=H4&source=base'")
    page.text("Sem barras de EURUSD")
    page.text("Confira a cobertura em Dados")
    assert page.js("""document.querySelector('[aria-label="Timeframe"]').value === 'H4'""")
    assert not page.js("""!!document.querySelector('[data-loaded]')""")
    assert not page.errors


class SeriesTerminal(FakeMT5):
    advance = False

    def terminal_info(self):
        return SimpleNamespace(connected=True, name="QA", company="QA", trade_allowed=False, build=5000)

    def account_info(self):
        return SimpleNamespace(login=11, server="QA", trade_mode=0, trade_allowed=False, currency="USD")

    def symbol_info(self, symbol):
        return SimpleNamespace(custom=False, name=symbol) if symbol in self.symbols else None

    def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
        # O FakeMT5 tem um fim fixo. Desloca esse fim em uma barra na terceira rodada.
        if self.advance and start_pos:
            start_pos -= 1
        return super().copy_rates_from_pos(symbol, timeframe, start_pos, count)


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_incremental_four_series_then_study(chrome_plus):
    page, ctx = chrome_plus
    fake = SeriesTerminal(symbols=["EURUSD", "GBPUSD"])
    ctx.gateway = TerminalGateway(str(ctx.config_path), provider=lambda: fake, cache_seconds=0)
    page.route("dados")
    page.text("Histórico de barras do MT5")

    def update(symbol, tf, initial=False):
        wait_for("seleção da série", lambda: page.js("""(() => {
          const sym = document.querySelector('[aria-label="Símbolo para extração"]');
          const tf = document.querySelector('[aria-label="Timeframe para extração"]');
          if (!tf?.options.length) return false;
          sym.value = %s; sym.dispatchEvent(new Event('input'));
          tf.value = %s; tf.dispatchEvent(new Event('change'));
          return !!tf.value;
        })()""" % (json.dumps(symbol), json.dumps(tf))))
        page.click("Atualizar série")
        phase = "Primeira carga" if initial else "Atualização"
        page.text(f"{phase} concluída · {symbol} {tf} · QA")
        frame = ctx.db.load_ohlcv(symbol, Timeframe[tf].label)
        assert len(frame) and frame.time.is_unique and frame.time.is_monotonic_increasing
        return frame

    def fingerprint(df):
        return hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()

    chosen = [("EURUSD", "M1"), ("EURUSD", "M15"), ("GBPUSD", "M5"), ("GBPUSD", "H1")]
    before = {item: update(*item, initial=True) for item in chosen}
    for item in chosen:
        assert fingerprint(update(*item)) == fingerprint(before[item])
        page.text("0 novas")
    fake.advance = True
    for item in chosen:
        frame = update(*item)
        page.text("1 nova ·")
        assert len(frame) == len(before[item]) + 1
        assert fingerprint(frame.iloc[:-1]) == fingerprint(before[item])
        print(item, len(frame), fingerprint(before[item]), fingerprint(frame))
    page.capture("incremental")
    page.click("Estudar série")
    page.text("Analisar · estudo persistido")
    wait_for("origem GBPUSD H1", lambda: page.js(
        """document.querySelector('select[aria-label="Série gravada"]')?.value === "GBPUSD|H1" """))


def test_settings_theme_survives_navigation_and_shutdown_never_claims_success_without_owner(chrome_plus):
    page, _ = chrome_plus
    page.route("configuracoes")
    page.text("Aparência")
    for value, expected in [("claro", "light"), ("escuro", "dark")]:
        assert page.js("""(() => {
          const select = document.querySelector('select[aria-label="Tema"]');
          if (!select) return false;
          select.value = "%s";
          select.dispatchEvent(new Event("change", {bubbles: true}));
          return document.documentElement.dataset.theme === "%s";
        })()""" % (value, expected))
    page.route("dados")
    page.text("Atualizar lista")
    page.call("Page.reload")
    page.text("Atualizar lista")
    assert page.js("document.documentElement.dataset.theme") == "dark"
    page.route("configuracoes")
    page.click("Sobre e sessão")
    page.click("Encerrar o MT5 Plus")
    page.text("MT5 e os robôs não são afetados")
    page.click("Cancelar")
    wait_for("cancelamento", lambda: page.js("!document.querySelector('dialog')"))
    assert not page.js("document.body.innerText.includes('MT5 Plus encerrado')")
    page.click("Encerrar o MT5 Plus")
    page.click("Confirmar")
    page.text("Não há controle de encerramento para esta sessão")
    assert not page.js("document.body.innerText.includes('MT5 Plus encerrado')")
    page.route("operar")
    page.click("Boleta de simulação")
    page.text("Sem intenções")


@pytest.fixture
def owner_window(monkeypatch, request):
    import threading
    from tests import test_mt5_plus_simulation_browser as browser
    build = browser.create_app
    called = threading.Event()

    def with_owner(ctx, guard):
        return build(ctx, guard, shutdown=called.set)

    monkeypatch.setattr(browser, "create_app", with_owner)
    page, _ = request.getfixturevalue("chrome_plus")
    return page, called


def test_browser_shutdown_reports_only_the_request_after_confirmation(owner_window):
    page, called = owner_window
    page.route("configuracoes")
    page.click("Sobre e sessão")
    page.click("Encerrar o MT5 Plus")
    page.click("Cancelar")
    wait_for("fechar confirmação", lambda: page.js("!document.querySelector('dialog')"))
    assert not called.is_set()
    page.click("Encerrar o MT5 Plus")
    page.click("Confirmar")
    page.text("Encerramento solicitado")
    assert called.wait(2)
    assert page.js("""[...document.querySelectorAll("button")].some(b =>
        b.innerText === "Encerrar o MT5 Plus" && b.disabled)""")
    assert not page.js("document.body.innerText.includes('MT5 Plus encerrado')")


def test_hidden_series_are_named_and_changing_selection_revokes_confirmation(chrome_plus):
    page, ctx = chrome_plus
    for symbol, tf in (("EURUSD", 5), ("EURUSD", 15), ("GBPUSD", 5)):
        ctx.db.save_ohlcv_data(symbol, f"{tf} minutos", _bars(400, f"{tf}min"))
    page.route("dados")
    page.text("GBPUSD M5")

    def filter_by(value):
        page.js("""(() => {
          const field = document.querySelector('[aria-label="Filtrar ativo"]');
          field.value = %s; field.dispatchEvent(new Event('input'));
        })()""" % json.dumps(value))

    def anchor():
        return page.js("""[...document.querySelectorAll('button')].find(e=>e.innerText === 'Revisar lote')
                        .getBoundingClientRect().toJSON()""")

    original = anchor()
    filter_by("EUR")
    page.click("Marcar visíveis")
    assert anchor() == original
    filter_by("GBP")
    page.text("2 séries selecionadas fora do filtro")
    assert anchor() == original
    assert page.js("""[...document.querySelectorAll('.inventory tbody input:checked')].length""") == 0
    page.click("Ver seleção")
    page.text("Série selecionada")
    assert sorted(page.js("""[...document.querySelectorAll(".inventory table:first-child")][0]
        ? [...document.querySelector(".inventory table").tBodies[0].rows].map(r=>r.cells[0].innerText)
        : []""")) == ["EURUSD M15", "EURUSD M5"]
    page.click("Revisar lote")
    page.text("Revisão do lote")
    page.click("Marcar visíveis")
    page.text("Revise o lote novamente")
    assert not page.js("""document.querySelector('section[aria-label="Bateria de backtests"]') !== null""")
    page.click("Desmarcar visíveis")
    page.text("2 séries selecionadas fora do filtro")
    # Resposta tardia da abertura não pode restaurar a confirmação invalidada.
    page.js("""(() => {
      const send = window.fetch;
      window.fetch = async (...args) => {
        if (!String(args[0]).includes('/api/backtests/options')) return send(...args);
        window.fetch = send;
        const reply = await send(...args);
        return new Promise(resolve => { window.supplyOptions = () => resolve(reply); });
      };
    })()""")
    page.click("Revisar lote")
    wait_for("catálogo retido", lambda: page.js("typeof window.supplyOptions === 'function'"))
    page.click("Limpar tudo")
    page.call("Runtime.evaluate", expression="""(async () => {
        window.supplyOptions(); await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
    })()""", awaitPromise=True)
    page.text("0 ativos · 0 séries")
    assert not page.js("""document.body.innerText.includes("Confirmar execução")""")
    page.click("Preparar coleta")
    assert page.js("""document.querySelector('[aria-label="Símbolo para extração"]').value""") == "GBPUSD"
    assert page.js("""document.querySelector('[aria-label="Timeframe para extração"]').value""") == "M5"
    assert not page.errors


def test_dossier_edit_keeps_previous_document_identified_and_opens_correct_snapshot(chrome_plus):
    page, ctx = chrome_plus
    assert ctx.db.save_ohlcv_data("EURUSD", "5 minutos", _bars(135, "5min"))
    page.js("location.hash='#/dossie?symbol=EURUSD&tf=M5'")
    page.text("135 barras")
    page.click("Gerar dossiê")
    page.text("fotografia gerada")
    first = page.js("""document.querySelector('a[download]').getAttribute('href')""")
    assert first.startswith('/api/dossier/')
    page.js("""(() => { const m=document.querySelector('[aria-label="Modo do dossiê"]');m.value='robot';m.dispatchEvent(new Event('change')); })()""")
    page.text("Configuração alterada")
    page.text("Abrir fotografia anterior")
    assert page.js("""document.querySelector('a[download]').getAttribute('href')""") == first
    assert page.js("""document.querySelector('[aria-label="Início da janela"]').getClientRects().length === 0""")
    page.click("Gerar dossiê")
    wait_for('nova fotografia de robô', lambda: page.js("""(() => {const a=document.querySelector('a[download]');return a && a.textContent==='Baixar HTML' && a.getAttribute('href')!==%s;})()""" % json.dumps(first)))
    second = page.js("""document.querySelector('a[download]').getAttribute('href')""")
    assert second.startswith('/api/dossier/') and second != first
    pair = page.call('Runtime.evaluate', expression="""(async()=>{
      const texts=await Promise.all([%s,%s].map(url=>fetch(url).then(x=>x.text())));
      return texts.map(t=>{const doc=new DOMParser().parseFromString(t,'text/html');const obj=JSON.parse(doc.getElementById('dashboard-data').textContent);return [JSON.parse(new TextDecoder().decode(Uint8Array.from(atob(obj.content),c=>c.charCodeAt(0)))).subject.mode,obj.integrity.digest];});})()""" % (json.dumps(first),json.dumps(second)), awaitPromise=True,returnByValue=True)
    assert pair['result']['value'] == [['asset',first.split('/')[-1].split('.')[0]], ['robot',second.split('/')[-1].split('.')[0]]]
    route = page.js("location.hash")
    assert "mode=robot" in route and "robot=" in route
    selected = page.js("document.querySelector('[aria-label=Robô]').value")
    page.call("Page.reload", ignoreCache=True)
    page.text("Gerar dossiê")
    wait_for('formulário do robô reaberto', lambda: page.js("""(() => {const m=document.querySelector('[aria-label="Modo do dossiê"]');return m && m.value==='robot' && document.querySelector('[aria-label="Robô"]').value===%s;})()""" % json.dumps(selected)))
    assert page.js("location.hash") == route
    assert not page.errors

def test_local_quality_and_strategy_premises_show_short_series(chrome_plus):
    page,ctx=chrome_plus
    assert ctx.db.save_ohlcv_data("QA135","15 minutos",_bars(135,"15min"))
    page.route("dados")
    page.js("""(()=>{const f=document.querySelector('[aria-label="Filtrar ativo"]');f.value='QA135';f.dispatchEvent(new Event('input'))})()""")
    wait_for("qualidade QA135",lambda:page.js("""(()=>{const a=[...document.querySelectorAll('button,a')].find(e=>e.getAttribute('aria-label')?.includes('Qualidade de QA135 M15')||e.closest('tr')?.innerText.includes('QA135')&&e.textContent==='Qualidade');if(!a)return false;a.click();return true})()"""))
    page.text("135 barras locais · Cobertura ainda não verificada")
    page.click("Verificar série local")
    page.text("Estrutura OHLC e horários verificados na amostra")
    page.text("135 de 135 barras")
    page.capture("qualidade-local")
    page.route("backtests")
    wait_for("controles de estratégia",lambda:page.js("""(()=>{const e=document.querySelector('[aria-label="Ativo"]');if(!e||![...e.options].some(o=>o.value==='QA135'))return false;e.value='QA135';e.dispatchEvent(new Event('change'));const s=document.querySelector('[aria-label="Estratégia"]');s.value='ema_atr';s.dispatchEvent(new Event('change'));return true})()"""))
    wait_for("revisão antes de executar",lambda:page.js("document.querySelector('[aria-label=\"Premissas do backtest\"] h3')?.textContent==='Revisão antes de executar'"))
    page.text("135 barras")
    page.text("indicadores exigem até 200")
    page.text("não há aquecimento suficiente")
    page.capture("premissas")
    assert not page.errors


def test_activity_search_reopens_exact_dossier_and_preserves_messages(chrome_plus):
    """Duas fotografias reais da API; a primeira é encontrada pelo ID integral sem regenerar."""
    page, ctx = chrome_plus
    ctx.db.save_ohlcv_data("EURUSD", "5 minutos", _bars(135, "5min"))
    page.js("location.hash='#/dossie?symbol=EURUSD&tf=M5'")
    page.text("135 barras")
    page.click("Gerar dossiê")
    page.text("fotografia gerada")
    first = page.js("document.querySelector('a[download]').getAttribute('href')").split("/")[-1].split(".")[0]
    page.js("""(()=>{const m=document.querySelector('[aria-label="Modo do dossiê"]');m.value='robot';m.dispatchEvent(new Event('change'));})()""")
    page.click("Gerar dossiê")
    wait_for("segunda fotografia",lambda:page.js("document.querySelector('a[download]')?.getAttribute('href')?.includes('.html') && !document.querySelector('a[download]').getAttribute('href').includes("+json.dumps(first)+")"))
    refs=[e["reference"] for e in ctx.events.since()[0] if e.get("reference",{}).get("type")=="dossier"]
    assert len(refs)==2 and refs[0]["id"]==first
    page.route("atividade")
    page.text("Eventos da sessão (tempo real)")
    page.js("""(()=>{const q=document.querySelector('[aria-label="Buscar eventos"]');q.value=%s;q.dispatchEvent(new Event('input'));})()""" % json.dumps(first))
    wait_for("evento exato",lambda:page.js("document.querySelectorAll('summary[data-event-action]').length===1"))
    page.js("document.querySelector('summary[data-event-action]').click()")
    page.text(first)
    page.text("Corte UTC:")
    link=page.js("document.querySelector('.activity-reference a[target=_blank]').getAttribute('href')")
    assert link==f"/api/dossier/{first}.html?plus_layout=true"
    result=page.call("Runtime.evaluate",expression="""fetch(%s).then(r=>r.text()).then(t=>{let doc=new DOMParser().parseFromString(t,'text/html');return JSON.parse(doc.getElementById('dashboard-data').textContent).integrity.digest})"""%json.dumps(link),awaitPromise=True,returnByValue=True)
    assert result["result"]["value"]==first
    assert len([e for e in ctx.events.since()[0] if e.get("reference",{}).get("type")=="dossier"])==2
    page.capture("atividade-fotografia")
    assert not page.errors


def test_ledger_empty_partial_complete_and_import_failure(chrome_plus):
    from mt5_extracao.trade_analytics import ledger
    from mt5_extracao.robots import catalog, backtest, store
    page,ctx=chrome_plus
    page.js("location.hash='#/performance?aba=livro'")
    page.text("Análises ainda indisponíveis")
    page.text("Abrir Backtests")
    assert page.js("![...document.querySelectorAll('button')].some(b=>['Relatório','Comparar modos','Simular regras'].includes(b.textContent)&&!b.disabled)")
    # Falha de transporte controlada só para a primeira importação. Nenhum serviço externo.
    page.js("""(()=>{const f=window.fetch;window.fetch=(...a)=>{if(a[0]==='/api/trades/import'){window.fetch=f;return Promise.resolve(new Response(JSON.stringify({message:'Falha QA'}),{status:503}));}return f(...a);};})()""")
    page.click("Importar backtests gravados")
    page.text("Falha na importação")
    page.text("Análises ainda indisponíveis")
    store.save_run(ctx.db,dict(run_id="QA-parcial",robot_key="mql5:QA",source="strategy tester",
        symbol="EURUSD",timeframe="M5",data_start="2026-01-01",data_end="2026-01-02",bars=100,
        created_at="2026-01-02 12:00:00",metrics={"trades":1,"net_profit":5},
        equity=[],trades=[["2026-01-02T12:00:00",5,1]]))
    assert not ledger.runs(ctx.db)
    page.click("Importar backtests gravados")
    page.text("Importação: 1 run(s) lido(s), 1 operação(ões)")
    page.text("Origem: mql5_tester · parcial")
    page.text("Comparação exige entradas e direções completas")
    assert page.js("[...document.querySelectorAll('button')].find(b=>b.textContent==='Comparar modos').disabled")
    assert page.js("![...document.querySelectorAll('button')].find(b=>b.textContent==='Relatório').disabled")
    assert page.js("[...document.querySelectorAll('button')].find(b=>b.textContent==='Simular regras').disabled")
    page.js("[...document.querySelectorAll('button')].find(b=>b.textContent==='Relatório').click()")
    page.text("POR ATIVO")
    page.text("1 sem horário de entrada")
    assert "+5,00" in page.js("document.querySelector('#main').innerText")
    page.capture("livro-parcial")
    ledger.save_trades(ctx.db,"QA-incompativel",[{"entry_time":"2026-01-02T11:00:00","exit_time":"2026-01-02T12:00:00","direction":1,"pnl":5,"volume":1}],robot_key="mql5:QA",symbol="NADA",timeframe="M5",source="mql5")
    page.click("Importar backtests gravados")
    page.text("2 run(s) no livro")
    page.js("""(()=>{const e=document.querySelector('[aria-label="Run do livro"]');e.value='QA-incompativel';e.dispatchEvent(new Event('change'));})()""")
    page.text("Sem série local nem referência congelada")
    assert page.js("[...document.querySelectorAll('button')].find(b=>b.textContent==='Comparar modos').disabled")
    ctx.db.save_ohlcv_data("EURUSD","5 minutos",_bars(800))
    robot=catalog.get_robot(catalog.load_catalog(None,ctx.db),"python:donchian")
    ctx.db.save_symbol_spec("EURUSD", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    run=backtest.run_python(ctx.db,None,robot,"EURUSD","M5")
    assert run["metrics"]["trades"]>0
    page.click("Importar backtests gravados")
    page.text("3 run(s) no livro")
    page.js("""(()=>{const e=document.querySelector('[aria-label="Run do livro"]');e.value=%s;e.dispatchEvent(new Event('change'));})()"""%json.dumps(run["run_id"]))
    wait_for("modos compatíveis",lambda:page.js("![...document.querySelectorAll('button')].find(b=>b.textContent==='Comparar modos').disabled"))
    assert page.js("[...document.querySelectorAll('label')].filter(l=>l.textContent.toLowerCase().includes('martingale')&&l.querySelector('input[type=checkbox]')).every(l=>l.querySelector('input').disabled)")
    page.capture("livro-completo")
    page.click("Limpar modos")
    assert page.js("[...document.querySelectorAll('button')].find(b=>b.textContent==='Comparar modos').disabled")
    page.click("Marcar todos os modos compatíveis")
    page.click("Comparar modos")
    page.text("Referência reproduzida")
    page.text("Gradiente direcional")
    assert not page.errors
