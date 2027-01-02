"""Jornadas da mesa de Operar com o mesmo navegador e sessão local do Plus."""
import json
import time

from mt5_extracao.api.terminal import TerminalGateway
from tests.test_mt5_plus_simulation_browser import _desk_input, chrome_plus, wait_for
from tests.test_plus_market_flow import BookInfo, MarketFeed, PriceTick, remote_feed


def open_market(chrome_plus, width=1280, height=800):
    page, ctx = chrome_plus
    feed = MarketFeed()
    feed.running = True
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed, cache_seconds=0)
    feed.trades = [(feed.stamp-5000, 120, 3., 8 | 64), (feed.stamp-3000, 120.01, 2., 8),
                   (feed.stamp-1000, 120.02, 12., 8 | 32)]
    page.call("Emulation.setDeviceMetricsOverride", width=width, height=height, deviceScaleFactor=1, mobile=False)
    page.route("performance")
    page.text("Performance")
    page.js("""localStorage.setItem('mt5p.tf','M1');localStorage.setItem('mt5p.symbol','QA');
             localStorage.setItem('mt5p.source','terminal')""")
    page.route("operar")
    page.text("MT5 · leitura")
    page.text("120.02")
    return page, feed


def tool(page, name):
    selector = json.dumps(".flow-menu button")
    wait_for(name, lambda: page.js(f"""(() => {{
      const b = [...document.querySelectorAll({selector})].find(b => !b.hidden && b.innerText === {json.dumps(name)});
      if (!b) return false;
      b.click(); return true;
    }})()"""))


class MultiMarket(MarketFeed):
    """Preços artificiais com passos diferentes na mesma janela e conta."""
    contracts = {"QA-WIN": (131000., 5., 0), "QA-WDO": (5300.5, .5, 1), "QA-EURUSD": (1.10002, .00001, 5)}

    def __init__(self):
        super().__init__()
        self.running = True
        self.symbols = list(self.contracts)

    def symbol_info(self, symbol):
        _, step, digits = self.contracts[symbol]
        description = {"QA-WIN": "Mini índice", "QA-WDO": "Mini dólar", "QA-EURUSD": "Euro contra dólar"}
        return super().symbol_info(symbol)._replace(point=10.**-digits, digits=digits, trade_tick_size=step,
                                                     description=description[symbol])

    def symbol_info_tick(self, symbol):
        bid, step, digits = self.contracts[symbol]
        return PriceTick(int(time.time()*1000), bid, round(bid + 2*step, digits))

    def market_book_get(self, symbol):
        tick = self.symbol_info_tick(symbol)
        return [BookInfo(1, tick.ask, 40, 40.), BookInfo(2, tick.bid, 10, 10.)]

    def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
        bid, step, digits = self.contracts[symbol]
        rows = super().copy_rates_from_pos(symbol, timeframe, start_pos, count)
        for key in ("open", "high", "low", "close"):
            rows[key] = (bid + ((rows[key]-120.)*100).round()*step).round(digits)
        return rows


def test_desk_preserves_each_contract_step_across_b3_and_forex(chrome_plus):
    page, ctx = chrome_plus
    feed = MultiMarket()
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed)
    page.route("performance")
    page.text("Performance")
    page.js("""localStorage.setItem('mt5p.symbol','QA-WIN');localStorage.setItem('mt5p.tf','M1');
               localStorage.setItem('mt5p.source','terminal');
               localStorage.setItem('mt5p.watch',JSON.stringify(['QA-WDO','QA-EURUSD','QA-WIN']))""")
    page.route("operar")
    page.text("MT5 · leitura")
    for name, bid, ask, stop, target in [
            ("QA-WIN", "131000", "131010", "130970", "131070"),
            ("QA-WDO", "5300.5", "5301.5", "5297.5", "5307.5"),
            ("QA-EURUSD", "1.10002", "1.10004", "1.09996", "1.10016")]:
        if name != "QA-WIN":
            tool(page, "Cotações")
            page.click(name)
        wait_for(name, lambda: page.js(f"document.querySelector('.chart-box').dataset.loaded === '{name}|M1'"))
        assert not page.js("document.querySelector('.market-desk').open")
        page.click("Mesa SIM")
        page.text(f"{name} · M1 · Terminal · Bid {bid} / Ask {ask}")
        tool(page, "Escada")
        page.text("Ofertas MT5")
        assert page.js("document.querySelector('.best-ask td:nth-child(2)').innerText") == ask
        page.click("Comprar a mercado")
        page.text(f"stop {stop} · alvo {target}")
        page.click("Cancelar")
        wait_for("fechar a prévia", lambda: page.js("!document.querySelector('dialog[open]')"))
    assert not feed.calls and not page.errors


def test_cursor_inspects_the_candle_and_tick_count_in_both_modes(chrome_plus):
    page, feed = open_market(chrome_plus)
    for mode in ("consulta", "SIM"):
        if mode == "SIM":
            page.click("Mesa SIM")
            page.text("Terminal · Bid 120.00")
        x, y = page.js("""(() => { const r = document.querySelector('.chart-box').getBoundingClientRect();
          return [r.left + r.width * .4, r.top + Math.min(125, r.height/2)]; })()""")
        page.call("Input.dispatchMouseEvent", type="mouseMoved", x=x, y=y)
        wait_for("janela da vela", lambda: page.js("!document.querySelector('.trade-candle').hidden"))
        values = page.js("document.querySelector('.trade-candle').innerText")
        assert all(k in values for k in ("Abertura", "Máxima", "Mínima", "Fechamento", "Ticks"))
        assert not page.js("document.querySelector('.trade-candle').innerText.includes('NaN')")
        stamp = page.js("window.savedStamp = document.querySelector('.trade-candle strong').firstChild;savedStamp.textContent")
        page.call("Input.dispatchMouseEvent", type="mouseMoved", x=x+55, y=y)
        wait_for("mesma célula em outra vela", lambda: page.js("savedStamp.textContent") != stamp)
        assert page.js("savedStamp === document.querySelector('.trade-candle strong').firstChild")
        page.call("Input.dispatchMouseEvent", type="mouseMoved", x=1, y=1)
        wait_for("fechar dados da cruz", lambda: page.js("document.querySelector('.trade-candle').hidden"))
    assert not page.errors and not feed.calls


def test_tick_with_only_ask_change_preserves_bid_and_reprices_an_idle_ticket(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00 / Ask 120.02")
    page.js("""window.sameBid = document.querySelector('.flow-ribbon .good').firstChild;
               window.sameAsk = document.querySelector('.flow-ribbon .bad').firstChild""")
    reads = len(feed.counts)
    # A biblioteca já agenda o desenho. A mudança precisa chegar à mesa
    # antes desse primeiro quadro, inclusive se só a oferta de venda mudar.
    page.js("""(() => {
      const raf = requestAnimationFrame, queue = [];
      window.requestAnimationFrame = fn => -queue.push(fn);
      window.resumeQuoteFrames = () => {
        window.requestAnimationFrame = raf;
        queue.forEach(fn => raf(fn));
      };
    })()""")
    try:
        feed.ask = 12005
        wait_for("preço entregue à boleta antes do quadro", lambda: page.js(
            "document.querySelector('.trade-quick').textContent.includes('120.05')"))
    finally:
        page.js("window.resumeQuoteFrames()")
    wait_for("venda da fonte e compra da boleta", lambda: page.js("""(() => {
        const quote = document.querySelector('.flow-ribbon');
        return quote.querySelector('.bad').innerText === '120.05' && quote.innerText.includes('5 ticks')
          && document.querySelector('.trade-quick').innerText.includes('120.05');
    })()"""))
    assert len(feed.counts) > reads
    assert page.js("sameAsk === document.querySelector('.flow-ribbon .bad').firstChild && sameAsk.data === '120.05'")
    assert page.js("sameBid === document.querySelector('.flow-ribbon .good').firstChild && sameBid.data === '120.00'")
    assert not page.js("document.querySelector('.market-order')") and not feed.calls and not page.errors


def test_frame_recordings_do_not_share_queued_callbacks(chrome_plus):
    """O último callback de um gesto pode chegar durante a medição seguinte."""
    from scripts.benchmark_plus_quadros import FRAMES, STATS

    page, _ = chrome_plus
    result = page.js("""(() => {
        const queue = [], requestAnimationFrame = cb => queue.push(cb);
        const fire = t => queue.splice(0).forEach(cb => cb(t));
        %s; fire(10); fire(27); %s;
        %s; fire(100);
        for (let i=1; i<=19; i++) fire(100 + 16 * i);
        fire(504);
        return %s;
    })()""" % (FRAMES, STATS, FRAMES, STATS))
    assert result == dict(frames=21, median_ms=16, p95_ms=16, p99_ms=100, max_ms=100,
                          dropped_gt_25ms=1, dropped_gt_50ms=1)
    assert not page.errors


def _chart_with_three_studies(chrome_plus, count, *, running=True):
    page, ctx = chrome_plus
    feed = MarketFeed()
    feed.running = running
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed)
    page.call("Emulation.setDeviceMetricsOverride", width=1600, height=1000, deviceScaleFactor=1, mobile=False)
    page.route("performance")
    page.text("Performance")
    page.js("""localStorage.setItem('mt5p.tf','M1');localStorage.setItem('mt5p.symbol','QA');
        localStorage.setItem('mt5p.source','terminal');localStorage.setItem('mt5p.count',String(%d));
        localStorage.setItem('mt5p.indicators',JSON.stringify([
          'trend.alligator_jaw_13','momentum.rsi_14','momentum.cci_20']))""" % count)
    page.js("location.hash='#/operar?destino=mesa'")
    page.text("Restaurar painéis")
    page.text("indicadores até a vela fechada")
    wait_for("três painéis", lambda: page.js("document.querySelector('.chart-box').dataset.paneCount === '3'"))
    assert count in feed.counts
    return page, feed


def test_line_preview_is_local_reversible_and_persistent_without_refreshing_market(chrome_plus):
    page, ctx = chrome_plus
    page.js("""localStorage.setItem('mt5p.lineStyles.v1','[{"id":"trend.alligator_jaw_13","tone":"bad","width":"99","pattern":"oops"}]')""")
    # Manter a mesma vela durante a edição, mesmo na virada do minuto do host.
    page, feed = _chart_with_three_studies(chrome_plus, 300, running=False)
    label = '.operate-legend-item[data-indicator="trend.alligator_jaw_13"]'
    swatch = f"document.querySelector({json.dumps(label)}).querySelector('canvas').toDataURL()"
    wait_for("legenda da mandíbula", lambda: page.js(f"!!document.querySelector({json.dumps(label)})"))
    initial = page.js(swatch)
    reads = len(feed.counts)
    page.js("performance.clearResourceTimings()")
    page.js(f"document.querySelector({json.dumps(label)}).click()")
    assert page.js("document.querySelector('.line-preferences select').value") == "trend.alligator_jaw_13"
    assert page.js("[...document.querySelectorAll('.line-preferences select')].slice(1).every(e=>!e.value)")
    preview = "document.querySelector('.line-preferences canvas').toDataURL()"
    plain = page.js(preview)

    def select(name, value):
        page.js("""(() => {
          const el = document.querySelector('[aria-label="' + %s + '"]');
          el.value = %s; el.dispatchEvent(new Event('change'));
        })()""" % (json.dumps(name), json.dumps(value)))

    select("Cor da linha", "amber")
    select("Espessura da linha", "4")
    select("Padrão da linha", "dot")
    page.text("Prévia no gráfico")
    changed = page.js(swatch)
    assert page.js(preview) != plain
    assert changed != initial and page.js("localStorage.getItem('mt5p.lineStyles.v1').includes('bad')")
    page.js("""document.querySelector('.line-preferences select').dispatchEvent(
        new KeyboardEvent('keydown',{key:'Escape',bubbles:true}))""")
    assert page.js(swatch) == initial and page.js("document.querySelector('.line-preferences').hidden")
    page.click("Ajustar linhas")
    select("Cor da linha", "amber")
    select("Espessura da linha", "4")
    select("Padrão da linha", "dot")
    page.click("Salvar traço")
    page.text("Traço salvo neste navegador")
    assert json.loads(page.js("localStorage.getItem('mt5p.lineStyles.v1')")) == [
        {"id": "trend.alligator_jaw_13", "tone": "amber", "width": "4", "pattern": "dot"}]
    page.click("Padrão da linha")
    assert page.js(swatch) == initial
    page.click("Desfazer prévia")
    assert page.js(swatch) == changed
    # A leitura da vela atual continua. O ajuste não volta a carregar a série.
    feed.bid, feed.ask = 12001, 12003
    page.text("120.03")
    assert len(feed.counts) > reads
    assert all(size == 1 for size in feed.counts[reads:])
    assert not page.js(r"performance.getEntriesByType('resource').some(e => /\/api\/chart\/(bars|indicators)\b/.test(e.name))")
    # Um fechamento legítimo renova os dados e preserva o traço escolhido.
    with ctx.gateway._lock:
        ctx.sim_clock = ((feed.owner, "Somente Teste"), 60000)
        feed.stamp += 60000
        feed.bid, feed.ask = 12002, 12004
    page.text("120.04")
    wait_for("indicadores recalculados", lambda: page.js(r"""performance.getEntriesByType('resource')
        .some(e => e.name.endsWith('/api/chart/indicators'))"""))
    assert feed.counts[reads:].count(300) == 1 and page.js(swatch) == changed
    page.route("performance")
    page.text("Performance")
    page.route("operar")
    page.text("indicadores até a vela fechada")
    wait_for("retomada do traço", lambda: page.js(f"!!document.querySelector({json.dumps(label)}) && {swatch} === {json.dumps(changed)}"))
    page.js(f"document.querySelector({json.dumps(label)}).click()")
    page.click("Padrão da linha")
    page.click("Salvar traço")
    assert page.js(swatch) == initial and page.js("localStorage.getItem('mt5p.lineStyles.v1')") == "[]"
    assert not page.errors


def test_line_styles_in_b3_preserve_market_settings_and_direction_colors(chrome_plus):
    page, feed = open_market(chrome_plus)
    saved = '[{"id":"momentum.cci_20","tone":"sky"}]'
    page.js("""localStorage.setItem('mt5p.lineStyles.v1',%s);
        sessionStorage.setItem('treino.mt5p.indicators',JSON.stringify([
          'momentum.cci_20','price.return_5','volume.ticks']))""" % json.dumps(saved))
    page.click("Treino B3")
    page.text("WIN.SIM1 · M1 · Treino B3")
    page.text("faltam 240")
    picker = ".line-preferences select"
    page.click("Ajustar linhas")
    assert sorted(page.js(f"Array.from(document.querySelector('{picker}').options, x => x.value)")) == [
        "momentum.cci_20", "price.return_5"]

    def choose(number, value):
        page.js("""(() => {
          const el = document.querySelectorAll('.line-preferences select')[%d];
          el.value = %s; el.dispatchEvent(new Event('change'));
        })()""" % (number, json.dumps(value)))

    choose(0, "price.return_5")
    page.text("As cores de alta e baixa são fixas.")
    assert page.js("document.querySelectorAll('.line-preferences select')[1].disabled")
    choose(2, "4")
    choose(0, "momentum.cci_20")
    assert not page.js("document.querySelectorAll('.line-preferences select')[1].value")
    choose(1, "violet")
    choose(3, "dash")
    preview = "document.querySelector('.line-preferences canvas').toDataURL()"
    sample = page.js(preview)
    page.js("""document.documentElement.dataset.theme =
        document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
        document.dispatchEvent(new Event('mt5p:theme'))""")
    assert page.js(preview) != sample
    page.click("Salvar traço")
    page.text("Traço salvo nesta aba do treino")
    page.click("Próximo fechamento")
    page.text("faltam 239")
    assert json.loads(page.js("sessionStorage.getItem('treino.mt5p.lineStyles.v1')")) == [
        {"id": "momentum.cci_20", "tone": "violet", "pattern": "dash"}]
    assert page.js("localStorage.getItem('mt5p.lineStyles.v1')") == saved
    assert not feed.calls and not page.errors


def _measure_periods(chrome_plus, count, repeats):
    """Medir do change ao segundo callback de quadro após o desenho. Sempre reler a fonte."""
    from math import ceil
    page, feed = _chart_with_three_studies(chrome_plus, count)
    samples = []
    for n in range(repeats+1):
        tf = "M5" if n % 2 == 0 else "M1"
        page.js("""(() => {
          const tf = document.querySelector('.operate-chart-header [aria-label="Timeframe"]');
          const box = document.querySelector('.chart-box');
          const target = %s;
          window.switchDuration = null;
          const monitor = new MutationObserver(() => {
            if (box.dataset.loaded !== 'QA|' + target) return;
            monitor.disconnect();
            requestAnimationFrame(() => requestAnimationFrame(() => {
              window.switchDuration = performance.now() - start;
            }));
          });
          monitor.observe(box, {attributes: true, attributeFilter: ['data-loaded']});
          const start = performance.now();
          tf.value = target;
          tf.dispatchEvent(new Event("change"));
        })()""" % json.dumps(tf))
        duration = wait_for("trocar período e pintar", lambda: page.js("window.switchDuration"))
        assert page.js("document.querySelector('.chart-box').dataset.paneCount === '3'")
        if n:
            samples.append(duration)
    assert feed.counts.count(count) >= repeats + 2
    assert not page.js("document.querySelector('.market-desk').open") and not page.errors and not feed.calls
    return {k: round(sorted(samples)[ceil(q*len(samples))-1], 2)
            for k, q in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99))}


def test_frame_timing_in_consultation_with_5000_candles_and_three_indicators(chrome_plus):
    """Mesmo relógio do benchmark do Laboratório. Mede a máquina sem usar seus tempos como gate do CI."""
    _measure_chart_gestures(chrome_plus, whole=True)


def _measure_chart_gestures(chrome_plus, whole):
    from scripts.benchmark_plus_quadros import FRAMES, STATS

    page, feed = _chart_with_three_studies(chrome_plus, 5000)
    if whole:
        # Também depois de mudar o zoom inicial, manter o gesto no histórico inteiro.
        _enquadrar(page, "all")
        page.js("requestAnimationFrame(() => requestAnimationFrame(() => window.fitReady = true))")
        wait_for("enquadrar histórico", lambda: page.js("window.fitReady"))
    x, y = page.js("""(() => { const r = document.querySelector('.chart-box').getBoundingClientRect();
                       return [r.left + r.width * .48, r.top + 120]; })()""")

    def mouse(event, px=x, **kwargs):
        page.call("Input.dispatchMouseEvent", type=event, x=px, y=y, **kwargs)

    mouse("mouseMoved")
    wait_for("inspeção por cruz", lambda: page.js("!document.querySelector('.trade-candle').hidden"))
    timings = {}
    for action in ("cruz", "zoom", "pan"):
        page.js(FRAMES)
        if action == "pan":
            mouse("mousePressed", button="left", clickCount=1)
        for n in range(40):
            if action == "zoom":
                mouse("mouseWheel", deltaX=0, deltaY=(-120 if n < 20 else 120))
            elif action == "pan":
                mouse("mouseMoved", x+n*6, button="left", buttons=1)
            else:
                mouse("mouseMoved", x-n*6)
            time.sleep(.03 if action == "zoom" else .016)
        if action == "pan":
            mouse("mouseReleased", x+240, button="left", clickCount=1)
        wait_for("quadros do gráfico", lambda: page.js("window.__f.length > 3"))
        timings[action] = page.js(STATS)
    print("Quadros da mesa, 5.000 velas e 3 estudos, 1600×1000", page.call("Browser.getVersion")["product"], timings)
    assert all(0 < t["median_ms"] <= t["p95_ms"] <= t["p99_ms"] for t in timings.values())
    assert not page.js("document.querySelector('.market-desk').open") and not feed.calls and not page.errors


def test_direct_desk_is_read_only_until_simulation_is_chosen(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.js("location.hash='#/operar?destino=mesa'")
    page.text("Restaurar painéis")
    page.text("120.02")
    assert not page.js("document.querySelector('.market-desk').open")
    assert not page.js("performance.getEntriesByType('resource').some(e=>e.name.endsWith('/api/simulation/market'))")
    tool(page, "Tempos")
    page.text("Alvo de 20 ms")
    assert page.js("""document.querySelector('[aria-label="Ritmo de leitura do MT5"]').value === "fast" """)
    assert not feed.calls and not page.js("document.querySelector('.market-desk').open")
    page.click("Restaurar painéis")
    page.text("Ampliar mesa")
    assert not page.errors


def test_search_preserves_the_order_draft_until_an_explicit_symbol_change(chrome_plus):
    page, ctx = chrome_plus
    feed = MultiMarket()
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed)
    page.route("performance")
    page.text("Performance")
    page.js("""localStorage.setItem('mt5p.symbol','QA-WIN');localStorage.setItem('mt5p.tf','M1');
               localStorage.setItem('mt5p.source','terminal')""")
    page.route("operar")
    page.text("MT5 · leitura")
    page.click("Mesa SIM")
    page.text("Terminal · Bid 131000")
    _desk_input(page, "Unidades SIM", 4)
    page.js("""document.querySelector('.chart-box').focus();
       document.querySelector('.chart-box').dispatchEvent(new KeyboardEvent('keydown',{key:'/',bubbles:true}))""")
    page.text("Buscar ativo")
    page.js("""(() => {const box = document.querySelector('.trade-search input');
          box.value='inexistente';box.dispatchEvent(new Event('input'))})()""")
    page.text("Nenhum ativo encontrado")
    page.js("document.querySelector('.trade-search').close()")
    assert page.js("""document.querySelector('.market-desk').open &&
        document.querySelector('[aria-label="Unidades SIM"]').value === '4'""")
    page.js("""document.querySelector('[aria-label="Buscar ativo"]').click();
        (() => { const box=document.querySelector('.trade-search input');
          box.value='dolar'; box.dispatchEvent(new Event('input'));
          box.dispatchEvent(new KeyboardEvent('keydown',{key:'ArrowDown'})) })()""")
    assert page.js("""document.querySelector('.trade-search [aria-selected="true"] strong').innerText""") == "QA-EURUSD"
    page.js("""document.querySelector('.trade-search input').dispatchEvent(new KeyboardEvent('keydown',{key:'Enter'}))""")
    wait_for("abrir a série pesquisada", lambda: page.js("document.querySelector('.chart-box').dataset.loaded==='QA-EURUSD|M1'"))
    assert not page.js("document.querySelector('.market-desk').open")
    assert page.js("""document.querySelector('[aria-label="Origem das barras"]').value""") == "terminal"
    assert not page.errors and not feed.calls


def test_resize_handles_save_per_browser_without_reopening_the_desk(chrome_plus):
    page, feed = open_market(chrome_plus, width=1536, height=900)
    feed.offers = [BookInfo(side, price/100, 5, 5.) for j in range(20)
                   for side, price in ((1, 12002+j), (2, 12000-j))]
    page.click("Ampliar mesa")
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    _desk_input(page, "Unidades SIM", 3)
    tool(page, "Escada")
    page.text("Ofertas MT5")
    page.click("Fita e perfil")
    page.text("delta +9")
    sizes = """['side','depth','tape'].map(key=>Number(document.querySelector('.divider-'+key).getAttribute('aria-valuenow')))"""
    wait_for("separadores visíveis", lambda: page.js(sizes + ".every(n=>n>100)"))
    before = page.js(sizes)
    x, y = page.js("""(() => {const r=document.querySelector('.divider-side').getBoundingClientRect();
       return [r.x+r.width/2,r.y+r.height/2]})()""")
    for kind, at in (("mousePressed", x), ("mouseMoved", x-32), ("mouseReleased", x-32)):
        page.call("Input.dispatchMouseEvent", type=kind, button="left",
                  buttons=0 if kind == "mouseReleased" else 1, clickCount=1, x=at, y=y)
    for name, key in (("depth", "ArrowLeft"), ("tape", "ArrowUp")):
        page.js(f"document.querySelector('.divider-{name}').dispatchEvent(new KeyboardEvent('keydown',{{key:'{key}'}}))")
    wait_for("espaço dos painéis", lambda: page.js(sizes + f".every((n,i)=>n>{before}[i])"))
    after = page.js(sizes)
    assert page.js("""document.querySelector('[aria-label="Unidades SIM"]').value === "3" &&
                    document.documentElement.scrollWidth <= innerWidth""")
    assert feed.books.count(("add", "QA")) == 1
    page.route("performance")
    page.text("Performance")
    page.js("location.hash='#/operar?destino=mesa'")
    page.text("Restaurar painéis")
    page.text("MT5 · leitura")
    tool(page, "Escada")
    page.text("Ofertas MT5")
    page.click("Fita e perfil")
    page.text("delta +9")
    wait_for("preferências locais", lambda: page.js(sizes) == after)
    assert not page.js("document.querySelector('.market-desk').open")
    page.js("""document.querySelectorAll('.trade-divider').forEach(b=>b.dispatchEvent(
      new KeyboardEvent('keydown',{key:'Enter'})))""")
    wait_for("tamanhos originais", lambda: page.js(sizes) == before)
    # Só as células th ficam fixas. A caixa thead rola junto com as linhas.
    middle = """(() => {
      const rect = s => document.querySelector('.flow-content ' + s).getBoundingClientRect();
      return Math.abs(rect('.best-ask').top + rect('.best-bid').bottom -
        rect('thead th').bottom - rect('.flow-viewport').bottom) < 5;
    })()"""
    page.call("Emulation.setDeviceMetricsOverride", width=1280, height=720, deviceScaleFactor=1, mobile=False)
    wait_for("pontas centralizadas após reduzir a janela", lambda: page.js(middle))
    scroll = "document.querySelector('.flow-content .flow-viewport').scrollTop"
    page.js(scroll + " = 120")
    page.click("Fixar preços")
    page.call("Emulation.setDeviceMetricsOverride", width=1536, height=900, deviceScaleFactor=1, mobile=False)
    wait_for("janela restaurada", lambda: page.js("innerWidth === 1536"))
    assert page.js(scroll) == 120
    page.click("Seguir preço")
    wait_for("pontas após voltar a seguir", lambda: page.js(middle))
    assert not page.errors and not feed.calls


def test_saved_workspace_restores_market_panels_without_opening_a_wallet(chrome_plus):
    page, feed = open_market(chrome_plus, width=1536, height=900)
    page.click("Ampliar mesa")
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    _desk_input(page, "Unidades SIM", 4)
    tool(page, "Escada")
    page.text("Ofertas MT5")
    page.click("Fita e perfil")
    page.text("delta +9")
    page.click("Acumular")
    page.click("Bid/Ask")
    page.js("""(() => {
      for (const [name, value] of [['Máximo de níveis por lado da escada', '5'], ['Volume mínimo na fita', '8']]) {
        const item = document.querySelector('[aria-label="' + name + '"]');
        item.value = value;
        item.dispatchEvent(new Event(item.tagName === 'INPUT' ? 'input' : 'change'));
      }
    })()""")
    page.click("Minhas mesas")
    page.text("Espaço livre para a configuração")
    page.js("""document.querySelector('[aria-label="Nome da mesa"]').value = "Painel de índices" """)
    page.click("Salvar mesa atual")
    page.text("Mesa salva · revisão 1")
    page.js("document.querySelector('.trade-profiles').close()")
    assert page.js("document.querySelector('.market-desk').open")
    page.route("performance")
    page.text("Performance")
    page.js("""localStorage.setItem('mt5p.symbol','AUX');localStorage.setItem('mt5p.chartType','linha')""")
    page.route("operar")
    wait_for("consulta de outra série", lambda: page.js("document.querySelector('.chart-box')?.dataset.loaded === 'AUX|M1'"))
    page.click("Minhas mesas")
    page.text("Escada e fita")
    page.click("Abrir mesa")
    wait_for("restaurar série e painéis", lambda: page.js("""document.querySelector('.trade-expanded .chart-box')
                ?.dataset.loaded === 'QA|M1' && document.querySelector('.flow-dock').dataset.tool === 'depth'"""))
    page.text("delta +9")
    assert not page.js("document.querySelector('.market-desk').open")
    page.text("Σ Compra")
    assert page.js("""document.querySelector('[aria-label="Máximo de níveis por lado da escada"]').value === '5' &&
                     document.querySelector('[aria-label="Volume mínimo na fita"]').value === '8' &&
                     document.querySelector('.flow-ribbon button[aria-pressed]').getAttribute('aria-pressed') === 'false'""")
    assert page.js("""localStorage.getItem('mt5p.chartType')""") == "velas"
    page.click("Minhas mesas")
    page.text("Escada e fita")
    page.click("Excluir mesa")
    page.text("Excluir a mesa “Painel de índices”?")
    page.click("Confirmar")
    page.text("Espaço liberado · revisão 2")
    assert not feed.calls and not page.errors


def test_replay_steps_at_selected_pace_and_stops_at_order_event_and_edit(chrome_plus, tmp_path):
    from tests.test_mt5_plus_chart_trading import _replay_context
    from tests.test_mt5_plus_simulation_browser import _open_market
    page, ctx = chrome_plus
    folder = tmp_path / "fixture"
    folder.mkdir()
    source = _replay_context(folder)
    _open_market(page, ctx, source.db.load_ohlcv("EURUSD", "1 minuto"))
    _desk_input(page, "Stop em ticks", "2")
    _desk_input(page, "Intervalo entre fechamentos", "250")
    page.click("Comprar a mercado")
    page.click("Confirmar")
    page.text("compra · Posição 1")
    page.text("SIM · EURUSD · M1 · Carteira 1 · Recibo #")
    assert page.js("document.querySelector('.market-desk .trade-receipt').innerText.includes('Recibo #')")
    assert not page.js("document.querySelector('#toasts').innerText.includes('Recibo #')")
    page.click("Reproduzir")
    page.text("Replay pausado")
    page.text("faltam 29")
    page.text("Sem posição")
    page.click("Reproduzir")
    page.text("faltam 28")
    page.click("Pausar")
    _desk_input(page, "Intervalo entre fechamentos", "1000")
    page.click("Reproduzir")
    page.text("Pausar")
    _desk_input(page, "Carteira do gráfico", 2)
    assert not page.js("document.querySelector('#toasts').innerText.includes('Recibo #')")
    assert not page.js("document.querySelector('.trade-receipt').textContent")
    assert page.js("document.querySelector('.trade-replay button').getAttribute('aria-pressed')") == "false"
    value = "document.querySelector('.market-status').dataset.stamp"
    before = page.js(value)
    time.sleep(1.1)
    assert page.js(value) == before
    page.click("Próximo fechamento")
    wait_for("avançar somente ao pedir", lambda: page.js(value) != before)
    assert not page.errors


def test_linked_charts_share_market_and_only_open_a_new_desk_on_request(chrome_plus):
    page, feed = open_market(chrome_plus, width=1536, height=864)
    tool(page, "Cotações")
    page.js("""document.querySelector('[aria-label="Incluir ativo na lista"]').value = 'AUX'""")
    page.click("Adicionar")
    page.click("Grade de gráficos")
    cards = "document.querySelectorAll('.market-grid [data-series]')"

    def loaded(keys):
        return page.js(f"Array.from({cards}, p => p.dataset.series)") == keys

    def choose(label, value):
        page.js(f"""(() => {{
          const el = document.querySelector('.market-grid [aria-label="{label}"]');
          el.value={json.dumps(value)}; el.dispatchEvent(new Event('change'));
        }})()""")

    wait_for("duas séries", lambda: loaded(["QA|M1", "AUX|M1"]))
    # Somente na aba o segundo preço vence antes do novo quadro. O servidor
    # continua mandando apenas a última vela até uma nova assinatura.
    tick = feed.symbol_info_tick
    feed.symbol_info_tick = lambda name: (tick(name) if name != "AUX"
                                         else tick(name)._replace(time_msc=int(time.time()*1000)-2500))
    page.js("window.normalClock = Date.now; Date.now = () => normalClock()+8200")
    try:
        wait_for("ocultar preço atrasado", lambda: loaded(["QA|M1"]))
    finally:
        page.js("Date.now = normalClock")
        feed.symbol_info_tick = tick
    wait_for("recuperar todo o histórico da grade", lambda: loaded(["QA|M1", "AUX|M1"]))
    choose("Quantidade de gráficos", "6")
    wait_for("grade com seis séries", lambda: page.js(f"{cards}.length === 6"))
    assert page.js("""[...document.querySelectorAll('.market-canvas')].every(n =>
             n.querySelector('canvas') && n.clientHeight > 100 && n.clientWidth > 200)""")
    assert page.js("document.querySelector('.market-grid').scrollWidth <= document.querySelector('.market-grid').clientWidth")
    page.capture("grade-graficos")
    page.js("document.querySelectorAll('.market-grid input')[0].click()")
    page.js("document.querySelectorAll('.market-grid input')[1].click()")
    choose("Tempo gráfico do painel 3", "M5")
    choose("Ativo do painel 2", "AUX")
    wait_for("vínculo de ativo e tempo", lambda: loaded(["AUX|M5"] * 6))
    feed.bid += 1
    wait_for("todas as pontas", lambda: page.js(f"Array.from({cards}).every(p => p.innerText.includes('120.01'))"))
    choose("Quantidade de gráficos", "4")
    wait_for("quatro painéis", lambda: loaded(["AUX|M5"] * 4))
    assert page.js("document.querySelector('.chart-box').dataset.loaded") == "QA|M1"
    page.js("""document.querySelector('[aria-label="Abrir painel 2 na mesa"]').click()""")
    wait_for("série selecionada", lambda: page.js("document.querySelector('.chart-box').dataset.loaded === 'AUX|M5'"))
    assert not page.js("document.querySelector('.market-desk').open || !!document.querySelector('.market-grid')")
    assert not page.js("performance.getEntriesByType('resource').some(e=>e.name.endsWith('/api/simulation/market'))")
    tool(page, "Cotações")
    page.click("Grade de gráficos")
    wait_for("nova grade", lambda: page.js(f"{cards}.length === 2"))
    feed.owner += 1
    wait_for("grade descartada na troca de conta", lambda: page.js("!document.querySelector('.market-grid')"))
    assert not page.errors


def test_quote_times_include_wait_for_next_sample_over_loopback(chrome_plus, tmp_path):
    """Um tick novo a cada 67 ms do relógio. Não criar o carimbo na hora da consulta."""
    class ClockFeed(MarketFeed):
        def copy_rates_from_pos(self, *args, **kwargs):
            slot = time.time_ns() // 67_000_000
            self.stamp = slot * 67
            self.bid, self.ask = 12000 + slot % 2, 12002 + slot % 2
            return super().copy_rates_from_pos(*args, **kwargs)

    page, ctx = chrome_plus
    feed = ClockFeed()
    with remote_feed(feed) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        page.route("performance")
        page.text("Performance")
        page.js("""localStorage.setItem('mt5p.tf','M1');localStorage.setItem('mt5p.symbol','QA');
                 localStorage.setItem('mt5p.source','terminal')""")
        page.route("operar")
        page.text("MT5 · leitura")
        tool(page, "Tempos")
        wait_for("janela de medição", lambda: page.js(
            "Number(document.querySelector('.flow-dock .flow-note').innerText.match(/[0-9]+/)?.[0]) >= 50"))
        page.text("Alvo de 40 ms")
        page.js("window.mesaTimes = document.querySelector('.flow-viewport tbody')")
        rows = page.js("""Array.from(document.querySelectorAll('.flow-viewport tbody tr'),
                        tr => Array.from(tr.cells).slice(1).map(td => Number(td.innerText.replace(',', '.'))))""")
        assert len(rows) == 5 and all(len(row) == 3 and sorted(row) == row for row in rows)
        assert len(feed.counts) >= 50 and not feed.books and not feed.windows
        print("Relógio sintético de 67 ms, RPyC e WebSocket", page.js("document.querySelector('.flow-dock').innerText"))
        page.call("Browser.setDownloadBehavior", behavior="allow", downloadPath=str(tmp_path))
        page.click("Exportar tempos")
        saved = tmp_path / "tempos_mesa.csv"
        wait_for("amostras locais", saved.is_file)
        header, *readings = saved.read_text(encoding="utf-8-sig").splitlines()
        assert header == "tick_utc;leitura_ms;entrega_ms;quadro_ms;local_ms;idade_ms"
        assert 50 <= len(readings) <= 120
        for row in readings:
            stamp, *values = row.split(";")
            read, transport, frame, local, _ = map(float, values)
            assert stamp.endswith("Z") and abs(local - read - transport - frame) < .002
        page.click("Reiniciar medição")
        wait_for("nova amostra", lambda: page.js(
            "Number(document.querySelector('.flow-dock .flow-note').innerText.match(/[0-9]+/)?.[0]) < 50"))
        def pace(name, interval):
            page.js("""(() => { const s = document.querySelector('[aria-label="Ritmo de leitura do MT5"]');
                   s.value = %s; s.dispatchEvent(new Event('change')); })()""" % json.dumps(name))
            page.text(f"Alvo de {interval} ms")

        pace("fast", 20)
        wait_for("janela rápida", lambda: page.js(
            "Number(document.querySelector('.flow-dock .flow-note').innerText.match(/[0-9]+/)?.[0]) >= 50"))
        assert page.js("window.mesaTimes === document.querySelector('.flow-viewport tbody')")
        print("Relógio sintético de 67 ms, modo rápido", page.js("document.querySelector('.flow-dock').innerText"))
        pace("eco", 100)
        pace("standard", 40)
        assert not feed.books and not feed.windows and not feed.calls
        page.route("performance")
        page.text("Performance")
        assert not page.errors


def test_narrow_screen_jumps_keep_order_draft_and_active_tab(chrome_plus):
    page, feed = open_market(chrome_plus, width=390, height=844)
    page.click("Ampliar mesa")
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    _desk_input(page, "Unidades SIM", 3)

    def jump(index, destination):
        page.js(f"document.querySelectorAll('.trade-jump button')[{index}].click()")
        wait_for("área ao alcance sem cobrir os comandos", lambda: page.js(f"""(() => {{
          const nav = document.querySelector('.trade-jump').getBoundingClientRect();
          const area = document.querySelector('{destination}').getBoundingClientRect();
          return nav.top >= -1 && nav.height > 20 && area.top >= nav.bottom - 1 && area.top < innerHeight - 40;
        }})()"""))

    jump(0, ".operate-chart-frame")
    jump(1, ".flow-dock")
    tool(page, "Escada")
    page.text("Ofertas MT5")
    # O browser pode deslocar a página sozinho se a âncora automática estiver ativa.
    # Verificar o alinhamento pelo aplicativo inclusive quando isso está desativado.
    page.js("document.documentElement.style.overflowAnchor = 'none'")
    jump(2, ".market-desk")
    page.js("""requestAnimationFrame(() => requestAnimationFrame(() => window.deskAligned = true))""")
    wait_for("primeira medição da boleta", lambda: page.js("window.deskAligned"))
    # A escada termina de abrir depois do salto. Uma rolagem intencional libera a âncora.
    page.js("""document.querySelector('.operate-chart-frame').style.paddingBottom = '260px'""")
    wait_for("boleta ancorada após crescer a escada", lambda: page.js("""(() => {
        const bottom = document.querySelector('.trade-jump').getBoundingClientRect().bottom;
        const gap = document.querySelector('.market-desk').getBoundingClientRect().top - bottom;
        return gap >= -1 && gap < 30;
    })()"""))
    page.js("""document.dispatchEvent(new WheelEvent("wheel"));
        document.querySelector('.operate-chart-frame').style.removeProperty('padding-bottom');
        window.scrollTo({top:0, behavior:'instant'})""")
    time.sleep(.15)
    assert page.js("window.scrollY") == 0
    jump(2, ".market-desk")
    assert page.js("""document.querySelector('[aria-label="Unidades SIM"]').value === "3" &&
                   document.querySelector('.flow-dock').dataset.tool === 'depth' &&
                   document.documentElement.scrollWidth <= innerWidth""")
    assert feed.books.count(("add", "QA")) == 1 and not page.errors


def test_side_by_side_tape_can_pause_without_freezing_depth_or_changing_its_subscription(chrome_plus):
    page, feed = open_market(chrome_plus, width=1536, height=900)
    page.click("Ampliar mesa")
    tool(page, "Escada")
    page.text("Ofertas MT5")
    assert not feed.windows
    page.click("Fita e perfil")
    page.text("delta +9")
    page.text("Perfil no gráfico")
    wait_for("escada ao lado do gráfico e da fita", lambda: page.js("""(() => {
        const rect = n => document.querySelector(n).getBoundingClientRect();
        const strip = rect('.trade-tape'), chart = rect('.chart-box'), ladder = rect('.flow-content');
        return chart.bottom <= strip.top && strip.right < ladder.left &&
               ladder.height > chart.height && strip.height >= 150 && strip.bottom <= innerHeight;
    })()"""))
    page.click("Pausar fita")
    page.text("Pausada")
    feed.trades.append((feed.stamp, 120, 4., 8 | 64))
    feed.offers[1] = feed.offers[1]._replace(volume_dbl=10.)
    wait_for("livro atualizado", lambda: page.js("document.querySelector('.best-ask .book-sell').innerText === '12'"))
    assert page.js("document.querySelector('.trade-tape').innerText.includes('delta +9')")
    page.click("Retomar fita")
    page.text("delta +5")
    page.click("Fita e perfil")
    wait_for("fita recolhida", lambda: page.js("document.querySelector('.trade-tape').hidden"))
    assert feed.books.count(("add", "QA")) == 1 and not feed.books.count(("release", "QA"))
    tool(page, "Escada")
    wait_for("livro liberado", lambda: feed.books.count(("release", "QA")) == 1)
    assert not feed.calls and not page.errors


def test_operator_can_declare_broker_offset_after_confirming_without_leaving_the_chart(chrome_plus):
    page, feed = open_market(chrome_plus)
    _, ctx = chrome_plus
    feed.running = False
    feed.stamp = int(time.time()*1000) + 7200000
    page.text("Último carimbo MT5")
    page.click("Conferir fuso")
    page.text("Carimbo MT5 observado")
    field = 'dialog[open] [aria-label="Desvio confirmado do servidor em horas"]'
    assert page.js(f"document.querySelector('{field}').value") == ""
    page.js(f"document.querySelector('{field}').value='2'")
    page.click("Declarar fuso")
    page.text("Aplicar o fuso")
    page.js("document.querySelector('dialog[open] button[value=cancel]').click()")
    wait_for("cancelamento", lambda: page.js(f"!document.querySelector('{field}').closest('dialog').querySelector('button.primary').disabled"))
    assert getattr(ctx, "sim_clock", None) is None
    page.click("Declarar fuso")
    page.text("Aplicar o fuso")
    page.js("document.querySelector('dialog[open] button[value=ok]').click()")
    wait_for("fuso confirmado", lambda: getattr(ctx, "sim_clock", None) == ((feed.owner, "Somente Teste"), 7200000))
    wait_for("preço novamente disponível", lambda: page.js("""
         !document.querySelector('.flow-ribbon').classList.contains('is-stale') &&
         !document.querySelector('dialog[open]') && document.querySelector('.flow-ribbon').innerText.includes('120.02')
    """))
    assert not page.js("document.querySelector('.market-desk').open") and not feed.calls and not page.errors


def test_sampled_book_map_follows_local_clock_and_never_arms_the_ticket(chrome_plus):
    from tests.test_plus_market_flow import seed_recorded_book
    page, feed = open_market(chrome_plus, width=1440, height=900)
    seed_recorded_book(chrome_plus[1].db)
    tool(page, "Escada")
    page.text("Ofertas MT5")
    page.click("Livro gravado")
    page.text("Intervalos de 120 a 720 ms")
    page.text("60 de 60")
    wait_for("preços no mapa", lambda: page.js("""(() => {
      const c = document.querySelector('dialog.book-history canvas');
      return c.clientWidth > 600 && c.width > 300 && c.height > 200 &&
        document.querySelectorAll('.book-snapshot tbody tr').length === 40 &&
        c.getContext('2d').getImageData(0,0,c.width,c.height).data.some(v=>v);
    })()"""))
    page.capture("livro-gravado")
    page.click("Anterior")
    page.text("59 de 60")
    page.click("Mais antigas")
    page.text("5 de 5")
    page.click("Mais recentes")
    page.text("60 de 60")
    page.call("Emulation.setDeviceMetricsOverride", width=390, height=844, deviceScaleFactor=1, mobile=False)
    assert page.js("""(() => { const d = document.querySelector('dialog.book-history');return d.scrollWidth <= d.clientWidth; })()""")
    page.click("Fechar histórico")
    wait_for("voltar à escada", lambda: page.js("!document.querySelector('dialog.book-history')"))
    assert feed.books.count(("add", "QA")) == 1 and not page.errors
    assert not page.js("document.querySelector('.market-desk').open") and not feed.calls


def test_ladder_totals_follow_depth_cumulative_and_preserve_buttons(chrome_plus):
    page, feed = open_market(chrome_plus, width=1536, height=900)
    tool(page, "Escada")
    page.text("Ofertas MT5")
    page.text("Compra 24 · 64%")
    page.text("Venda 13,50 · 36%")
    page.click("Acumular")
    page.text("Σ Compra")
    buy = "document.querySelector('tr[data-tick=\"11998\"] .book-buy').innerText"
    sell = "document.querySelector('tr[data-tick=\"12004\"] .book-sell').innerText"
    assert page.js(buy) == "24" and page.js(sell) == "13,50"
    page.js("""(() => {
      const sel = document.querySelector('[aria-label="Máximo de níveis por lado da escada"]');
      sel.value = '1'; sel.dispatchEvent(new Event('change'));
    })()""")
    page.text("Compra 4 · 32%")
    page.text("Venda 8,50 · 68%")
    assert page.js(buy) == "C" and page.js(sell) == "V"
    page.js("window.sameAsk = document.querySelector('.best-ask .book-sell')")
    feed.offers[1] = feed.offers[1]._replace(volume_dbl=10.)
    page.text("Venda 12 · 75%")
    assert page.js("window.sameAsk === document.querySelector('.best-ask .book-sell')")
    assert page.js("window.sameAsk.innerText") == "12"
    # O mesmo volume em outro preço não pode ficar desenhado na melhor oferta anterior.
    page.js("""window.nextAsk = document.querySelector('tr[data-tick="12003"] .book-sell')""")
    feed.offers = [r._replace(price=120.03) if r.price == 120.02 else r for r in feed.offers]
    feed.ask = 12003
    wait_for("volume e destaque acompanham o novo preço sem substituir os botões", lambda: page.js("""
        window.nextAsk === document.querySelector('.best-ask .book-sell') &&
        window.nextAsk.innerText === '12' && window.sameAsk.isConnected && window.sameAsk.innerText === 'V' &&
        window.sameAsk.dataset.tick === '12002' && document.querySelectorAll('.best-ask').length === 1"""))
    feed.offers = [row for row in feed.offers if row.type == 1]
    page.text("Compra —")
    assert "%" not in page.js("document.querySelector('.book-balance').innerText")
    feed.offers = []
    page.text("Escada sem volume")
    assert page.js("document.querySelector('.book-balance').hidden")
    assert feed.books.count(("add", "QA")) == 1 and not page.errors and not feed.calls


def test_feed_only_registers_visible_subscription_and_does_not_trade(chrome_plus):
    page, feed = open_market(chrome_plus)
    assert not feed.books and not feed.windows
    tool(page, "Escada")
    page.text("Ofertas MT5")
    assert page.js("document.querySelector('.best-ask .book-sell').innerText") == "8,50"
    assert page.js("document.querySelector('.best-ask .book-buy').disabled")
    page.js("window.askButton = document.querySelector('.best-ask .book-sell')")
    observed = len(feed.books)
    wait_for("ofertas sem alteração", lambda: len(feed.books) > observed + 1)
    assert page.js("window.askButton === document.querySelector('.best-ask .book-sell')")
    page.click("Fixar preços")
    page.js("""(() => {
      const r = document.querySelector('.best-bid');
      window.fixedTop = r.getBoundingClientRect().top;
    })()""")
    feed.offers += [feed.offers[0]._replace(price=120.20+i/100) for i in range(12)]
    wait_for("novo nível de venda", lambda: page.js("!!document.querySelector('tr[data-tick=\"12031\"]')"))
    assert page.js("Math.abs(window.fixedTop - document.querySelector('.best-bid').getBoundingClientRect().top) < 2")
    tool(page, "Fita")
    page.text("delta +9")
    assert page.js("document.querySelectorAll('.flow-viewport tbody tr').length") == 3
    assert ("release", "QA") in feed.books
    page.click("Pausar fita")
    feed.trades.append((feed.stamp, 120, 4., 8 | 64))
    page.text("Pausada")
    page.click("Retomar fita")
    page.text("delta +5")
    page.js("""const sel = document.querySelector('[aria-label="Agressor na fita"]');
              sel.value='sell';sel.dispatchEvent(new Event('change'))""")
    assert page.js("document.querySelectorAll('.flow-viewport tbody tr').length") == 2
    tool(page, "Volume por preço")
    page.text("Maiores 3 de 3 preços")
    assert page.js("document.querySelector('.flow-volume').innerText") == "12"
    stamp = feed.stamp
    feed.trades = [(stamp-300, 120, 3., 8), (stamp-200, 120.01, 2., 8), (stamp-100, 120.02, 12., 32)]
    page.js("""(() => {
      const period = document.querySelector('[aria-label="Janela dos negócios"]');
      period.value = '5'; period.dispatchEvent(new Event('change'));
    })()""")
    page.text("5 s até")
    page.text("Maiores 3 de 3 preços")
    page.click("Perfil no gráfico")
    assert not page.js("document.querySelector('.flow-controls input').checked")
    page.click("Perfil no gráfico")
    assert page.js("document.querySelector('.flow-controls input').checked")
    page.click("Bid/Ask")
    assert page.js("""document.querySelector('.flow-ribbon button[aria-pressed]').getAttribute('aria-pressed') === 'false'""")
    page.click("Bid/Ask")
    for key in ("Home", "End"):
        assert not page.js("""document.querySelector('.chart-box').dispatchEvent(
          new KeyboardEvent('keydown',{key:%s,bubbles:true,cancelable:true}))""" % json.dumps(key))
    page.js("""(() => {
      const el = document.querySelector('[aria-label="Enquadrar gráfico"]');
      el.value = '60'; el.dispatchEvent(new Event('change'));
    })()""")
    assert page.js("""document.querySelector('[aria-label="Enquadrar gráfico"]').value === ''""")
    tool(page, "Alertas")
    page.click("Criar alerta")
    page.text("Aguardando")
    feed.bid, feed.ask = 12005, 12007
    page.text("Atingido às")
    tool(page, "Tempos")
    page.text("Idade do tick no quadro")
    assert page.js("document.querySelectorAll('.flow-viewport tbody tr').length") == 5
    page.text("Início da consulta → quadro")
    tool(page, "Cotações")
    page.js("""document.querySelector('[aria-label="Incluir ativo na lista"]').value='AUX'""")
    page.click("Adicionar")
    wait_for("ativo favorito", lambda: page.js("document.querySelector('.flow-viewport button')?.disabled === false"))
    page.js("document.querySelector('.flow-viewport button').click()")
    wait_for("nova série", lambda: page.js("document.querySelector('.chart-box')?.dataset.loaded === 'AUX|M1'"))
    assert page.js("document.querySelector('.flow-ribbon strong').innerText") == "AUX"
    assert not page.errors
    assert not page.js("performance.getEntriesByType('resource').some(e=>e.name.endsWith('/api/simulation/market'))")


def test_contract_estimate_is_separate_from_the_simulator_and_invalidated_on_lost_feed(chrome_plus):
    page, feed = open_market(chrome_plus)
    account = feed.account_info()
    feed.account_info = lambda: account._replace(margin_free=1.)
    tool(page, "Risco e margem")
    page.text("volume 1 a 5")
    page.click("Estimar")
    page.text("Valores brutos em BRL")
    page.text("A margem estimada supera a margem livre observada")
    page.text("% do saldo")
    assert [c[0] for c in feed.calcs] == [0, 0, 0]
    assert page.js("document.querySelector('.flow-viewport tbody td').innerText") == "compra × 1"
    for mode, value, expected in (("risk_money", ".20", "compra × 2"), ("risk_pct", ".0024", "compra × 3")):
        page.js("""(() => {
          const s = document.querySelector('[aria-label="Dimensionar por"]');
          s.value = %s;
          s.dispatchEvent(new Event('change'));
          s.nextElementSibling.value = %s;
        })()""" % (json.dumps(mode), json.dumps(value)))
        page.click("Estimar")
        page.text("Limite informado")
        page.text(expected)
    feed.disabled = True
    page.text("Consultar contrato")
    assert not page.js("document.querySelector('.flow-viewport table') !== null")
    feed.disabled = False
    page.text("120.02")
    page.click("Consultar contrato")
    page.text("volume 1 a 5")
    assert not page.js("performance.getEntriesByType('resource').some(e=>e.name.endsWith('/api/simulation/market'))")
    assert not page.errors


def test_terminal_exposure_never_mixes_sim_orders_and_invalidates_on_account_change(chrome_plus):
    from types import SimpleNamespace
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair

    page, feed = open_market(chrome_plus)
    _, ctx = chrome_plus
    stamp = int(time.time())
    pair = [dict(row, time=stamp, time_msc=stamp*1000+i, price=120.) for i, row in enumerate(_qa_pair())]
    account_facts.ingest_deals(ctx.db.engine, feed.owner, "Somente Teste", pair)
    account_facts.ingest_deals(ctx.db.engine, feed.owner, "Outra", pair)
    feed.positions_get = lambda: (SimpleNamespace(symbol="QA", ticket=2**53 + 1, magic=2**53 + 5, type=0, volume=.03,
                                                  price_open=119.99, sl=119.91, tp=120.1),
                                  SimpleNamespace(symbol="AUX", ticket=2**53 + 3, price_open=119., type=1, volume=1))
    feed.orders_get = lambda: (SimpleNamespace(symbol="QA", type=6, ticket=42, price_open=120.07, price_stoplimit=120.04),)
    tool(page, "Conta MT5")
    page.text("Posições no MT5 · 1")
    viewport = "document.querySelector('.flow-viewport').innerText"
    assert str(2**53 + 1) in page.js(viewport) and str(2**53 + 3) not in page.js(viewport)
    assert str(2**53 + 5) in page.js(viewport)
    assert not page.js("!!document.querySelector('.flow-account button')")
    page.js("""const ctl = document.querySelector('[aria-label="Exposição do terminal"]');
              ctl.value='all';ctl.dispatchEvent(new Event('change'))""")
    page.text("Posições no MT5 · 2")
    assert str(2**53 + 3) in page.js(viewport)
    tickets = """document.querySelector('[aria-label="Ticket do MT5 no gráfico"]')"""
    assert page.js(f"{tickets}.length") == 3
    page.click("Marcar operações do dia")
    page.text("2 marcas nas velas carregadas · 1 de até 50")
    page.js(f"{tickets}.selectedIndex = 1; {tickets}.dispatchEvent(new Event('change'))")
    page.text("Posição 119.99 · Stop 119.91 · Alvo 120.1")
    page.js(f"{tickets}.selectedIndex = 2; {tickets}.dispatchEvent(new Event('change'))")
    page.text("Ordem 120.07 · Limite 120.04")
    page.click("Mesa SIM")
    page.text("Para ver as linhas MT5, saia da mesa SIM.")
    page.text("SIM · Sem envio ao MT5")
    assert page.js(f"{tickets}.hidden && !{tickets}.value")
    assert not page.js("document.body.innerText.includes('2 marcas nas velas')")
    assert page.js("[...document.querySelectorAll('.flow-controls button')].some(b=>b.disabled && b.textContent==='Marcar operações do dia')")
    feed.owner += 1
    page.text("Conta ou contrato alterado")
    assert not page.js("!!document.querySelector('.flow-account')")
    assert not page.errors


def test_live_consultation_studies_keep_the_full_window_and_only_reload_on_close(chrome_plus):
    page, feed = open_market(chrome_plus)
    ctx = chrome_plus[1]
    with ctx.gateway._lock:
        feed.running = False
    page.js("""(() => {const count=document.querySelector('[aria-label="Quantidade de candles"]');
      count.value=320;count.dispatchEvent(new Event('change'))})()""")
    page.text("320 de 320")
    page.js("""document.querySelector('.operate-indicator-list input[value="momentum.rsi_14"]').click()""")
    page.text("indicadores até a vela fechada")
    wait_for("estudo no painel", lambda: page.js("document.querySelector('.chart-box').dataset.paneCount === '2'"))
    baseline = page.js("document.querySelector('.chart-meta').textContent")
    fetched = feed.counts.count(320)
    feed.bid, feed.ask = 12001, 12003
    page.text("120.03")
    assert feed.counts.count(320) == fetched
    # Virada de barra sintética sem alterar o relógio do host ou do navegador.
    with ctx.gateway._lock:
        ctx.sim_clock = ((feed.owner, "Somente Teste"), 60000)
        feed.stamp += 60000
        feed.bid, feed.ask = 12002, 12004
    wait_for("novo fechamento", lambda: page.js(f"""(() => {{
      const text = document.querySelector('.chart-meta').textContent;
      return text !== {json.dumps(baseline)} && text.includes('indicadores até a vela fechada')
        && text.includes('320 de 320');
    }})()"""))
    assert feed.counts.count(320) == fetched + 1
    assert not page.js("performance.getEntriesByType('resource').some(e=>e.name.endsWith('/api/simulation/market'))")
    assert not page.errors and not feed.calls


def test_changing_indicators_keeps_the_desk_and_does_not_recalculate_per_tick(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    page.click("Comprar a mercado")
    page.text("Simular entrada")
    page.click("Confirmar")
    page.text("compra · Posição 1")
    toggle = """document.querySelector('.operate-indicator-list input[value="momentum.rsi_14"]').click()"""
    page.js(toggle)
    page.text("indicadores até a vela fechada")
    page.text("179 barras")
    assert page.js("document.querySelector('.market-desk').open")
    assert page.js("document.querySelector('.chart-box').dataset.paneCount") == "2"
    count = "performance.getEntriesByType('resource').filter(e=>e.name.endsWith('/api/chart/indicators')).length"
    seen = page.js(count)
    assert seen >= 1
    feed.running = False
    feed.bid, feed.ask = 12001, 12003
    page.text("Terminal · Bid 120.01")
    page.click("Recibos e negócios SIM")
    page.text("líquido fechado")
    assert not page.js("document.querySelector('.market-desk').innerText.includes('Conferindo o diário')")
    assert page.js(count) == seen
    page.js(toggle)
    wait_for("painel recolhido", lambda: page.js("document.querySelector('.chart-box').dataset.paneCount==='1'"))
    assert page.js("document.querySelectorAll('.market-order').length") == 1
    assert not page.errors


def test_quick_orders_price_ladder_group_review_hotkeys_and_freeze(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00 / Ask 120.02")
    page.text("Comprar a mercado")
    feedback_height = page.js("document.querySelector('.trade-feedback').clientHeight")
    assert page.js("document.querySelector('.trade-quick').getBoundingClientRect().bottom <= innerHeight")
    tool(page, "Escada")
    page.text("Ofertas MT5")
    page.js("document.querySelector('.best-bid .book-buy').click()")
    page.text("Rascunho")
    assert page.js("""document.querySelector('[aria-label="Tipo da ordem SIM"]').value""") == "limit"
    assert not page.js("document.querySelector('dialog[open]') !== null")
    page.click("Conferir no gráfico")
    page.text("Simular entrada")
    page.click("Confirmar")
    page.text("Pendente 1")
    assert feedback_height > 0 and page.js("document.querySelector('.trade-feedback').clientHeight") == feedback_height
    page.click("Cancelar pendentes")
    page.text("Cancelar pendentes em SIM")
    page.click("Confirmar")
    wait_for("pendente cancelada", lambda: page.js("!document.querySelector('.market-order')"))
    page.click("Comprar a mercado")
    page.text("Simular entrada")
    page.click("Confirmar")
    page.text("compra · Posição 1")
    page.click("Inverter")
    page.text("Inverter posição em SIM")
    page.click("Confirmar")
    page.text("V 1 × 120.00")
    tool(page, "Posições e ordens")
    page.text("Gerir")
    tool(page, "Execuções")
    page.text("Comissão")
    assert page.js("document.querySelectorAll('.flow-viewport tbody tr').length") == 3
    _desk_input(page, "Carteira do gráfico", 2)
    page.text("Sem execuções desta carteira")
    assert page.js("document.querySelector('.trade-flat').disabled")
    _desk_input(page, "Carteira do gráfico", 1)
    key = """document.querySelector('.chart-box').dispatchEvent(
        new KeyboardEvent('keydown',{key:'z',altKey:true,bubbles:true,cancelable:true}))"""
    assert page.js(key)
    page.click("Atalhos com foco no gráfico")
    assert not page.js(key)
    page.text("Zerar e cancelar em SIM")
    page.click("Confirmar")
    page.text("Sem posição")
    feed.owner += 1
    page.text("Simulação suspensa")
    assert page.js("document.querySelector('.market-actions').disabled")
    assert not page.errors


def test_ladder_moves_only_after_review_and_stays_beside_the_expanded_chart(chrome_plus):
    page, feed = open_market(chrome_plus, width=1440, height=900)
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    page.click("Ampliar mesa")
    page.click("Comprar a mercado")
    page.text("Simular entrada")
    page.click("Confirmar")
    page.text("compra · Posição 1")
    tool(page, "Escada")
    page.text("Ofertas MT5")
    assert page.js("""(() => {
      const box = document.querySelector('.chart-box').getBoundingClientRect();
      const ladder = document.querySelector('.flow-viewport').getBoundingClientRect();
      return box.right <= ladder.left && ladder.height > 280 && box.height > 360 &&
             document.documentElement.scrollWidth <= innerWidth;
    })()""")

    def stop_at(n):
        return page.js(f"""!!document.querySelector('.flow-viewport tr[data-tick="{n}"] [data-level="stop"]')""")

    def drag():
        begin, end = page.js("""(() => {
          const box = el => { const r=el.getBoundingClientRect();
            return {x:Math.round(r.left+r.width/2), y:Math.round(r.top+r.height/2)} };
          const el=document.querySelector('.flow-viewport [data-level="stop"]');
          el.scrollIntoView({block:'nearest'});
          return [box(el), box(document.querySelector('.flow-viewport tr[data-tick="11996"] td:nth-child(2)'))];
        })()""")
        page.call("Input.dispatchMouseEvent", type="mousePressed", button="left", buttons=1, clickCount=1, **begin)
        page.call("Input.dispatchMouseEvent", type="mouseMoved", button="left", buttons=1, **end)
        page.call("Input.dispatchMouseEvent", type="mouseReleased", button="left", clickCount=1, **end)
        page.text("Alterar nível")
        page.text("stop 119.96")

    assert stop_at(11994)
    drag()
    page.js("document.querySelector('dialog button[value=cancel]').click()")
    wait_for("revisão descartada", lambda: page.js("document.querySelector('.book-draggable:enabled') !== null"))
    assert stop_at(11994) and not stop_at(11996)
    drag()
    page.click("Confirmar")
    wait_for("stop movido", lambda: stop_at(11996))
    assert not stop_at(11994)
    feed.disabled = True
    page.text("Simulação suspensa")
    assert not page.js("!!document.querySelector('.book-draggable:enabled')")
    assert not page.errors


def _mode(page, kind):
    page.js("""(() => { const m=document.querySelector('[aria-label="Ferramenta de desenho"]');
      m.value=%s;m.dispatchEvent(new Event('change')) })()""" % json.dumps(kind))


def _mark(page, x, y, *, drag=False):
    box = page.js("""(() => {const r=document.querySelector('.chart-box').getBoundingClientRect();
                    return [r.left,r.top,r.width,r.height]})()""")
    offset = dict(x=round(box[0]+box[2]*x), y=round(box[1]+box[3]*y))
    page.call("Input.dispatchMouseEvent", type="mousePressed", button="left", buttons=1, clickCount=1, **offset)
    if drag:
        for step in range(6):
            offset["x"] += 8
            offset["y"] += 5
            page.call("Input.dispatchMouseEvent", type="mouseMoved", button="left", buttons=1, **offset)
    page.call("Input.dispatchMouseEvent", type="mouseReleased", button="left", clickCount=1, **offset)


def test_drawings_change_zoom_style_persist_and_clear_with_undo(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.click("Ampliar mesa")
    page.click("Desenhos")
    page.text("Escolha a ferramenta")
    for n, kind in enumerate(["horizontal", "line", "arrow", "ray", "fib", "pen", "box", "text", "ruler", "vertical"], 1):
        _mode(page, kind)
        if kind == "text":
            page.js("""document.querySelector('[aria-label="Texto no gráfico"]').value='Suporte'""")
        _mark(page, .32, .43, drag=kind == "pen")
        if kind not in ("pen", "horizontal", "vertical", "text"):
            _mark(page, .58, .63)
        page.text(f"Desenhos · {n} *")
    page.js("""document.querySelector('[aria-label="Espessura do traço"]').value=3""")
    page.click("Aplicar estilo")
    page.click("Salvar desenhos")
    page.text("Desenhos salvos · versão 1")
    page.click("Limpar desenhos")
    page.text("Desenhos *")
    page.click("Desfazer")
    page.text("Desenhos · 10")
    page.call("Page.reload", ignoreCache=True)
    page.text("Desenhos · 10")
    page.click("Desenhos")
    page.click("Excluir traço")
    page.text("Desenhos · 9 *")
    page.call("Emulation.setDeviceMetricsOverride", width=640, height=780, deviceScaleFactor=1, mobile=False)
    assert page.js("document.documentElement.scrollWidth <= innerWidth")
    page.call("Emulation.setDeviceMetricsOverride", width=1280, height=800, deviceScaleFactor=1, mobile=False)
    assert not page.errors


def test_hiding_during_first_sim_read_invalidates_response_and_releases_depth(chrome_plus):
    page, feed = open_market(chrome_plus)
    tool(page, "Escada")
    page.text("Ofertas MT5")
    page.js("""window.realFetch = window.fetch;
        window.fetch = async (...args) => {
          const response = await window.realFetch(...args);
          if (args[0] === '/api/simulation/market') {
            window.fetch = window.realFetch;
            await new Promise(resolve => {window.finishOpening = resolve});
          }
          return response;
        };true""")
    page.click("Mesa SIM")
    wait_for("primeira resposta", lambda: page.js("!!window.finishOpening"))
    page.js("""Object.defineProperty(document, 'hidden', {configurable:true, value:true});
             document.dispatchEvent(new Event('visibilitychange'));window.finishOpening();true""")
    page.text("Simulação suspensa · página oculta")
    wait_for("liberar livro", lambda: ("release", "QA") in feed.books)
    page.js("delete document.hidden;document.dispatchEvent(new Event('visibilitychange'));true")
    page.text("Ofertas MT5")
    assert page.js("document.querySelector('.market-desk fieldset').disabled")
    page.click("Reler mercado SIM")
    page.text("Terminal · Bid 120.00 / Ask 120.02")
    assert not page.js("document.querySelector('.market-desk fieldset').disabled")
    assert not feed.calls and not page.errors


def test_one_click_is_explicit_sim_only_and_disarmed_on_wallet_switch_or_feed_loss(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    page.click("Um clique SIM · desligado")
    page.text("Ativar um clique SIM")
    page.js("document.querySelector('dialog button[value=cancel]').click()")
    page.text("Um clique SIM · desligado")
    wait_for("boleta liberada", lambda: page.js("document.querySelector('.trade-fast').matches(':enabled')"))
    page.click("Um clique SIM · desligado")
    page.click("Confirmar")
    page.text("Um clique SIM · ATIVO")
    page.js("""(() => {
        window.orderReads = [];
        const send = window.fetch;
        window.fetch = (path, args) => {
          if (path === '/api/simulation/market' && args?.body) {
            const { op, command } = JSON.parse(args.body);
            if (command) orderReads.push(op);
          }
          return send(path, args);
        };
    })()""")
    page.js("document.querySelector('.trade-quick .trade-buy').focus()")
    page.call("Input.dispatchKeyEvent", type="keyDown", key="Enter", code="Enter", text="\r",
              windowsVirtualKeyCode=13, nativeVirtualKeyCode=13)
    page.call("Input.dispatchKeyEvent", type="keyUp", key="Enter", code="Enter",
              windowsVirtualKeyCode=13, nativeVirtualKeyCode=13)
    page.text("Simular entrada")
    page.js("document.querySelector('dialog button[value=cancel]').click()")
    wait_for("saída da revisão", lambda: page.js("document.querySelector('.trade-quick .trade-buy').matches(':enabled')"))
    assert not page.js("!!document.querySelector('.market-order')")
    assert page.js("orderReads") == ["preview"]
    feed.bid, feed.ask = 12003, 12005
    wait_for("oferta atual no botão", lambda: page.js("document.querySelector('.trade-buy strong').innerText==='120.05'"))
    x, y = page.js("""(() => {
      const el = document.querySelector('.trade-quick .trade-buy');
      el.scrollIntoView({block:'center'});
      const r = el.getBoundingClientRect(); return [r.x+r.width/2,r.y+r.height/2];
    })()""")
    for kind in ("mousePressed", "mouseReleased"):
        page.call("Input.dispatchMouseEvent", type=kind, button="left", clickCount=1, x=x, y=y)
    page.text("compra · Posição 1")
    page.text("C 1 × 120.05")
    page.text("ms locais")
    assert page.js("orderReads") == ["preview", "confirm"]
    assert not page.js("!!document.querySelector('dialog[open]')")
    assert page.js("document.querySelectorAll('.market-order').length") == 1
    page.js("""document.querySelector('.trade-quick .trade-buy').dispatchEvent(
              new MouseEvent('click', { detail: 2, bubbles: true }))""")
    assert page.js("document.querySelector('.trade-quick .trade-buy').matches(':enabled')")
    _desk_input(page, "Carteira do gráfico", 2)
    page.text("Um clique SIM · desligado")
    _desk_input(page, "Carteira do gráfico", 1)
    page.text("Um clique SIM · desligado")
    page.click("Um clique SIM · desligado")
    page.click("Confirmar")
    page.text("Um clique SIM · ATIVO")
    page.click("Zerar + cancelar")
    page.text("Zerar e cancelar em SIM")
    feed.disabled = True
    page.text("Simulação suspensa")
    assert page.js("!document.querySelector('dialog[open]') && document.querySelector('.trade-fast').matches(':disabled')")
    feed.disabled = False
    page.click("Reler mercado SIM")
    page.text("Terminal · Bid 120.03")
    page.text("Um clique SIM · desligado")
    assert page.js("document.querySelectorAll('.market-order').length") == 1
    page.click("Vender a mercado")
    page.text("Simular entrada")
    assert not page.errors


def test_chart_price_menu_marks_an_alert_and_only_drafts_with_one_click_on(chrome_plus):
    page, feed = open_market(chrome_plus, width=1536, height=900)
    page.click("Ampliar mesa")

    def open_price():
        at = page.js("""(() => {
          const r = document.querySelector('.chart-box').getBoundingClientRect();
          return {x:r.left + r.width * .4, y:r.top + r.height * .65};
        })()""")
        for kind in ("mousePressed", "mouseReleased"):
            page.call("Input.dispatchMouseEvent", type=kind, button="right", clickCount=1,
                      buttons=2 if kind == "mousePressed" else 0, **at)
        page.text("Alerta de bid")
        return page.js("document.querySelector('.trade-price-menu strong').innerText.split(' · ')[1]")

    page.js("""window.alertPainted = false;
        const write = CanvasRenderingContext2D.prototype.fillText;
        CanvasRenderingContext2D.prototype.fillText = function(text, ...args) {
          if (String(text).includes('Alerta')) window.alertPainted = true;
          return write.call(this, text, ...args);
        }; true""")
    price = open_price()
    assert not page.js("document.querySelector('.trade-price-menu').innerText.includes('Preparar compra')")
    page.click("Alerta de bid")
    wait_for("linha do alerta", lambda: page.js("window.alertPainted"))
    tool(page, "Alertas")
    page.text("Aguardando")
    assert price in page.js("document.querySelector('.flow-alert').innerText")
    page.click("Excluir")
    assert not page.js("document.querySelector('.flow-alert') !== null")
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    page.click("Um clique SIM · desligado")
    page.click("Confirmar")
    page.text("Um clique SIM · ATIVO")
    price = open_price()
    page.click("Preparar venda SIM")
    page.text("Rascunho")
    assert page.js("""document.querySelector('[aria-label="Direção SIM"]').value""") == "venda"
    assert page.js("""document.querySelector('[aria-label="Preço de entrada SIM"]').valueAsNumber""") == float(price)
    assert not page.js("!!document.querySelector('dialog[open], .market-order, .trade-price-menu:popover-open')")
    assert not page.errors and not feed.calls


def test_new_quote_expires_review_even_if_price_returns_and_never_resubmits(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.click("Mesa SIM")
    page.text("Terminal · Bid 120.00")
    page.js("""(() => {
      window.confirmCount = 0;
      const send = window.fetch;
      window.fetch = (path, args) => {
        if (path === '/api/simulation/market' && args?.body && JSON.parse(args.body).op === 'confirm')
          window.confirmCount++;
        return send(path, args);
      };
    })()""")
    page.click("Comprar a mercado")
    page.text("Simular entrada")
    confirm = "document.querySelector('dialog.trade-review button[value=ok]')"
    before = feed.stamp
    wait_for("novo carimbo com a mesma cotação", lambda: feed.stamp > before + 100)
    assert not page.js(confirm + ".disabled")
    # Segurar a pintura por um ciclo de ida e volta. O último preço pode
    # ser idêntico ao anterior, mas a revisão vence no primeiro evento.
    page.js("""(() => {
      const raf = requestAnimationFrame, queue = [];
      window.requestAnimationFrame = fn => -queue.push(fn);
      raf(() => { window.framesHeld = true; });
      window.releaseFrames = () => {
        window.requestAnimationFrame = raf;
        for (const fn of queue) raf(fn);
      };
    })()""")
    wait_for("quadros anteriores desenhados", lambda: page.js("window.framesHeld"))
    feed.ask += 1
    page.text("Cotação alterada")
    assert page.js(confirm + ".disabled")
    assert page.js("document.querySelector('.flow-ribbon .bad').innerText === '120.02'")
    before = feed.stamp
    feed.ask -= 1
    wait_for("preço de volta antes da pintura", lambda: feed.stamp > before + 100)
    page.js("window.releaseFrames()")
    wait_for("retorno da oferta anterior", lambda: page.js("document.querySelector('.flow-ribbon .bad').innerText === '120.02'"))
    page.js(confirm + ".click()")
    assert page.js("window.confirmCount === 0 && !!document.querySelector('dialog.trade-review[open]')")
    page.click("Voltar e conferir")
    wait_for("retorno da boleta", lambda: page.js("!document.querySelector('dialog.trade-review')"))
    page.click("Comprar a mercado")
    page.text("Simular entrada")
    assert page.js("""document.querySelector('.market-handle[data-stage=preview]').textContent.startsWith('Prévia · ')
        && !document.querySelector('.market-order') && !document.querySelector('.trade-receipt').textContent""")
    page.click("Confirmar")
    # O preço da prévia também começa em 1. A posição e o recibo são
    # entregues apenas após o retorno da confirmação assíncrona.
    page.text("compra · Posição 1")
    page.text("SIM · QA · M1 · Carteira 1 · Recibo #")
    assert page.js("""document.querySelectorAll('.market-order').length === 1 &&
        !document.querySelector('.market-handle[data-stage=preview]')""")
    assert page.js("window.confirmCount") == 1 and not page.errors and not feed.calls


def test_local_b3_desk_isolates_scenarios_and_resumes_without_a_broker(chrome_plus):
    page, feed = open_market(chrome_plus, 1536, 964)
    page.js(r"""(() => {
      window.trainingReads = [];
      const send = WebSocket.prototype.send, request = window.fetch;
      WebSocket.prototype.send = function(raw) {
        const {op, topics} = JSON.parse(raw);
        if (op === 'subscribe') window.trainingReads.push(...topics);
        return send.call(this, raw);
      };
      window.fetch = function(path, args) {
        if (/^\/api\/(terminal|operate|chart\/(book|drawings|layouts))/.test(path))
          window.trainingReads.push(path);
        return request(path, args);
      };
    })()""")
    page.click("Treino B3")
    page.text("WIN.SIM1 · M1 · Treino B3")
    page.text("Ofertas fictícias")
    page.text("faltam 240")
    assert page.js("""document.querySelector('[aria-label="Ativo"]').options.length === 6 &&
        document.querySelector('[aria-label="Origem das barras"]').value === 'treino' &&
        document.querySelector('[aria-label="Origem das barras"]').disabled &&
        document.querySelector('[aria-label="Timeframe"]').disabled &&
        document.querySelector('.market-desk').open &&
        !document.querySelector('.emergency-sim') &&
        !document.body.innerText.includes('Instância principal') &&
        !document.body.innerText.includes('Conta MT5')""")
    assert page.js("document.querySelectorAll('.flow-content tbody tr').length") == 40
    assert page.js("document.querySelectorAll('.trade-tape tbody tr').length") >= 20

    def switch(symbol):
        page.js("""(() => {
          const s = document.querySelector('[aria-label="Ativo"]');
          s.value = %s; s.dispatchEvent(new Event('change'));
        })()""" % json.dumps(symbol))
        page.text(symbol + " · M1 · Treino B3")
        page.text("Ofertas fictícias")

    def trade(button, side, step):
        prices = page.js("""['ask','bid'].map(side => Number(document.querySelector(
          '.best-' + side + ' td:nth-child(2)').innerText))""")
        assert prices[0] - prices[1] == step
        page.click(button)
        page.text("Simular entrada")
        page.text("Treino B3 · preços fictícios")
        tick = 1 if step == 5 else 5
        page.text(f"1 tick = R$ {tick} por contrato")
        page.text(f"total -R$ {2*tick}")
        page.click("Confirmar")
        page.text(side + " · Posição 1")
        portfolio = page.js("document.querySelector('.trade-portfolio').textContent")
        assert f"Aberto -R$ {tick}" in portfolio and f"Realizado -R$ {tick}" in portfolio

    trade("Comprar a mercado", "compra", 5)
    last = page.js("document.querySelector('.trade-tape tbody tr').innerText")
    page.click("Próximo fechamento")
    page.text("faltam 239")
    assert page.js("document.querySelector('.trade-tape tbody tr').innerText") != last
    tool(page, "Volume por preço")
    page.text("Quantidades e agressores fictícios")
    switch("WDO.SIM1")
    page.text("faltam 240")
    assert not page.js("!!document.querySelector('.market-order')")
    trade("Vender a mercado", "venda", .5)
    page.call("Emulation.setDeviceMetricsOverride", width=1280, height=720, deviceScaleFactor=1, mobile=False)
    wait_for("zeragem e primeira linha da fita no Deck", lambda: page.js("""(() => {
      const rect = sel => document.querySelector(sel).getBoundingClientRect();
      const ticket = rect('.trade-side'), exit = rect('.trade-flat');
      const tape = rect('.trade-tape .flow-viewport'), top = rect('.trade-tape th');
      const receipt = document.querySelector('.trade-receipt');
      return innerWidth === 1280 && exit.height >= 30 && exit.top >= ticket.top &&
        exit.bottom <= Math.min(innerHeight, ticket.bottom) && tape.bottom - top.bottom >= 23 &&
        receipt.textContent.includes('Recibo #') && receipt.scrollHeight <= receipt.clientHeight &&
        document.documentElement.scrollWidth <= innerWidth;
    })()"""))
    switch("WIN.SIM1")
    page.text("faltam 239")
    page.text("compra · Posição 1")
    page.js("""(() => {
      const r = document.querySelector('[aria-label="Rodada do treino"]');
      r.value = '2'; r.dispatchEvent(new Event('change'));
    })()""")
    page.text("WIN.SIM1.R2 · M1 · Treino B3")
    page.text("faltam 240")
    assert not page.js("!!document.querySelector('.market-order')")
    page.js("""(() => {
      const r = document.querySelector('[aria-label="Rodada do treino"]');
      r.value = '1'; r.dispatchEvent(new Event('change'));
    })()""")
    page.text("faltam 239")
    page.text("compra · Posição 1")
    page.click("Zerar + cancelar")
    page.text("Zerar e cancelar em SIM")
    page.click("Confirmar")
    wait_for("zeragem apenas de WIN", lambda: page.js("!document.querySelector('.market-order')"))
    switch("WDO.SIM1")
    page.text("venda · Posição 1")
    page.call("Emulation.setDeviceMetricsOverride", width=390, height=844, deviceScaleFactor=1, mobile=False)
    page.click("Boleta")
    wait_for("risco e zeragem visíveis após o salto para a boleta", lambda: page.js("""(() => {
      const rect = sel => document.querySelector(sel).getBoundingClientRect();
      const nav = rect('.trade-jump'), risk = rect('.trade-risk'), exit = rect('.trade-flat');
      return nav.height > 0 && rect('.market-status').top >= nav.bottom && risk.bottom <= exit.top &&
        exit.height >= 40 && exit.bottom <= innerHeight && document.documentElement.scrollWidth <= innerWidth;
    })()"""))
    assert page.js("window.trainingReads") == []
    assert page.js("localStorage.getItem('mt5p.symbol') === 'QA' && localStorage.getItem('mt5p.source') === 'terminal'")
    page.click("Sair do treino")
    page.text("MT5 · leitura")
    page.text("120.02")
    assert not page.js("document.querySelector('.market-desk').open")
    assert not page.errors and not feed.calls and not feed.books


def test_detached_price_keeps_the_same_chart_and_docks_before_sim(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.js("""window.panel = document.querySelector('.operate-chart-scroll');
      window.plot = panel.querySelector('canvas');
      window.popup = window.open.bind(window);
      window.open = () => null""")
    page.click("Destacar gráfico")
    page.text("Janela bloqueada")
    assert page.js("panel.isConnected && panel.ownerDocument === document && plot.isConnected")
    page.js("window.open = (...args) => (window.aux = window.popup(...args))")

    def detach():
        page.call("Runtime.evaluate", expression="document.querySelector('.trade-detach').click()", userGesture=True)
        wait_for("janela de consulta", lambda: page.js("""window.aux && !aux.closed &&
          aux.opener === null && aux.document.querySelector('.operate-chart-scroll') === panel &&
          aux.document.querySelector('.chart-box')?.dataset.loaded === 'QA|M1' &&
          !aux.document.querySelector('.market-desk') && aux.document.contains(plot) &&
          aux.getComputedStyle(aux.document.body).display === 'grid' && plot.clientWidth > 0 &&
          !document.querySelector('.trade-chart-return').hidden"""))

    def docked():
        wait_for("mesmo gráfico na mesa", lambda: page.js("""window.aux.closed &&
          document.querySelector('.operate-chart-scroll') === panel && document.contains(plot) &&
          document.querySelector('.trade-chart-return').hidden"""))

    detach()
    page.js("window.aux.close()")
    docked()
    detach()
    page.js("window.aux.document.querySelector('header button').click()")
    docked()
    detach()
    assert not feed.calls and not feed.books
    page.click("Mesa SIM")
    docked()
    assert page.js("document.querySelector('.trade-detach').hidden")
    assert not page.errors


def test_period_changes_keep_studies_and_request_live_data(chrome_plus):
    timings = _measure_periods(chrome_plus, 1000, 6)
    print("Troca de período em consulta, 1.000 velas, três estudos, 6 trocas", timings)
    assert 0 < timings["p50_ms"] <= timings["p95_ms"] <= timings["p99_ms"]
    page, _ = chrome_plus
    requests = page.js("""performance.getEntriesByType('resource')
        .filter(e => e.name.includes('/api/chart/bars?'))
        .map(e => new URL(e.name).searchParams.get("closed_revision"))""")
    assert sum(1 for value in requests if value and len(value) == 32) >= 5


def _enquadrar(page, value):
    page.js("""(() => {
        const control = document.querySelector('[aria-label="Enquadrar gráfico"]');
        control.value = %s;
        control.dispatchEvent(new Event('change'));
    })()""" % json.dumps(value))


def test_history_at_the_left_edge_requires_a_request_and_the_same_terminal(chrome_plus):
    page, feed = open_market(chrome_plus)
    page.js("""(() => { const count=document.querySelector('[aria-label="Quantidade de candles"]');
        count.value = 100; count.dispatchEvent(new Event("change")); })()""")
    page.text("100 de 100")
    page.click("Desenhos")
    page.text("Escolha a ferramenta")
    _mode(page, "horizontal")
    _mark(page, .44, .52)
    page.text("Desenhos · 1 *")
    _enquadrar(page, "all")
    page.text("+ Histórico · MT5")
    assert 600 not in feed.counts
    page.click("+ Histórico · MT5")
    page.text("600 de 600")
    assert feed.counts.count(600) == 1
    assert page.js("document.querySelector('.operate-chart-header').innerText.includes('Desenhos · 1 *')")
    assert not page.js("document.querySelector('.market-desk').open")
    _enquadrar(page, "all")
    page.text("+ Histórico · MT5")
    feed.owner += 1
    wait_for("fonte reprovada", lambda: page.js("document.querySelector('.flow-ribbon').classList.contains('is-stale')"))
    page.click("+ Histórico · MT5")
    page.text("Aguarde a cotação atual")
    assert 1200 not in feed.counts and not feed.calls and not page.errors


def test_history_from_base_keeps_the_series_after_an_explicit_read(chrome_plus):
    from tests.test_mt5_plus_studies import _bars
    page, ctx = chrome_plus
    assert ctx.db.save_ohlcv_data("EURUSD", "1 minuto", _bars(730, "min"))
    assert ctx.inventory(fresh=True)["items"]
    page.route("performance")
    page.text("Performance")
    page.js("""localStorage.setItem("mt5p.tf","M1");localStorage.setItem("mt5p.symbol","EURUSD");
        localStorage.setItem("mt5p.source","base");localStorage.setItem("mt5p.count","100")""")
    page.route("operar")
    page.text("100 de 100")
    _enquadrar(page, "earlier")
    page.text("600 de 600")
    assert page.js("document.querySelector('.chart-box').dataset.loaded") == "EURUSD|M1"
    page.click("Mesa SIM")
    wait_for("histórico fora do replay", lambda: page.js(
        "document.querySelector('option[value=earlier]').disabled && document.querySelector('.trade-older').hidden"))
    assert not page.errors
