"""Conferência das identidades e da decisão financeira no navegador, sem conta real."""
import csv
import json

import pytest

from mt5_extracao.collector import account_facts
from tests.test_mt5_plus_account_facts import _qa_pair
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for  # noqa: F401


def select_account(page, view, login):
    page.route(view)
    wait_for("seletor de conta exata", lambda: page.js(f"""(() => {{
      const select = document.querySelector('select[aria-label="Conta"]');
      if (!select) return false;
      const option = [...select.options].find(o => o.innerText.startsWith('{login} · QA|A'));
      if (!option) return false;
      select.value = option.value;
      select.dispatchEvent(new Event('change'));
      return true;
    }})()"""))
    page.text(f"Conta {login} · QA|A")


def propose(page, comparison):
    wait_for(comparison, lambda: page.js(f"""(() => {{
      const rows = document.querySelectorAll('section[aria-label="Correções de deals"] tbody tr');
      const row = [...rows].find(r => r.cells[4]?.innerText === {json.dumps(comparison)});
      const apply = row?.querySelector('button');
      if (!apply || apply.disabled) return false;
      apply.click();
      return true;
    }})()"""))
    wait_for("diálogo atualizado", lambda: page.js("!!document.querySelector('dialog[open] textarea')"))
    assert page.js("document.querySelector('dialog textarea').value === '' && document.querySelector('dialog .primary').disabled")
    return page.js("document.querySelector('dialog').innerText")


def confirm(page, reason):
    page.call("Input.insertText", text=reason)
    assert page.js("""(() => {
      const button = document.querySelector('dialog .primary');
      if (button.disabled) return false;
      button.click();
      return true;
    })()""")


def test_stale_confirmation_and_export_in_two_tabs(chrome_plus, tmp_path):
    page, ctx = chrome_plus
    base = 2**53
    login, ticket = base + 1, base + 3
    engine = ctx.db.engine
    for identity, server in ((base, "QA"), (login, "QA|A")):
        for changes in ({}, {"commission": -3}, {"commission": -3, "profit": 16}):
            pair = _qa_pair(**changes)
            pair[1]["ticket"] = ticket
            account_facts.ingest(engine, identity, server, pair, source="QA")
    select_account(page, "performance", login)
    page.text("total não conciliado")
    old = propose(page, "Comissão: -1 → -3")
    assert str(ticket) in old and str(login) in old
    other = page.another_tab()
    select_account(other, "performance", login)
    assert "Líquido 8,00 → 12,00" in propose(other, "Comissão: -1 → -3 · Lucro bruto: 10 → 16")
    confirm(other, "Conferência de C")
    other.text("aplicar → aplicada")
    page.call("Page.bringToFront")
    confirm(page, "B desatualizada")
    page.text("O vigente ou o efeito da revisão mudou")
    page.text("total não conciliado")
    new = propose(page, "Lucro bruto: 16 → 10")
    assert "Líquido 12,00 → 6,00" in new and "Comissão: -1 → -3" not in new
    page.capture("revisao")
    confirm(page, "B revista após C")
    page.text("aplicar → aplicada")
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova página", lambda: page.js("performance.timeOrigin") != before)
    select_account(page, "performance", login)
    page.text("+6,00")
    page.text("Magic 7")
    assert page.js("document.querySelector('.ranking table').innerText.includes('+6,00')")
    assert not page.js("document.body.innerText.includes('total não conciliado')")
    page.call("Browser.setDownloadBehavior", behavior="allow", downloadPath=str(tmp_path))
    for key in ("ranking", "operacoes"):
        selector = ".ranking" if key == "ranking" else "section.card:not(.ranking)"
        assert page.js(f"""(() => {{
          const b = [...document.querySelectorAll('main {selector} > h2 button')]
            .find(el => el.innerText === 'Exportar CSV');
          if (!b) return false;
          b.click();
          return true;
        }})()""")
        file = tmp_path / f"mt5plus-{key}.csv"
        wait_for(key, lambda: file.is_file() and file.stat().st_size)
        with file.open(encoding="utf-8-sig", newline="") as stream:
            row, = csv.DictReader(stream, delimiter=";")
        assert float(row["Líquido"]) == 6 and float(row["Custos"]) == -4
        if key == "operacoes":
            assert row["Deals"] == f"1, {ticket}"
    select_account(page, "calendario", login)
    page.text("+6,00")
    assert account_facts.revision_summary(engine, base, "QA")["pending"] == 2
    assert not other.errors


def test_offline_paths_select_saved_account_without_confirming_live_identity(chrome_plus):
    page, ctx = chrome_plus
    login = 2**53 + 101
    account_facts.ingest(ctx.db.engine, login, "QA|A", _qa_pair(), source="QA")
    page.route("visao-geral")
    page.text("Serviço local conectado.")
    page.js("sessionStorage.setItem('mt5p.settingsTab','diagnostico')")
    page.click("Conectar ao MT5")
    wait_for("foco na conexão", lambda: page.js("document.activeElement.innerText === 'Conexão e instâncias'"))
    assert not page.js("document.querySelector('dialog[open]') !== null")
    page.route("performance")
    page.click("Patrimônio")
    page.text("Sem identidade de conta")
    assert page.js("""['Gravar amostra','Iniciar coleta'].every(t =>
      [...document.querySelectorAll('main button')].some(el => el.innerText === t && el.disabled))""")
    page.click("Ordens históricas")
    page.text("Sem sincronização registrada")
    page.text(f"Conta {login} · QA|A")
    page.click("Ordens pendentes da instância principal")
    wait_for("foco em pendentes", lambda: page.js("document.activeElement.innerText === 'Ordens pendentes'"))
    page.click("Ordens finalizadas")
    page.text("Sem sincronização registrada")
    page.click("Negócios executados nesta conta")
    page.text(f"Conta {login} · QA|A")
    assert page.js("document.querySelector('main [aria-selected=true]').innerText === 'Conta'")
    assert not page.errors


def test_historical_orders_retain_last_receipt_and_exact_tickets(chrome_plus):
    from types import SimpleNamespace
    from mt5_extracao.api.terminal import TerminalGateway
    from tests.test_mt5_plus_api import OrderHistoryFake

    page, ctx = chrome_plus
    fake = OrderHistoryFake()
    fake.login, fake.server = 2**53 + 1, "QA|A"
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: fake, cache_seconds=0)
    fake.order_result = ()
    page.route("performance")
    page.click("Ordens históricas")
    page.text("ainda não tem uma leitura confirmada de ordens")
    page.click("Sincronizar histórico da conta")
    page.text("A última consulta confirmada não trouxe ordens")
    page.text("Janela sincronizada sem ordens")
    first = 2**53 + 1
    fake.order_result = tuple(SimpleNamespace(ticket=first + i, time_done=1719400000 + i // 2,
                                              type=0, state=4, symbol="QA", magic=7,
                                              volume_initial=1.125, volume_current=0, price_open=1.12345)
                              for i in range(260))
    page.click("Sincronizar histórico da conta")
    page.text("Mostrando 250 de 260")
    page.text("Sincronizada com ordens")
    page.text("Volume inicial")
    page.text("Moeda da conta no recibo BRL")
    page.text("1,125")
    page.text("1,12345")
    page.text("executada")
    page.text(f"Conta {fake.login} · QA|A")
    receipt = "document.querySelector('[data-confirmed-order-read]').dataset.confirmedOrderRead"
    page.capture("ordens")
    confirmed = page.js(receipt)
    page.click("Carregar ordens mais antigas")
    page.text("Mostrando 260 de 260")
    page.text("Fim da lista.")
    assert page.js("[...document.querySelectorAll('#main tbody tr')].map(row => row.cells[0].textContent)") == [
        str(first + i) for i in reversed(range(260))]
    saved, fake.order_result = fake.order_result, None
    page.click("Sincronizar histórico da conta")
    page.text("Leitura de ordens históricas indisponível")
    assert page.js(receipt) == confirmed
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova página", lambda: page.js("performance.timeOrigin") != before)
    page.text("Leitura de ordens históricas indisponível")
    page.text("Mostrando 250 de 260")
    assert page.js(receipt) == confirmed
    fake.order_result = saved
    page.click("Sincronizar histórico da conta")
    page.text("Leitura de ordens históricas recuperada.")
    page.capture("recuperada")
    assert page.js(receipt) != confirmed
    select_account(page, "performance", fake.login)
    previous = fake.order_reads
    fake.server = "QA|B"
    page.click("Sincronizar histórico da conta")
    page.text("A conta conectada difere da seleção")
    assert fake.order_reads == previous
    assert page.js(receipt) != confirmed


def test_export_rejects_changed_rows_beyond_500_and_reloads(chrome_plus, tmp_path):
    page, ctx = chrome_plus
    rows = [dict(row, position_id=i+1, ticket=2*i+j+1, time=row["time"]+180*i)
            for i in range(501) for j, row in enumerate(_qa_pair())]
    account_facts.ingest(ctx.db.engine, 11, "QA", rows, source="QA")
    page.call("Browser.setDownloadBehavior", behavior="allow", downloadPath=str(tmp_path))
    page.route("performance")
    page.text("500 mais recentes de 501")
    file = tmp_path / "mt5plus-operacoes.csv"

    def download():
        assert page.js("""(() => {
            const button = [...document.querySelectorAll('main section.card:not(.ranking) > h2 button')]
                .find(el => el.innerText === 'Exportar CSV');
            if (!button || button.disabled) return false;
            button.click();
            return true;
        })()""")

    account_facts.ingest(ctx.db.engine, 11, "QA", [dict(rows[1], commission=-3)], source="QA")
    download()
    page.text("O resultado mudou")
    assert not file.exists()
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova consulta", lambda: page.js("performance.timeOrigin") != before)
    page.text("500 mais recentes de 501")
    page.text("total não conciliado")
    download()
    page.text("CSV gerado com 501 operações")
    wait_for("CSV integral", lambda: file.is_file() and file.stat().st_size)
    with file.open(encoding="utf-8-sig", newline="") as stream:
        records = list(csv.DictReader(stream, delimiter=";"))
    assert len(records) == 501 and records[-1]["Estado"] == "incompleta"
    assert records[-1]["Líquido"] == "" and records[-1]["Deals"] == "1, 2"
    assert sum(float(r["Líquido"] or 0) for r in records) == 4000


def test_equity_sample_chart_keeps_gap_and_never_writes_changed_identity(chrome_plus, monkeypatch):
    from types import SimpleNamespace
    from mt5_extracao.api import equity as service
    from mt5_extracao.api.terminal import TerminalGateway
    from mt5_extracao.collector import equity
    from tests.test_mt5_plus_api import LiveFake

    page, ctx = chrome_plus
    backend = LiveFake()
    now = SimpleNamespace(ms=1720000000123)
    monkeypatch.setattr(service, "time", SimpleNamespace(time_ns=lambda: now.ms * 1000000))
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: backend, cache_seconds=0)
    page.route("performance")
    page.click("Patrimônio")
    page.text("Nenhuma amostra de patrimônio nesta conta.")
    page.click("Gravar amostra")
    page.text("Gravar uma amostra de patrimônio")
    page.click("Confirmar")
    page.text("1 amostra(s)")
    first = equity.identity(vars(backend.account_info()))
    assert len(equity.history(ctx.db.engine, first)["items"]) == 1
    now.ms += 3000
    page.click("Gravar amostra")
    page.click("Confirmar")
    page.text("2 amostra(s) · 2 segundo(s) sem amostra")
    page.text("2 trecho(s)")
    page.click("Investigar as últimas 24 horas")
    page.text("3.598 segundos sem observação")
    page.click("Investigar as últimas 24 horas")
    wait_for("curva patrimonial", lambda: page.js(
        """!!document.querySelector('[aria-label="Patrimônio observado em UTC"] canvas')"""))
    assert page.js("""document.getElementById('topbar').innerText.includes('Fake-Demo')""")
    page.js("""document.querySelector('[aria-label="Patrimônio observado em UTC"]').scrollIntoView({block:"center",behavior:"instant"})""")
    page.capture("patrimonio")
    # Dois pontos isolados não podem virar uma linha horizontal no intervalo sem observação.
    def paint():
        return page.js("""(() => {
          const area = document.querySelector('[aria-label="Patrimônio observado em UTC"]');
          const probe = document.createElement("canvas").getContext("2d");
          probe.fillStyle = getComputedStyle(area).getPropertyValue("--series0").trim();
          probe.fillRect(0,0,1,1);
          const rgb = probe.getImageData(0,0,1,1).data;
          const widths = [];
          for (const c of area.querySelectorAll("canvas")) {
            if (c.width < area.clientWidth * .6 || c.height < 50) continue;
            const pixels = c.getContext("2d").getImageData(0,0,c.width,c.height).data;
            const xs = new Set();
            for (let i=0; i<pixels.length; i+=4) {
              if (pixels[i+3] > 220 && [0,1,2].every(j => Math.abs(pixels[i+j]-rgb[j]) <= 3)) {
                xs.add((i/4)%c.width);
              }
            }
            if (xs.size) widths.push([xs.size / c.width, (Math.max(...xs)-Math.min(...xs)) / c.width]);
          }
          return widths.find(([ink, distance]) => distance > .25);
        })()""")
    width, separation = wait_for("pontos de patrimônio separados", paint)
    assert width < .10 and separation > .25
    page.click("Gravar amostra")
    page.text("Gravar uma amostra de patrimônio")
    backend.account_info = lambda: SimpleNamespace(**{**vars(LiveFake().account_info()), "server": "Outro"})
    page.text("conta 123456 · Outro")
    page.click("Confirmar")
    page.text("A leitura mudou.")
    assert not page.js("""document.body.innerText.includes("2 amostra(s)")""")
    assert not equity.history(ctx.db.engine, dict(first, server="Outro"))["items"]
    assert len(equity.history(ctx.db.engine, first)["items"]) == 2
    backend.account_info = lambda: None
    page.text("Sem identidade de conta")
    assert page.js("""[...document.querySelectorAll('button')].some(
        b => b.innerText.trim() === 'Gravar amostra' && b.disabled)""")


def test_equity_collector_is_explicit_survives_navigation_and_stops_from_plus(chrome_plus):
    from mt5_extracao.api.terminal import TerminalGateway
    from tests.test_mt5_plus_api import LiveFake

    page, ctx = chrome_plus
    ctx.gateway = TerminalGateway(ctx.config_path, provider=LiveFake, cache_seconds=0)
    ctx.test_sampler.factory = LiveFake
    page.route("performance")
    page.click("Patrimônio")
    page.text("Coletor · Desligado")
    page.text("Nenhuma amostra de patrimônio nesta conta.")
    page.js("""document.querySelector('[aria-label="Intervalo em segundos"]').value = '0'""")
    page.click("Iniciar coleta")
    page.text("Escolha um intervalo inteiro")
    assert not ctx.test_sampler.status()["active"]
    page.js("""document.querySelector('[aria-label="Intervalo em segundos"]').value = '1'""")
    page.click("Iniciar coleta")
    page.text("A coleta continua com a janela fechada")
    page.click("Confirmar")
    page.text("Parar coleta")
    page.route("operar")
    assert ctx.test_sampler.wait_samples(2, timeout=10)
    page.route("atividade")
    page.text("Patrimônio da instância principal")
    wait_for("consumo do coletor", lambda: page.js(
        """['main','footer'].every(id => document.getElementById(id).innerText.includes('· CPU '))"""))
    page.capture("saude-coletor")
    assert page.js("""(() => {
      const el = document.getElementById('footer');
      el.scrollIntoView({block:'end',behavior:'instant'});
      const rect = el.getBoundingClientRect();
      return rect.top > document.getElementById('topbar').getBoundingClientRect().bottom && rect.bottom <= innerHeight + 1;
    })()""")
    page.capture("rodape-coletor")
    page.js("window.scrollTo({top:0,behavior:'instant'})")
    page.route("performance")
    page.click("Patrimônio")
    page.text("Intervalo efetivo (mediana)")
    page.text("Última gravação")
    page.text("Patrimônio observado")
    page.capture("coletor")
    assert page.js("""[...document.querySelectorAll('button')].some(
      b => b.innerText.trim() === 'Gravar amostra' && b.disabled)""")
    page.click("Parar coleta")
    page.text("Parar a coleta desta conta?")
    page.click("Confirmar")
    wait_for("parada do coletor", lambda: page.js(
        """document.getElementById('main').innerText.includes('Coletor · Desligado')"""))
    assert not ctx.test_sampler.status()["active"]
    page.click("Reler patrimônio")
    page.text("Último registro")


def test_robot_policy_read_only_missing_invalid_and_insufficient(chrome_plus):
    page, ctx = chrome_plus
    page.route("robos")
    page.text("Operação REAL bloqueada no Plus")
    page.text("Política ausente")
    page.text("Confirmação manual pendente")
    assert not ctx.config.has_option("ROBOTS", "allow_real")
    ctx.config.read_dict({"ROBOTS": {"allow_real": "false", "min_demo_days": "7", "max_real_risk_pct": "nan"}})
    page.click("Conferir política")
    page.text("max_real_risk_pct inválido")
    page.text("7 dias")
    page.capture("politica")
    assert ctx.config.get("ROBOTS", "allow_real") == "false"


@pytest.mark.parametrize("theme", ["escuro", "claro"])
def test_configure_inactive_instance_in_browser_without_opening_terminal(chrome_plus, tmp_path, monkeypatch, theme):
    from mt5_extracao.bootstrap import mt5_locator
    from tests.test_mt5_plus_instances import terminal
    from mt5_extracao.api.instances import registered

    page, ctx = chrome_plus
    path = terminal(tmp_path, "ambiente-qa")
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: False)
    monkeypatch.setattr(mt5_locator, "find_installations",
                        lambda: mt5_locator.find_wine_installations([path.parents[2]]))
    page.route("configuracoes")
    page.click("Conexão e instâncias")
    page.text("Instância principal (config.ini)")
    page.click("Procurar instalações")
    page.click("Usar instalação")
    page.text("NOVA INSTÂNCIA")
    assert page.js("""document.activeElement.getAttribute('aria-label')""") == "Nome da instância"
    assert page.js("""[...document.querySelectorAll('#main input')].some(el => el.value.endsWith('Terminal QA'))""")
    assert not registered(ctx.db)
    page.js("""document.querySelector('[aria-label="Nome da instância"]').value = 'Mesa QA'""")
    page.js("""document.querySelector('[aria-label="Porta da ponte"]').value = '19200'""")
    page.click("Salvar instância")
    page.text("Apenas cadastro local")
    page.click("Cancelar")
    wait_for("retorno ao formulário", lambda: page.js("!document.querySelector('dialog[open]')"))
    assert not registered(ctx.db)
    page.click("Salvar instância")
    page.click("Confirmar")
    page.text("Mesa QA · revisão 1 salva. Conexão inativa.")
    page.click("Editar Mesa QA")
    page.js("""document.querySelector('[aria-label="Nome da instância"]').value = 'Mesa B'""")
    page.click("Salvar instância")
    page.click("Confirmar")
    page.text("Mesa B · revisão 2 salva. Conexão inativa.")
    page.js(f"localStorage.setItem('mt5p.theme','{theme}')")
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("reabrir configurações", lambda: page.js("performance.timeOrigin") != before)
    page.text("Editar Mesa B")
    page.text("19200 · inativa")
    assert page.js("document.documentElement.dataset.theme") == ("dark" if theme == "escuro" else "light")
    page.js("""[...document.querySelectorAll('button')].find(
        el => el.innerText === 'Editar Mesa B').scrollIntoView({block:'center',behavior:'instant'})""")
    wait_for("tabela de instâncias estabilizada", lambda: page.js("""(() => {
        const button = [...document.querySelectorAll("button")].find(el => el.innerText === "Editar Mesa B");
        const wrap = button?.closest(".table-wrap");
        return wrap && wrap.getAnimations({subtree:true}).length === 0 &&
            wrap.scrollWidth <= wrap.clientWidth && wrap.innerText.includes("Cadastrada");
    })()"""))
    ratio = page.js("""(() => {
        const button = [...document.querySelectorAll('button')].find(el => el.innerText === 'Editar Mesa B');
        const cell = button.closest('tr').querySelector('td');
        const luma = color => {
            const [r, g, b] = color.match(/[0-9]+/g).slice(0, 3).map(Number).map(x => x / 255)
                .map(x => x <= 0.04045 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4);
            return 0.2126*r + 0.7152*g + 0.0722*b;
        };
        const fg = luma(getComputedStyle(cell).color);
        const bg = luma(getComputedStyle(cell.closest('.card')).backgroundColor);
        return (Math.max(fg, bg) + 0.05) / (Math.min(fg, bg) + 0.05);
    })()""")
    page.capture("instancia-inativa")
    print(f"Contraste da instância após recarga em tema {theme} {ratio:.2f}")
    assert ratio >= 4.5
    rows = registered(ctx.db)
    assert len(rows) == 1 and rows[0]["revision"] == 2 and rows[0]["login"] is None


def test_probe_from_settings_is_scoped_and_loses_old_account_on_error(chrome_plus, tmp_path, monkeypatch):
    from functools import partial

    from mt5_extracao.api import instances
    from tests.test_mt5_plus_instances import terminal, instance
    from tests.test_mt5_plus_instance_probe import _source

    page, ctx = chrome_plus
    monkeypatch.setattr(instances.mt5_locator.paths, "is_windows", lambda: False)
    instances.save(ctx, instance(terminal(tmp_path, "teste")))
    ctx.instance_source = _source
    page.route("configuracoes")
    page.click("Conexão e instâncias")
    page.click("Verificar conexão")
    login = str(2**53 + 19200)
    page.text(f"{login} · Servidor-{login}")
    page.text("19200 · verificada")
    page.text("BRL · Fake · build 5000")
    assert page.js("""[...document.querySelectorAll('#main tr')].some(row =>
        ['Consultada', 'DEMO', 'hedging'].every(value => row.innerText.includes(value)))""")
    assert login not in page.js("document.getElementById('topbar').innerText")
    page.js("""[...document.querySelectorAll('button')].find(
        el => el.innerText === 'Verificar conexão').scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("leitura-pontual")
    ctx.instance_source = partial(_source, change="account")
    page.click("Verificar conexão")
    page.text("Terminal, conta ou modo indisponível ou divergente")
    assert login not in page.js("document.getElementById('main').innerText")


def test_second_magic_in_mixed_position_is_searchable_without_double_counting(chrome_plus):
    page, ctx = chrome_plus
    high = 2**53 + 71
    a, b = _qa_pair()
    account_facts.ingest(ctx.db.engine, 11, "QA|A", [dict(a, magic=0), dict(b, magic=high)], source="QA")
    account_facts.ingest(ctx.db.engine, 11, "QA|B", [a, b], source="QA")
    for view in ("performance", "calendario"):
        select_account(page, view, 11)
        page.click("Robôs/magics")
        assert page.js(f"""(() => {{
          const box = document.querySelector('details.multi[open]');
          const search = box.querySelector('input[type=search]');
          if (!search) return false;
          search.value = '{high}';
          search.dispatchEvent(new Event("input", {{bubbles:true}}));
          const rows = box.querySelectorAll(".multi-list label");
          if (rows.length !== 1 || rows[0].innerText.trim() !== "Magic {high}") return false;
          rows[0].click();
          box.open = false;
          return true;
        }})()""")
        page.text(f"magics {high}")
        if view == "performance":
            page.text("1 operação(ões) incompleta(s) fora dos totais")
            page.text(f"0, {high}")
            page.js("""document.querySelector("details.multi").scrollIntoView({block:"center",behavior:"instant"})""")
            page.capture("magic-misto")
        assert not page.errors


def test_magic_names_conflict_in_two_tabs_and_survive_calendar_navigation(chrome_plus):
    page, ctx = chrome_plus
    for server in ("QA|A", "QA|B"):
        account_facts.ingest(ctx.db.engine, 11, server, _qa_pair(), source="QA")

    def start(tab, name):
        select_account(tab, "performance", 11)
        tab.click("Editar rótulos por magic")
        tab.text("Revisão do rótulo 0")
        assert tab.js(f"""(() => {{
          document.querySelector('[aria-label="Nome do robô"]').value = '{name}';
          document.querySelector('[aria-label="Notas do robô"]').value = 'Versão de QA';
          document.querySelector('[aria-label="Cor do rótulo"]').value = '#223344';
          return true;
        }})()""")

    start(page, "Anterior")
    other = page.another_tab()
    start(other, "Carteira azul")
    other.click("Salvar rótulo")
    other.text("Carteira azul (7)")
    page.call("Page.bringToFront")
    page.click("Salvar rótulo")
    page.text("O rótulo mudou")
    page.click("Recarregar rótulos")
    page.text("Carteira azul (7)")
    page.click("Editar rótulos por magic")
    page.text("Revisão do rótulo 1")
    assert page.js("""document.querySelector('[aria-label="Notas do robô"]').value === "Versão de QA" &&
        document.querySelector('[aria-label="Cor do rótulo"]').value === '#223344'""")
    assert page.js("document.querySelector('.ranking table').innerText.includes('Carteira azul (7)')")
    page.capture("rotulo-magic")
    select_account(page, "calendario", 11)
    page.click("Robôs/magics")
    assert page.js("""(() => {
      const box = document.querySelector('details.multi[open]');
      const search = box.querySelector('input[type=search]');
      search.value = "AZUL";
      search.dispatchEvent(new Event("input", {bubbles:true}));
      const matches = box.querySelectorAll(".multi-list label");
      return matches.length === 1 && matches[0].innerText.trim() === "Carteira azul (7)";
    })()""")
    assert not page.errors and not other.errors


def test_registry_unavailable_is_not_an_empty_installation_list(chrome_plus, monkeypatch):
    page, ctx = chrome_plus
    page.route("configuracoes")
    page.text("Conexão e instâncias")
    with monkeypatch.context() as error:
        error.setattr(type(ctx), "db", property(lambda self: None))
        page.click("Conexão e instâncias")
        page.text("Instância principal (config.ini)")
        page.text("Cadastro indisponível")
        assert page.js("""[...document.querySelectorAll("main button")].some(b =>
            b.innerText === "Cadastrar instância" && b.disabled)""")
        page.capture("cadastro-indisponivel")
    page.click("Reler instâncias")
    page.click("Como a conexão é verificada")
    page.text("Verificar conexão consulta uma ponte Wine")
    assert not page.js("document.body.innerText.includes('Cadastro indisponível')")
    page.click("Cadastrar instância")
    page.text("NOVA INSTÂNCIA")


def test_battery_report_is_not_permission_and_matches_selected_context(chrome_plus, monkeypatch):
    import threading
    from mt5_extracao.robots import battery
    page, _ = chrome_plus
    started = threading.Event()
    resume = threading.Event()

    def synthetic(db, config, robot, robots, preset, deep, symbol):
        assert not deep
        started.set()
        assert resume.wait(8)
        return battery.Report(robot.key, preset or "", [
            battery.Item(battery.STATIC, "static", "Código de teste", battery.OK),
            battery.Item(battery.STATISTICAL, "stats", "Estatística de teste", battery.OK)],
            run_id="run-qa", check_id="check-qa", symbol="EURUSD", timeframe="M15",
            created_at="2026-12-14T12:00:00")

    monkeypatch.setattr(battery, "run_battery", synthetic)
    page.route("robos")
    page.click("Super ATR")
    page.click("Rodar bateria")
    try:
        wait_for("bateria em andamento", started.is_set)
        assert page.js("""['Backtest avaliado','Preset da bateria'].every(label =>
          document.querySelector('[aria-label="' + label + '"]').disabled)""")
    finally:
        resume.set()
    page.text("Bateria aprovada")
    page.text("Esta avaliação não autoriza operação em DEMO ou REAL.")
    page.text("run-qa")
    page.text("check-qa")
    page.js("""document.querySelector('[aria-label="Backtest avaliado"]').scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("bateria-sem-autorizacao")
    assert not page.js("""document.body.innerText.includes("pode rodar em conta de demonstração")""")
    assert page.js("""(() => {
      const symbol = document.querySelector('[aria-label="Backtest avaliado"]');
      symbol.value = "";
      symbol.dispatchEvent(new Event("change", {bubbles:true}));
      return !symbol.disabled && !document.body.innerText.includes("Bateria aprovada");
    })()""")
    assert not page.errors



def test_platform_flags_change_while_robot_review_stays_read_only(chrome_plus, monkeypatch):
    page, ctx = chrome_plus
    sample = dict(state="conectado", message="Leitura QA", checked_at="2026-12-14T12:00:00+00:00",
                  terminal={"name": "Teste", "trade_allowed": False},
                  account={"login": 11, "login_text": "11", "server": "QA",
                           "trade_mode": "DEMO", "trade_allowed": True})
    monkeypatch.setattr(ctx.gateway, "status", lambda *a, **kw: sample.copy())
    page.route("robos")
    page.text("Plataforma bloqueada · negociação algorítmica desligada")
    page.text("Instância principal · 11 · QA")
    page.capture("bloqueio-plataforma")
    sample["terminal"] = {"name": "Teste", "trade_allowed": True}
    sample["account"] = dict(sample["account"], trade_allowed=False)
    page.text("A conta informa bloqueio de negociação")
    assert page.js('!document.body.innerText.includes("Plataforma bloqueada")')
    sample["terminal"] = {"name": "Teste", "trade_allowed": "false"}
    sample["account"] = dict(sample["account"], trade_allowed=True)
    page.text("Estado da negociação algorítmica indisponível")
    page.route("configuracoes")
    page.click("Conexão e instâncias")
    page.text("Instância principal (config.ini)")
    page.text("Estado da negociação algorítmica indisponível")
    assert page.js('!document.body.innerText.includes("negociação algorítmica ligada")')
    page.route("robos")
    sample["terminal"] = {"name": "Teste", "trade_allowed": True}
    page.text("Negociação algorítmica ligada no terminal")
    page.text("Operação REAL bloqueada no Plus")
    sample.update(state="terminal_desconectado", terminal=None, account=None)
    page.text("Plataforma sem leitura confirmada")
    assert page.js('!document.body.innerText.includes("Negociação algorítmica ligada no terminal")')
    assert not page.errors



def test_disconnected_window_discards_first_delayed_terminal_response(chrome_plus, monkeypatch):
    page, ctx = chrome_plus
    sample = dict(state="conectado", message="Leitura QA", checked_at="2026-12-14T12:00:00+00:00",
                  terminal={"name": "Teste", "trade_allowed": False},
                  account={"login": 11, "server": "QA_NOVA", "trade_mode": "DEMO", "trade_allowed": True})
    monkeypatch.setattr(ctx.gateway, "status", lambda *a, **kw: sample.copy())
    page.call("Page.addScriptToEvaluateOnNewDocument", source="""{
      const original = window.fetch;
      const trace = window.terminalQA = {};
      window.fetch = async (...args) => {
        const response = await original(...args);
        if (args[0] === "/api/terminal") {
          response.json = () => new Promise(resolve => {
            trace.release = () => {
              resolve({state:"conectado",terminal:{trade_allowed:true},account:{login:1,server:"QA_VELHA"}});
              requestAnimationFrame(() => { trace.processed = true; });
            };
          });
        }
        return response;
      };
      window.WebSocket = class extends WebSocket {
        addEventListener(type, listener, ...options) {
          if (type !== "message") return super.addEventListener(type, listener, ...options);
          return super.addEventListener(type, event => {
            const m = JSON.parse(event.data);
            if (m.topic !== "terminal" || m.type !== "state") return listener(event);
            if (!trace.first) trace.first = this;
            else if (this !== trace.first) trace.snapshot = () => listener(event);
          }, ...options);
        }
      };
    }""")
    page.call("Page.reload", ignoreCache=True)
    wait_for("primeiro retrato retido", lambda: page.js("!!(terminalQA.first && terminalQA.release)"))
    page.js("terminalQA.first.close()")
    wait_for("novo canal antes do primeiro retrato", lambda: page.js("!!terminalQA.snapshot"))
    page.js("terminalQA.release()")
    wait_for("leitura antiga processada", lambda: page.js("terminalQA.processed"))
    assert not page.js('document.body.innerText.includes("QA_VELHA")')
    page.js("terminalQA.snapshot()")
    page.text("QA_NOVA")
    assert not page.errors


def test_platform_identity_in_settings_follows_socket_without_clearing_form(chrome_plus, monkeypatch):
    page, ctx = chrome_plus
    sample = dict(state="conectado", message="Leitura QA", checked_at="2026-12-14T12:00:00+00:00",
                  terminal={"name": "Teste", "trade_allowed": False},
                  account={"login": 11, "login_text": "11", "server": "QA_ANTIGA", "trade_mode": "DEMO"})
    monkeypatch.setattr(ctx.gateway, "status", lambda *a, **kw: sample.copy())
    page.route("configuracoes")
    page.click("Conexão e instâncias")
    page.text("Instância principal (config.ini)")
    page.text("Instância principal · 11 · QA_ANTIGA")
    assert page.js("document.querySelector('main tbody').innerText.includes('QA_ANTIGA')")
    page.click("Cadastrar instância")
    page.text("NOVA INSTÂNCIA")
    page.js("document.querySelector('main form input').value='Rascunho'")
    sample["account"] = {"login": 12, "login_text": "12", "server": "QA_NOVA", "trade_mode": "DEMO"}
    page.text("Instância principal · 12 · QA_NOVA")
    assert not page.js("document.body.innerText.includes('QA_ANTIGA')")
    assert page.js("document.querySelector('main tbody').innerText.includes('QA_NOVA')")
    sample.update(state="terminal_desconectado", account=None, terminal=None)
    page.text("Terminal indisponível.")
    page.text("A ponte respondeu. Confira se o terminal principal está aberto")
    assert page.js("document.querySelector('main tbody').innerText.includes('Desconectado')")
    assert not page.js("document.body.innerText.includes('QA_NOVA')")
    assert page.js("document.querySelector('main form input').value") == "Rascunho"
    assert not page.errors


def test_history_period_returns_with_exact_account_filters_and_rejects_late_response(chrome_plus, monkeypatch):
    import datetime as dt
    import threading
    from types import SimpleNamespace

    from mt5_extracao.api import calendar_view, performance_view

    page, ctx = chrome_plus
    login = 2**53 + 113
    now = int(dt.datetime(2026, 12, 20, 12, tzinfo=dt.timezone.utc).timestamp())
    monkeypatch.setattr(performance_view, "time", SimpleNamespace(time=lambda: now))
    pairs = []
    for i, (days, magic, net) in enumerate([(1, 0, -6), (2, 7, 4), (12, 0, 59)]):
        pairs.extend({**row, "ticket": 2*i + j + 1, "position_id": i+1, "magic": magic,
                      "time": now-days*86400 + j*60} for j, row in enumerate(_qa_pair(profit=net+2)))
    for server in ("QA|A", "QA|B"):
        account_facts.ingest(ctx.db.engine, login, server, pairs, source="QA")

    def choose(name, value):
        assert page.js(f"""(() => {{
            const box = document.querySelector('select[aria-label="{name}"]');
            if (!box) return false;
            box.value = "{value}";
            box.dispatchEvent(new Event("change"));
            return box.value === "{value}";
        }})()""")

    def result(amount):
        wait_for(amount, lambda: page.js(
            f"""document.querySelector(".scope-result strong")?.innerText === "{amount}" """))

    select_account(page, "performance", login)
    choose("Origem", "manual")
    result("+53,00")
    choose("Período global", "7")
    result("-6,00")
    page.route("calendario")
    page.text("mês inteiro")
    result("-6,00")
    assert "+53,00" in page.js('document.querySelector(".calendar-reference").innerText')
    page.call("Page.reload", ignoreCache=True)
    result("-6,00")
    assert json.loads(page.js("""document.querySelector('select[aria-label="Conta"]').value""")) == [str(login), "QA|A"]
    assert page.js("""document.querySelector('select[aria-label="Origem"]').value""") == "manual"
    page.click("Ver dias completos")
    page.text("Voltar ao recorte")
    page.click("Voltar ao recorte")
    page.text("Ver dias completos")

    called, release, done = threading.Event(), threading.Event(), threading.Event()
    original = calendar_view.calendar

    def delayed(*args, **kwargs):
        if kwargs.get("period") == "30":
            called.set()
            assert release.wait(10)
            done.set()
        return original(*args, **kwargs)

    monkeypatch.setattr(calendar_view, "calendar", delayed)
    try:
        choose("Período global", "30")
        assert called.wait(5)
        choose("Período global", "today")
        page.text("Sem amostra elegível")
    finally:
        release.set()
    assert done.wait(5)
    page.route("performance")
    page.text("Sem amostra elegível")
    choose("Período global", "7")
    result("-6,00")


def test_finance_summary_uses_exact_daily_selection_and_retains_manual(chrome_plus):
    from tests.test_mt5_plus_periods import account

    page, ctx = chrome_plus
    rows = account(("2026-12-01T12:00", -10), ("2026-12-03T13:00", 0),
                   ("2026-12-04T11:00", 12), ("2026-12-04T12:00", -7))["deals"]
    account_facts.ingest_deals(ctx.db.engine, 42, "QA|A", rows)
    select_account(page, "performance", 42)
    page.text("Os custos superaram o ganho bruto")
    page.text("Menor resultado por origem")
    page.text("Sem recibo de sincronização")
    page.text("Moeda não informada")
    page.text("3 dias com operações · 4 operações fechadas")
    page.js("""document.querySelector('[aria-label="Ver trajetória da posição 4"]').click()""")
    page.text("MFE e MAE indisponíveis")
    assert page.js("document.activeElement.innerText") == "Fechar trajetória"
    page.click("Fechar trajetória")
    page.click("Conferir por conta, ativo e origem")
    page.text("Sem confronto")
    assert "Pior robô" not in page.js("document.body.innerText")
    assert page.js("document.querySelector('.scope-result strong').innerText") == "-5,00"
    page.click("Por origem")
    page.text("Manual (magic 0) -17,00")
    page.js("document.querySelector('.result-curve-list input').click()")
    page.text("oculta")
    assert page.js("document.querySelector('.scope-result strong').innerText") == "-5,00"
    page.click("Consultar resultados por dia em tabela")
    page.text("Zerado · Cobertura desconhecida")
    page.text("Sem dados · Cobertura desconhecida")
    page.click("04/12/2026")
    page.text("Saídas de 04/12/2026 · 2")
    values = page.js("""[...document.querySelectorAll(".day-inspection tbody tr")].map(r => r.cells[5].innerText)""")
    assert sorted(values) == ["+12,00", "-7,00"]
    page.click("Fechar saídas")
    assert page.js("document.activeElement.innerText") == "04/12/2026"
    account_facts.ingest_deals(ctx.db.engine, 42, "QA|A", [
        {**d, "ticket": d["ticket"] + 100, "position_id": 88} for d in rows[-2:]])
    page.click("04/12/2026")
    page.text("O recorte mudou")
    assert not page.errors


def test_calendar_detail_focus_scale_and_composed_contrast(chrome_plus):
    from tests.test_mt5_plus_palette_browser import key
    from tests.test_mt5_plus_periods import account

    page, ctx = chrome_plus
    account_facts.ingest_deals(ctx.db.engine, 42, "QA|A", account(
        ("2026-12-03T13:00", 0), ("2026-12-04T11:00", 35), ("2026-12-14T12:00", -20),
        ("2026-12-18T13:00", 12), ("2026-12-18T14:00", -7))["deals"])
    # Cores calculadas também podem vir em color(srgb ...). Ler o pixel composto pelo próprio navegador.
    ratios = """(() => {
        const c = document.createElement("canvas").getContext("2d", {willReadFrequently: true});
        const luma = () => c.getImageData(0,0,1,1).data.slice(0,3).reduce((total, value, i) => {
            const x = value / 255;
            return total + [0.2126,0.7152,0.0722][i] * (x <= 0.04045 ? x / 12.92 : ((x+.055)/1.055)**2.4);
        },0);
        return [...document.querySelectorAll(".cal-day.has > *")].map(el => {
            c.fillStyle = getComputedStyle(el.parentElement).backgroundColor;
            c.fillRect(0,0,1,1);
            const bg = luma();
            c.fillStyle = getComputedStyle(el).color;
            c.fillRect(0,0,1,1);
            const fg = luma();
            return (Math.max(fg,bg)+.05)/(Math.min(fg,bg)+.05);
        });
    })()"""
    for theme, scale, width in [("escuro", "1", 1280), ("claro", "1.15", 880), ("escuro", "1.3", 901)]:
        page.call("Emulation.setDeviceMetricsOverride", width=width, height=800, deviceScaleFactor=1, mobile=False)
        page.route("configuracoes")
        page.click("Aparência")
        for label, value in [("Tema", theme), ("Escala", scale), ("Animações", "off")]:
            page.js(f"""(() => {{
              const el = document.querySelector('[aria-label="{label}"]');
              el.value = "{value}";
              el.dispatchEvent(new Event("change"));
            }})()""")
        for selector, base in [("body", 14), ("main h1", 22), ("main h2", 16), ("#topbar select", 12.5),
                               ("#nav a", 14), ("main button", 14)]:
            size = page.js(f"parseFloat(getComputedStyle(document.querySelector('{selector}')).fontSize)")
            assert size == pytest.approx(base * float(scale), abs=0.01)
        select_account(page, "calendario", 42)
        assert min(page.js(ratios)) >= 4.5
        assert page.js("""[...document.querySelectorAll('.cal-day .v')].every(e=>
            e.scrollWidth <= e.clientWidth && e.offsetHeight <= parseFloat(getComputedStyle(e).lineHeight)+1)""")
        page.js("""document.querySelector(".cal-day[data-date='2026-12-18']").focus()""")
        # Um botão nativo também exige o evento de caractere, além de rawKeyDown.
        page.call("Input.dispatchKeyEvent", type="keyDown", key="Enter", code="Enter", text="\r",
                  windowsVirtualKeyCode=13)
        page.call("Input.dispatchKeyEvent", type="keyUp", key="Enter", code="Enter", windowsVirtualKeyCode=13)
        page.text("Dia 18/12/2026")
        assert page.js("""(() => {
            const target = document.activeElement;
            const bottom = document.getElementById("topbar").getBoundingClientRect().bottom;
            const shown = [...target.querySelectorAll("h2, button[aria-label='Fechar o dia'], .value")];
            return target.id === "calendar-detail" && shown[2].textContent === "+5,00" && shown.slice(0,3).every(e => {
              const b = e.getBoundingClientRect();
              return b.top >= bottom && b.bottom <= innerHeight && b.right <= innerWidth;
            });
        })()""")
        key(page, "Escape", 27)
        assert page.js("""document.activeElement.dataset.date === "2026-12-18" &&
            document.activeElement.getAttribute("aria-expanded") === "false" &&
            document.activeElement.getBoundingClientRect().top >= document.getElementById("topbar").offsetHeight""")
    assert not page.errors

def test_account_comparison_points_ranking_and_return(chrome_plus):
    from tests.test_mt5_plus_periods import account
    page,ctx=chrome_plus
    rows=account((("2026-12-11T12:00",30)),(("2026-12-14T12:00",-20)),(("2026-12-18T12:00",5)))["deals"]
    account_facts.ingest_deals(ctx.db.engine,42,"QA|A",rows)
    select_account(page,"performance",42)
    page.text("Resultado acumulado por operação fechada")
    page.js("""(()=>{const r=document.querySelector('[aria-label="Instante de fechamento"]');r.value=0;r.dispatchEvent(new Event('input'))})()""")
    page.click("Fixar ponto de comparação")
    page.js("""(()=>{const r=document.querySelector('[aria-label="Instante de fechamento"]');r.value=1;r.dispatchEvent(new Event('input'))})()""")
    page.text("Comparação desde")
    page.text("Acumulado: -20,00")
    page.click("Limpar ponto de comparação")
    headers=page.js("[...document.querySelectorAll('.ranking thead th')].map(e=>e.textContent)")
    assert len(headers)<15 and any("Líquido" in x for x in headers) and any("DD por operação" in x for x in headers)
    page.js("""document.querySelector('.ranking [aria-label="Ordenar Líquido"]').click()""")
    assert page.js("document.querySelector('.ranking th[aria-sort=ascending]')?.textContent.includes('Líquido')")
    total=page.js("document.querySelector('.scope-result strong').innerText")
    page.js("document.querySelector('.ranking [data-rank-id]').click()")
    page.click("Ver operações desta origem")
    page.text("Voltar ao recorte anterior")
    page.click("Voltar ao recorte anterior")
    wait_for("recorte restaurado",lambda:page.js("document.querySelector('.scope-result strong')?.innerText") == total)
    assert not page.errors
