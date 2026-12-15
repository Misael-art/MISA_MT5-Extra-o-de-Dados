"""Conferência das identidades e da decisão financeira no navegador, sem conta real."""
import csv
import json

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
    first = 2**53 + 1
    fake.order_result = tuple(SimpleNamespace(ticket=first + i, time_done=1719400000 + i // 2,
                                              type=0, state=4, symbol="QA", magic=7,
                                              volume_initial=1.125, volume_current=0, price_open=1.12345)
                              for i in range(260))
    page.click("Sincronizar histórico da conta")
    page.text("Mostrando 250 de 260")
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
