"""A interface não permite confundir estudo, carteira reproduzida e execução de um teste."""
import pytest

from mt5_extracao.experiments import forward
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import champion_portfolio as portfolio
from mt5_extracao.robots import store
from tests.test_mt5_plus_simulation_browser import chrome_plus
from tests.test_plus_forward_group_browser import _run, _await
from tests.test_plus_portfolio import _route, _trade


def _study(chrome_plus, monkeypatch):
    page, ctx = _run(chrome_plus)
    page.click("Ver livro")
    page.click("Compor Ultra")
    page.text("Selecione a grade em conjunto")
    page.text("Origem do livro")
    assert not page.js("document.querySelector('.run-book').innerText.includes('Congelar e medir')")
    records = store.load_run_summaries(ctx.db)
    keys = sorted(r["run_id"] for r in records)
    pid, = set(map(forward._scope, records))
    proposals = [_route(i) for i in range(2)]
    for row, key in zip(proposals, keys):
        row.update(origin=key)
    choices = [{**{k: row[k] for k in ("candidate","package","comparison")}, "run": row["origin"]} for row in proposals]
    signature = digest(choices)
    def options(db, key):
        assert key in keys
        return dict(items=[dict(row, robot="python:synthetic", label=f"Controle {n}", manual=f"Manual {n}",
                                 revision=1, ready=True) for n, row in enumerate(choices)],
                    signature=signature, max_owners=2, activation_authorized=False)
    monkeypatch.setattr(portfolio, "options", options)
    def compose(db, robots, request, *, guard, progress, collected=None):
        assert request["participants"] == choices and request["signature"] == signature
        assert request["run_id"] in keys and request["cap_pct"] == 1.
        scope = dict(protocol=pid, symbol="TEST", timeframe="H1", start_msc=0, end_msc=100, deposit_cents=1000000,
                     terms=dict(leverage=100,server="Tester-QA"), currency="USD")
        return portfolio.freeze(scope, proposals, [_trade(0),_trade(1)], request, check=guard.check)
    monkeypatch.setattr(portfolio, "compose", compose)
    page.click("Atualizar revisões")
    page.text("Manual 0")
    page.js("""document.querySelector('[aria-label="Incluir python:synthetic Controle 1"]').click()""")
    page.click("Congelar e medir contribuições")
    page.text("Escolha entre 2 e 2")
    page.js("""document.querySelector('[aria-label="Incluir python:synthetic Controle 1"]').click()""")
    page.click("Congelar e medir contribuições")
    _await(page, "Ultra de pesquisa")
    page.text("2 condições · 2 cálculos")
    return page, ctx, pid


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_book_access_signatures_and_download_in_demo_only(chrome_plus, monkeypatch):
    page, ctx, pid = _study(chrome_plus,monkeypatch)
    plan, = portfolio.recent(ctx.db, pid)
    key = plan["plan_sha256"]
    page.click("Reproduzir composição")
    _await(page,"Todas as origens e contribuições foram reproduzidas.")
    response = page.call("Runtime.evaluate", awaitPromise=True, returnByValue=True, expression="""(async()=>{
      const a=[...document.querySelectorAll('.run-book a[download]')].find(a=>a.textContent.includes('Baixar composição'));
      const r=await fetch(a.href,{cache:"no-store"});
      return r.ok && r.headers.get("Content-Disposition").startsWith("attachment") && await r.json();
    })()""")
    assert response["result"]["value"] == portfolio.read(ctx.db, key)
    page.click("Atualizar revisões")
    page.click("Abrir "+key[:12])
    page.text("Margem bruta estimada")
    assert not page.js("document.querySelector('.run-book').innerText.includes('foram reproduzidas')")
    page.js("""[...document.querySelectorAll('.run-book h4')].find(e=>e.innerText.startsWith('Ultra')).scrollIntoView()""")
    page.capture("carteira-contrafactual")


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_group_archive_paging_and_explicit_risk_boundary(chrome_plus, monkeypatch):
    page, ctx, pid = _study(chrome_plus,monkeypatch)
    routes = [_route(i) for i in range(70)]
    scope = dict(symbol="TEST", timeframe="H1", protocol=pid)
    items = [dict(robot="python:x",label=f"Instância {i}",run=r["origin"],ready=True,manual=f"Estudo {i}",
                  revision=1,candidate=r["candidate"],comparison=r["comparison"],package=r["package"])
             for i,r in enumerate(routes)]
    roster = digest(portfolio._roster(items))
    sig = digest("group")
    monkeypatch.setattr(portfolio,"options",lambda db,key:dict(items=items,signature=sig,max_owners=32,
                        roster=roster,activation_authorized=False))
    def compose(db, robots, request, *, guard, progress, collected=None):
        assert request["action"]=="ultra_catalogue" and request["roster"]==roster
        return portfolio._archive(scope,routes,request)
    monkeypatch.setattr(portfolio,"compose",compose)
    page.click("Atualizar revisões")
    page.text("Catálogo completo · 70 revisões")
    selector = '[aria-label="Incluir python:x Instância 0"]'
    page.js(f"document.querySelector('{selector}').click()")
    page.click("Próximas da carteira")
    page.text("Estudo 69")
    assert not page.js(f"!!document.querySelector('{selector}')")
    page.click("Anteriores da carteira")
    assert page.js(f"document.querySelector('{selector}').checked")
    page.click("Reunir todas as condições prontas")
    _await(page, "Baixar catálogo de condições")
    assert page.js("document.querySelector('.run-book').innerText.includes('70 condições em 70 definições')")
    assert not page.js("document.querySelector('.run-book').innerText.includes('Teste conjunto do Ultra')")
    page.click("Reconferir catálogo")
    _await(page, "índice do catálogo reconferidos.")
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_grouped_study_shows_owners_and_suppressed_conditions(chrome_plus,monkeypatch):
    from mt5_extracao.laboratory.ultra_group_study import Selection
    from tests.test_plus_ultra_groups import condition
    page, ctx, pid = _study(chrome_plus,monkeypatch)
    routes = [condition(0),condition(1,bb_k=1.8),_route(2)]
    scope = dict(protocol=pid,symbol="TEST",timeframe="H1",start_msc=0,end_msc=100,
                 deposit_cents=1000000,terms=dict(leverage=100),currency="USD")
    note = portfolio._archive(scope,routes,dict(action="ultra_catalogue"))
    cat = portfolio.save(ctx.db,note)

    def compose(db,robots,request,*,guard,progress,collected=None):
        assert request == dict(action="ultra_grouped",catalogue=cat,cap_pct=1.)
        selection = Selection(note,portfolio.MAGIC_BASE)
        for i in range(len(routes)):
            selection.add(i,[_trade(i,t=i+1,end=8)])
        return portfolio.freeze(scope,selection.routes,list(selection.rows.values()),request,
                                shared=selection.summary(),check=guard.check)

    monkeypatch.setattr(portfolio,"compose",compose)
    page.click("Atualizar revisões")
    page.click("Abrir "+cat[:12])
    page.click("Projetar o catálogo")
    page.text("Uma proposta por grupo e barra")
    page.click("Agrupar e medir a carteira")
    _await(page,"2 responsáveis pelo risco")
    page.text("2 condições · ")
    page.text("Baixar catálogo original")
    page.js("""[...document.querySelectorAll('.run-book h4')].find(e=>e.innerText.startsWith('Ultra')).scrollIntoView()""")
    page.capture("entradas-agrupadas")
    assert not page.errors
