"""Estados do Tester no livro. Não cria processos MT5, conta ou tráfego externo."""
import pytest

from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.laboratory import champion_portfolio as portfolio
from mt5_extracao.robots import sessions, ultra_attempts as attempts, ultra_market_runner as runner
from tests.test_mt5_plus_simulation_browser import chrome_plus
from tests.test_plus_portfolio_browser import _study


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_demo_tester_requires_exact_consent_and_never_restarts_itself(chrome_plus, monkeypatch, tmp_path):
    page, ctx, pid = _study(chrome_plus,monkeypatch)
    db = ctx.db
    plan, = portfolio.recent(db, pid)
    key = plan["plan_sha256"]
    monkeypatch.setattr(sessions, "session_root", lambda config: tmp_path/"sessions")
    monkeypatch.setattr(runner.mt5, "run_tester", lambda *a,**kw: pytest.fail("O fluxo de QA não deve lançar o Tester"))
    page.click("Teste conjunto do Ultra")
    page.text("A base de ticks precisa do mesmo servidor")
    assert not page.js("document.querySelector('.run-book').innerText.includes('Executar carteira')")
    assert not attempts.recent(db, key)
    item = attempts.create(db,key)
    root = attempts.folder(db,ctx.config,item)
    root.mkdir(parents=True)
    body = dict(synthetic=True, plan=key)
    attempts.write(root/"Ultra.json", encoded(body).encode())
    ready = attempts.move(db,item,"ready",manifest=key,package=digest(body))
    page.click("Atualizar tentativas")
    page.text("Aguardando confirmação")
    page.click("Executar carteira no Tester")
    page.text("Confirme este passe exclusivo no Tester DEMO.")
    assert attempts.read(db,ready["attempt"]) == ready
    matches = page.call("Runtime.evaluate", awaitPromise=True, returnByValue=True, expression="""(async()=>{
        const a=[...document.querySelectorAll('.run-book a[download]')].find(a=>a.innerText.includes('para o Expert'));
        const r=await fetch(a.href);
        return r.ok && r.headers.get("Content-Disposition").startsWith("attachment") && await r.json();
    })()""")
    assert matches["result"]["value"] == body
    sent = []
    def mock_evaluation(context,robots,request,**kwargs):
        assert request == dict(action="ultra_tester", attempt=item["attempt"], signature=digest(ready), acknowledge=True)
        sent.append(request)
        rec = attempts.move(db,ready,"reserved",session="a"*32)
        running = attempts.move(db,attempts.move(db,rec,"compiling"),"testing")
        return attempts.summary(attempts.interrupted(db,running))
    monkeypatch.setattr(runner, "evaluate", mock_evaluation)
    page.click("Confirmo um passe exclusivo")
    page.click("Executar carteira no Tester")
    page.text("Conferir arquivos sem repetir passe")
    page.click("Atualizar tentativas")
    page.text("Interrompido")
    assert len(sent) == 1 and not page.js("document.querySelector('.run-book').innerText.includes('Executar carteira')")
    page.js("""[...document.querySelectorAll('.run-book h4')].find(e=>e.innerText.startsWith('Interrompido')).scrollIntoView()""")
    page.capture("tester-interrompido")
