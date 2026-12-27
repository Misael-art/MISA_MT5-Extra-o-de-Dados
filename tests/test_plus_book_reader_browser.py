"""Paginar na tela usa a mesma revisão, mas detecta alteração da fonte."""
import pytest
from sqlalchemy import text

from mt5_extracao.analytics import datasets
from mt5_extracao.api import run_book
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_book_reader import seed_run


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_verified_page_navigation(chrome_plus, monkeypatch):
    page, ctx = chrome_plus
    monkeypatch.setattr(run_book, "PAGE", 1)
    run = seed_run(ctx.db)
    original = datasets._validated
    calls = []
    def counted(bundle):
        calls.append(bundle["manifest_id"])
        return original(bundle)
    monkeypatch.setattr(datasets, "_validated", counted)
    page.route("backtests")
    page.click("Livros de backtests locais e validações")
    page.click("Ver livro")
    row = "document.querySelector('dialog.run-book[open] > div[aria-live] tbody tr')?.innerText"
    wait_for("primeira operação", lambda: page.js("!!" + row))
    first = page.js(row)
    assert calls == [run["metrics"]["data_manifest_id"]]
    page.js("[...document.querySelectorAll('dialog.run-book button')].find(b => b.innerText === 'Próximas').click()")
    wait_for("operação seguinte", lambda: page.js(row) and page.js(row) != first)
    assert len(calls) == 1
    block = datasets._bundle(ctx.db, calls[0])["manifest"]["frames"]["bars"][0]
    with ctx.db.engine.begin() as conn:
        conn.execute(text("UPDATE _dataset_blocks SET payload_json=payload_json||' ' WHERE block_id=:b"), {"b": block})
    page.js("[...document.querySelectorAll('dialog.run-book button')].find(b => b.innerText === 'Anteriores').click()")
    page.text("O livro ou a origem mudou")
    assert not page.js(row)
    assert "Preset de pesquisa" not in page.js("document.querySelector('dialog.run-book').innerText")
    page.click("Conferir livro novamente")
    wait_for("fonte atualizada", lambda: page.js("document.querySelector('dialog.run-book')?.innerText.includes('Trajetória completa e vínculo')"))
    assert page.js(row) == first
    page.click("Fechar livro")
