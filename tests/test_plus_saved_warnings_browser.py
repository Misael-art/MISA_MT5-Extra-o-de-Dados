"""A consulta visual conserva os números e as restrições do livro antigo."""
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_saved_warnings import MISSING, partial
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_saved_partial_records_have_no_inferred_side_or_zero_vetoes(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    db.save_ohlcv_data("QA", "5 minutos", _bars(800))
    partial(db, "QA")
    page.route("dados")
    page.text("Volume, robô e benchmark")
    if not page.js("document.body.innerText.includes('Retorno observado')"):
        page.click("Volume, robô e benchmark")
    page.text("Retorno observado")
    page.text(MISSING)
    cell = page.js("""[...document.querySelectorAll('td')].find(
        c => c.innerText.includes("contrato ausente") && c.innerText.includes("1,3%"))?.innerText""")
    assert cell and "🟢" not in cell
    page.route("backtests")
    page.click("Livros de backtests locais e validações")
    page.text(MISSING)
    page.click("Ver livro")
    wait_for("livro antigo", lambda: page.js("!!document.querySelector('dialog.run-book[open] tbody tr')"))
    book = page.js("document.querySelector('dialog.run-book').innerText")
    assert MISSING in book and "— vetos" in book and "0 vetos" not in book
    assert "Não registrado" in book and "Venda" in book and "NaT" not in book
    assert "Reprodução indisponível" in book
    page.click("Fechar livro")
