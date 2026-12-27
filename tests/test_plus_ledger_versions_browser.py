"""A consulta preserva o livro e explica o limite sem oferecer promoção."""
import pytest

from mt5_extracao import robots
from mt5_extracao.robots import backtest
from tests.market_data import random_walk
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_ledger_versions import check_columns


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_book_recognizes_original_columns_for_reading_only(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    db.save_ohlcv_data("BBB", "15 minutos", random_walk(3000, seed=4, vol=0.6, freq="15min", spread=10))
    robot = next(r for r in robots.load_catalog(None, db) if r.key == "python:donchian")
    db.save_symbol_spec("BBB", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                    volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                    currency_profit="BRL"), source="synthetic_test")
    run = backtest.run_python(db, None, robot, "BBB", "M15")
    check_columns(db, run["run_id"])
    page.route("backtests")
    page.click("Livros de backtests locais e validações")
    page.click("Ver livro")
    wait_for("operações anteriores", lambda: page.js("!!document.querySelector('dialog.run-book[open] tbody tr')"))
    book = page.js("document.querySelector('dialog.run-book').innerText")
    assert "colunas originais" in book and "somente para consulta" in book
    assert "padrão de entrada, gradiente linear, stop móvel" in book
    assert "Preset de pesquisa e paridade" not in book and "Trajetória completa e vínculo" not in book
    page.click("Fechar livro")
