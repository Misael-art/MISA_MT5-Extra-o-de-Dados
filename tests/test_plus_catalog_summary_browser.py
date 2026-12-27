"""Estudo registrado sem promoção para preset."""
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_catalog_summary import populate


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_protocol_detail_keeps_identity_without_preset(chrome_plus):
    page, ctx = chrome_plus
    populate(ctx.db)
    page.route("robos")
    wait_for("catálogo", lambda: page.js("!!document.querySelector('[data-robot-key=\"python:ema_atr\"]')"))
    page.js("document.querySelector('[data-robot-key=\"python:ema_atr\"]').click()")
    page.text("Estudo cronológico · protocolo protocol-04")
    page.text("Backtests gravados (20 mais recentes de 23)")
    assert not page.js("document.body.innerText.includes('Comparar lote desta revisão')")
    page.click("Backtests gravados (20 mais recentes de 23)")
    wait_for("lista de ensaios", lambda: page.js(
        "[...document.querySelectorAll('details[open] button')].filter(b=>b.textContent==='Ver').length") == 20)
