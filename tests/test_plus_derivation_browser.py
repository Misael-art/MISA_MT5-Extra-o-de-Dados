"""Reparar a derivação abre a origem e o destino exatos, sem disparar alteração automática."""
import pytest
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_derivation import prepare, change, TF


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_stale_series_sends_exact_repair_to_data(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    prepare(db)
    change(db)
    old = db.load_ohlcv("SYN",TF.M5.label)
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    for label in ("Tendência EMA+ATR", "SYN", "M5", "Revisar lote"):
        page.click(label)
    page.text("preços, volumes ou spread diferentes da montagem")
    page.text("Conferir M1")
    page.js("""[...document.querySelectorAll('a')].find(a=>a.innerText==='Remontar de M1').scrollIntoView({block:'center'})""")
    page.capture("montagem-alterada")
    page.click("Remontar de M1")
    wait_for("preencher a montagem", lambda:page.js("""document.querySelector('[aria-label="Timeframe de origem"]')?.value==='M1' &&
      document.querySelector('[aria-label="Ativos do resample"]')?.value==='SYN' &&
      [...document.querySelectorAll('[aria-label="Timeframes a montar"] input:checked')].map(el=>el.value).join()==='M5'"""))
    assert db.load_ohlcv("SYN",TF.M5.label).equals(old)
    page.click("Montar")
    wait_for("montagem salva", lambda:db.load_ohlcv("SYN",TF.M5.label).iloc[0].tick_volume == old.iloc[0].tick_volume+1)
    assert not page.errors

@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_make_missing_series_only_after_review_and_consent(chrome_plus):
    from tests.test_mt5_plus_studies import _bars
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("SYN",TF.M1.label, _bars(3000, "min"))
    db.save_symbol_spec("SYN", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    for label in ("Tendência EMA+ATR", "SYN"):
        page.click(label)
    # Os dois chips M30 e M3 começam pelo mesmo prefixo.
    for tf in ("M3", "M5"):
        selector = f'document.querySelector(\'[aria-label="TF {tf}"]\')'
        if not page.js(f"{selector}.getClientRects().length"):
            page.click("Outros períodos por montagem local")
        assert page.js(f"({selector}.click(), {selector}.checked)")
    page.text("As datas incluem as origens")
    assert page.js("""document.querySelector('[aria-label="Data inicial do lote"]').value""") == "2025-01-06"
    page.click("Revisar lote")
    page.text("0 de 2 na fila")
    page.click("Montar séries ausentes da base local · 2")
    page.text("SYN M1 → M3")
    assert "SYN M1 → M30" not in page.js("document.querySelector('.derive-missing').innerText")
    page.text("SYN M1 → M5")
    assert page.js("document.querySelector('.derive-missing button').disabled")
    assert not db.find_table_for_symbol("SYN",TF.M3.label)
    assert not db.find_table_for_symbol("SYN",TF.M5.label)
    page.click("Autorizo criar as séries")
    page.click("SYN M1 → M3")
    assert page.js("document.querySelector('.derive-missing button').disabled")
    page.click("SYN M1 → M3")
    page.click("Autorizo criar as séries")
    page.js("document.querySelector('.derive-missing').scrollIntoView({block:'center'})")
    page.capture("montar-ausentes")
    page.click("Montar selecionadas e revisar (2)")
    page.text("2 de 2 séries criadas")
    page.text("2 de 2 na fila")
    assert page.js("""document.querySelector('[aria-label="Data inicial do lote"]').value""") == "2025-01-06"
    assert page.js("""[...document.querySelectorAll('button')].some(b=>b.innerText==='Confirmar execução'&&!b.disabled)""")
    assert len(db.load_ohlcv("SYN",TF.M3.label)) == 1000
    assert len(db.load_ohlcv("SYN",TF.M5.label)) == 600
    assert not page.errors
