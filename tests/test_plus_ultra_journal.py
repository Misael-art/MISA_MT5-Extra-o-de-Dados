import pytest

from mt5_extracao.robots import ultra_journal as journal, ultra_market_portfolio as host


def test_confirmed_reservation_cannot_skip_changed_or_uncertain_state():
    code=journal.SAME_ENTRY
    for test in ("known_order==ticket", "known_position==order.position_id", "known_entered==entered",
                 "known_remaining==", "known_state==state", "state==HDK_RESERVATION_REFLECTED",
                 "TransactionIdentity()"):
        assert test in code
    assert "GlobalVariableSet" not in code
    with pytest.raises(ValueError):
        journal.optimize("contrato alterado",host._replace)


def test_line_cache_retains_strict_identity_and_order():
    code=journal.MERGE_KEYS
    for token in ("ultra_journal_text==g_hdk_portfolio_journal","ultra_journal_identity==g_hdk_portfolio_identity",
                  "GlobalVariableCheck", "added!=fresh","JournalSift","StringCompare(names[i],names[i+1])>=0",
                  "nk!=0 || fresh!=0"):
        assert token in code
    assert "FileDelete" not in code
