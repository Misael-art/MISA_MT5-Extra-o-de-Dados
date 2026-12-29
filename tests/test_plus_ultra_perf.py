"""O contador persistente precisa explicar tanto o diário ativo como o arquivo."""
import pytest

from mt5_extracao.laboratory import ultra_reservations as r
from mt5_extracao.robots import ultra_market_portfolio as gen

WINDOW = dict(start_msc=1000, last_msc=600001)
LEDGER = "HDKPR2.abc_R_3.S|6.0e+00\nHDKPR2.abc_SEQ|3.0e+00\n"
EVENTS = [["2","1","6","10","300","a"*64], ["1","0","5","1","300","b"*64]]


def test_closed_groups_and_final_reservations_balance(tmp_path):
    (tmp_path/"portfolio.state").write_text(LEDGER)
    rows = dict(JOURNAL=[["6","500","4","100","2"]], ARCHIVE=EVENTS)
    failures = []
    def read():
        return r.profile(dict(journal_schema="bar_v1",window=WINDOW), rows, tmp_path,
                         dict(file="portfolio.state", matches=True),
                         lambda ok, code: failures.append(code))
    item = read()
    assert item["sequence"]==3 and item["retained"]==1 and item["archived"]==2 and item["loads"]==6
    for bad in ("1","-1","2.5"):
        rows["JOURNAL"][0][-1] = bad
        assert read() is None
    rows["JOURNAL"] = []
    assert read() is None
    assert failures == ["reservation_history"]*4


@pytest.mark.parametrize("field,value", [(0,"1"), (0,"3"), (1,"2"), (2,"4"), (3,"300"), (3,"0"),
                                          (4,"299"), (4,"601"), (5,"b"*64), (5,"")])
def test_archive_cannot_remove_unresolved_groups_or_current_bar(field,value):
    rows = [e.copy() for e in EVENTS]
    rows[0][field] = value
    with pytest.raises(ValueError):
        r.census(rows, LEDGER, WINDOW)


@pytest.mark.parametrize("text", ["", LEDGER+LEDGER, LEDGER.replace("3.0","1e200"), LEDGER.replace("6.0","4.0"), LEDGER.replace("3.0","4.0"),
                                  LEDGER.replace("3.0","3.1"), LEDGER.replace("3.0e+00","1e200")])
def test_archive_must_balance_sequence(text):
    with pytest.raises(ValueError):
        r.census(EVENTS, text, WINDOW)


def test_package_only_collects_settled_groups():
    code = gen._COMPACT_JOURNAL
    for key in ("MQL_TESTER","ACCOUNT_TRADE_MODE_DEMO","TransactionIdentity()","created>=(double)horizon",
                "HDK_RESERVATION_SETTLED","HDK_RESERVATION_REJECTED", "if(held)continue;",
                "ArchiveTerminal(actions[j],done[i],horizon)", "ArchiveTerminal(ReserveBase(done[i]),0,horizon)"):
        assert key in code
    assert "GlobalVariableSet(SequenceKey()" not in code


def test_projection_reuse_requires_file_identity_and_all_in_memory_values():
    code = gen._SNAPSHOT
    for key in ("TransactionIdentity()", "text!=ultra_journal_text", "seen!=count",
                "ultra_journal_identity!=g_hdk_portfolio_identity", "value!=ultra_journal_values[i]"):
        assert key in code
    source = """class CHDKPortfolioRiskGuard
   static bool LoadJournal()
      if(!ReadJournalFile(JournalFile(),text) || !DecodeJournal(text,names,values))return false;
      if(!TransactionIdentity() || !JournalProjectionValid())return false;
      g_hdk_portfolio_journal=text;"""
    load = gen._read_projection(source).split("static bool LoadJournal()")[1]
    assert load.index("ReadJournalFile(")<load.index("SameProjection(")<load.index("DecodeJournal(")
    assert load.index("JournalProjectionValid()")<load.index("RememberProjection(")


def test_projection_write_reuse_preserves_gate_and_invalidation():
    source = r'''      for(int i=0;i<64;i++)if(StringFind("0123456789abcdef",StringSubstr(value,i,1))<0)return false;
      for(int i=0;i<count;i++)
      {
         string value=JournalNumber(GlobalVariableGet(names[i]));if(value=="")return "";
         payload+=names[i]+"|"+value+"\n";
      }
      string checksum=Digest(payload);return checksum=="" ? "" : payload+"checksum="+checksum+"\n";
      bool ok=MeasuredPersistJournal();
      ulong t3=GetMicrosecondCount();
      FileFlush(handle);FileClose(handle);'''
    code=gen._write_projection(source)
    assert "if(exists && SameProjection(previous))return true;" in code
    assert 'if(!ok)ultra_journal_text="";' in code
    assert "RememberProjection(payload,names,numbers)" in code
    assert "JournalNumber(numbers[i])" in code and "Digest(payload)" in code
    assert "FileFlush(handle);FileClose(handle);" in code
    with pytest.raises(ValueError):
        gen._write_projection(source.replace("Digest(payload)","obsolete(payload)"))
