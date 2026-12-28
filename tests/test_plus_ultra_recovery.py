from contextlib import nullcontext
from types import SimpleNamespace
import pytest

from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.robots import ultra_attempts as attempts, ultra_market_runner as runner
from tests.test_mt5_plus_studies import env  # noqa: F401


def test_resume_only_reads_once_and_preserves_state_after_failure(tmp_path,env,monkeypatch):
    _,ctx = env()
    monkeypatch.setattr(runner.sessions,"session_root",lambda config:tmp_path/"profiles")
    monkeypatch.setattr(runner.mt5,"tester_lease",lambda check:nullcontext())
    monkeypatch.setattr(runner,"_launch",lambda *a:pytest.fail("Tentativa de relançamento"))
    guard = SimpleNamespace(check=lambda:None)
    plan = dict(purpose="diagnostic_only")
    preset = dict(policy=plan)
    db = ctx.db
    s = attempts.create(db,digest(plan))
    s = attempts.move(db,s,"ready",package=digest(preset))
    root = attempts.folder(db,ctx.config,s)
    root.mkdir(parents=True)
    data = root/"Ultra.json"
    data.write_text(encoded(preset),encoding="utf-8")
    s = attempts.move(db,s,"reserved",session="1"*32)
    s = attempts.move(db,s,"compiling")
    s = attempts.move(db,s,"testing")
    def resume(item):
        return runner.recover_diagnostic(ctx,[],item["attempt"],signature=digest(item),guard=guard)
    with pytest.raises(ValueError,match="ativa"):
        resume(s)
    first = attempts.interrupted(db,s)
    monkeypatch.setattr(runner,"_load",lambda *a:(root,{},{}))
    def read(context,state,*args):
        assert state["state"]=="collecting" and state["session"]==first["session"]
        raise OSError("Leitura interrompida")
    monkeypatch.setattr(runner,"diagnostic_readback",read)
    with pytest.raises(OSError):
        resume(first)
    last = attempts.read(db,s["attempt"])
    assert last["state"]=="interrupted"
    with pytest.raises(ValueError,match="alterada"):
        resume(first)
    data.write_bytes(b"other")
    with pytest.raises(ValueError):
        resume(last)
    data.write_text(encoded(preset),encoding="utf-8")
    monkeypatch.setattr(runner,"diagnostic_readback",
                        lambda context,state,*args:attempts.move(db,state,"insufficient"))
    assert resume(last)["state"]=="insufficient"
    with pytest.raises(ValueError,match="finalizada"):
        resume(last)
