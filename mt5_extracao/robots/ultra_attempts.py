"""Tentativa do Ultra. Uma autorização consome uma fita, mesmo após interrupção do processo."""
import json
from pathlib import Path
import re
from uuid import uuid4

from sqlalchemy import inspect,text

from ..experiments import store
from ..experiments.schema import encoded,digest
from ..resources.files import session_owner_key
from .. import process_owner
from . import sessions

_TABLE = "_plus_ultra_attempts"
_DDL = """CREATE TABLE IF NOT EXISTS _plus_ultra_attempts(
 attempt TEXT PRIMARY KEY, plan_sha256 TEXT NOT NULL, session_id TEXT UNIQUE, created TEXT NOT NULL,
 payload TEXT NOT NULL, signature TEXT NOT NULL)"""
_FINAL = ("verified", "diverged", "insufficient", "failed")
_NEXT = dict(preparing={"ready","failed"},ready={"reserved"},reserved={"compiling","failed"},
             compiling={"testing","failed"},testing={"collecting","interrupted"},
             interrupted={"collecting"},collecting={"interrupted","verified","diverged","insufficient"})


def require(value, message="Tentativa de carteira ausente, alterada ou em outra etapa. Atualize o livro."):
    if not value:
        raise ValueError(message)


def _decode(row):
    require(row is not None)
    item=json.loads(row["payload"])
    require(digest(item)==row["signature"] and row["attempt"]==item["attempt"]
            and row["session_id"]==item["session"] and row["plan_sha256"]==item["plan"]
            and row["created"]==item["created"] and re.fullmatch("[0-9a-f]{32}",item["attempt"])
            and (item["session"] is None or re.fullmatch("[0-9a-f]{32}",item["session"])))
    return item


def read(db, key):
    require(inspect(db.engine).has_table(_TABLE))
    with db.engine.connect() as conn:
        row=conn.execute(text("SELECT * FROM _plus_ultra_attempts WHERE attempt=:key"),dict(key=key)).mappings().first()
    return _decode(row)


def _save(conn, item, previous):
    params=dict(a=item["attempt"],p=item["plan"],s=item["session"],at=item["created"],
                data=encoded(item),h=digest(item),before=previous)
    if previous is None:
        conn.execute(text("INSERT INTO _plus_ultra_attempts(attempt,plan_sha256,session_id,created,payload,signature) "
                          "VALUES (:a,:p,:s,:at,:data,:h)"),params)
    else:
        result=conn.execute(text("UPDATE _plus_ultra_attempts SET session_id=:s,payload=:data,signature=:h "
                                 "WHERE attempt=:a AND signature=:before"),params)
        require(result.rowcount==1)
    return item


def create(db, plan):
    store_id=session_owner_key(db)
    require(store_id and re.fullmatch(r"[a-f0-9]{64}",plan),"É preciso usar uma base identificada para o ensaio.")
    state=dict(version=1,attempt=uuid4().hex,plan=plan,created=store.now(),session=None,
               state="preparing",store=store_id,owner=process_owner.current(),events=[],result=None)
    with store.transaction(db) as conn:
        conn.execute(text(_DDL))
        return _save(conn,state,None)


def move(db, item, state, **details):
    require(state in _NEXT.get(item["state"],set()))
    require(item["store"]==session_owner_key(db),"O arquivo da tentativa pertence a outra base.")
    if item["state"]=="ready":
        require(re.fullmatch("[0-9a-f]{32}",details["session"]))
    else:
        require("session" not in details)
    event=dict(previous=digest(item),status=state,at=store.now())
    updated=dict(item,events=[*item["events"],event],owner=process_owner.current(),state=state,**details)
    with store.transaction(db) as conn:
        return _save(conn,updated,event["previous"])


def interrupted(db, item):
    if item["state"] not in _FINAL and item["state"] not in ("ready","interrupted"):
        status="interrupted" if item["state"] in ("testing","collecting") else "failed"
        return move(db,item,status)
    return item


def folder(db, config, item):
    key=session_owner_key(db)
    require(key and key==item["store"] and re.fullmatch("[0-9a-f]{32}",item["attempt"]))
    parent=sessions.session_root(config).parent
    base=parent/"mt5x_ultra"/key
    path=base/item["attempt"]
    require(not any(x.is_symlink() for x in (base.parent,base,path)))
    return path


def summary(item):
    minimal={k:item.get(k) for k in ("plan","attempt","created","state","result","manifest","rows","bytes","package")}
    minimal.update(signature=digest(item),activation_authorized=False,economic_approval=False,
                   can_recover=item["state"]=="interrupted" or
                   (item["state"] in ("testing","collecting") and not process_owner.is_alive(item["owner"])))
    if item["state"] in ("preparing","reserved","compiling") and not process_owner.is_alive(item["owner"]):
        minimal.update(state="abandoned")
    return minimal


def recent(db, plan):
    if not inspect(db.engine).has_table(_TABLE):
        return []
    with db.engine.connect() as conn:
        return [summary(_decode(row)) for row in conn.execute(text(
            "SELECT * FROM _plus_ultra_attempts WHERE plan_sha256=:plan ORDER BY created DESC,attempt LIMIT 12"),
            dict(plan=plan)).mappings()]


def write(path, payload):
    with Path(path).open("xb") as f:
        f.write(payload)


def evidence(db,config,item):
    require(item["state"] in ("verified","diverged","insufficient"))
    path=folder(db,config,item)/("receipt-"+item["receipt"]+".json")
    require(path.is_file() and not path.is_symlink(),"O recibo original não está disponível.")
    receipt=json.loads(path.read_text(encoding="utf-8"))
    require(digest(receipt)==item["receipt"] and receipt["attempt"]==item["attempt"]
            and receipt["manifest_hash"]==item["manifest"] and receipt["preset"]["policy"]["plan_sha256"]==item["plan"])
    return receipt


def for_plan(db, plan):
    """Histórico completo para detectar repetições, inclusive fora da página de recentes."""
    if not inspect(db.engine).has_table(_TABLE):
        return []
    with db.engine.connect() as conn:
        rows = conn.execute(text("SELECT * FROM _plus_ultra_attempts WHERE plan_sha256=:plan "
                                 "ORDER BY created DESC,attempt"), dict(plan=plan))
        return [_decode(row) for row in rows.mappings()]
