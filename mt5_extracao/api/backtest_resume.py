"""Retomada dos planos Python do Plus pelo orçamento e pelos checkpoints existentes."""
import json
import logging
from threading import Lock

from sqlalchemy import inspect, text

from mt5_extracao import process_owner
from mt5_extracao.robots import budget, catalog

log = logging.getLogger(__name__)
_TABLE = "_plus_backtest_recovery"
_SCHEMA = """CREATE TABLE IF NOT EXISTS _plus_backtest_recovery (
    batch_id TEXT PRIMARY KEY, signature TEXT NOT NULL, kind TEXT NOT NULL,
    request_json TEXT NOT NULL, controls_json TEXT NOT NULL, owner_json TEXT NOT NULL)"""


class Resume:
    """A fila de recuperação não possui o plano. Só o executor pode reclamar seu checkpoint."""

    def __init__(self, db, kind, body, controls=None):
        self.db, self.kind, self.body = db, kind, body
        self.controls = controls
        self.batch = None

    def register(self, guard, rows):
        if not getattr(guard, "_claimed", False):
            return
        plan = guard._plan
        if not plan["jobs"] or any(e["kind"] != catalog.PYTHON for e in plan["jobs"]):
            return
        if self.controls:
            for key, row in rows.items():
                mode = self.controls.get(budget.job_key(*key))
                row.paused |= mode == "pause"
                row.stopping |= mode == "stop"
        params = dict(b=guard.batch_id, s=plan["signature"], k=self.kind, r=json.dumps(self.body),
                      c=self._encode(rows), owner=guard._owner_json)
        with self.db.engine.begin() as conn:
            conn.execute(text(_SCHEMA))
            conn.execute(text("INSERT INTO _plus_backtest_recovery "
                              "(batch_id,signature,kind,request_json,controls_json,owner_json) "
                              "VALUES (:b,:s,:k,:r,:c,:owner) ON CONFLICT (batch_id) DO UPDATE SET "
                              "controls_json=:c,owner_json=:owner,kind=:k,request_json=:r,signature=:s"), params)
        self.batch, self.owner = guard.batch_id, guard._owner_json

    @staticmethod
    def _encode(rows):
        return json.dumps({budget.job_key(*k): "stop" if r.stopping else "pause"
                           for k, r in rows.items() if r.stopping or r.paused})

    def update(self, rows):
        if self.batch:
            with self.db.engine.begin() as conn:
                changed = conn.execute(text("UPDATE _plus_backtest_recovery SET controls_json=:c "
                                            "WHERE batch_id=:b AND owner_json=:o"),
                                       dict(c=self._encode(rows), b=self.batch, o=self.owner))
                if changed.rowcount != 1:
                    raise ValueError("O executor mudou. Reabra o monitor.")

    def close(self):
        if self.batch:
            try:
                with self.db.engine.begin() as conn:
                    conn.execute(text("DELETE FROM _plus_backtest_recovery WHERE batch_id=:b AND owner_json=:o"),
                                 dict(b=self.batch, o=self.owner))
            except Exception:
                log.exception("Falha ao finalizar o registro de retomada. Confira o checkpoint.")


class Recovery:
    def __init__(self):
        self.lock = Lock()
        self.started = set()

    def recover(self, ctx, handlers):
        with self.lock:
            db = ctx.db
            if db is None or not inspect(db.engine).has_table(_TABLE):
                return {"resumed": 0, "blocked": 0}
            with db.engine.connect() as conn:
                saved = conn.execute(text("SELECT * FROM _plus_backtest_recovery ORDER BY batch_id")).mappings().all()
            resumed = blocked = 0
            for item in saved:
                bid, kind = item["batch_id"], item["kind"]
                if bid in self.started or kind not in handlers:
                    continue
                record = budget.checkpoint(db, bid)
                if not record or record["status"] != "running":
                    continue
                if (record["owner"] != json.loads(item["owner_json"]) or process_owner.is_alive(record["owner"])
                        or record["plan"]["signature"] != item["signature"]
                        or any(e["kind"] != catalog.PYTHON for e in record["plan"]["jobs"])):
                    continue
                try:
                    modes = json.loads(item["controls_json"])
                    if not isinstance(modes, dict) or any(value not in ("pause", "stop") for value in modes.values()):
                        raise ValueError("Estado de recuperação incompatível.")
                    body = json.loads(item["request_json"])
                    if kind == "campaign" and body["batch_id"] != bid:
                        raise ValueError("Campanha incompatível.")
                    handlers[kind](body, bid, modes)
                except Exception:
                    log.exception("Retomada do plano indisponível. Confira a revisão e os recursos.")
                    blocked += 1
                else:
                    self.started.add(bid)
                    resumed += 1
            return {"resumed": resumed, "blocked": blocked}
