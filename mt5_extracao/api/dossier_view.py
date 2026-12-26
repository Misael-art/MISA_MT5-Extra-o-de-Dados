"""Dossiê no MT5 Plus (§11.8, plano DASH): a fotografia do Dashboard Contínuo de um ativo ou robô, em leitura.

É ``mt5x dashboard --symbol --tf --as-of [--from] [--to] [--version]`` (modo ativo, ``dashboard.generator.generate``)
e ``mt5x dashboard --robot --as-of [--run]`` (modo robô, ``generate_robot``), com o mesmo documento HTML
autossuficiente de ``--html`` (``dashboard.document.render``). A fotografia gerada fica na memória desta sessão
da API (as últimas ``MAX_SNAPSHOTS``). A abertura pelo Plus acrescenta controles de apresentação sobre a
mesma fotografia. O download usa o documento portátil canônico. O documento é servido com a CSP dele (sem rede, só o script embutido com hash), como no servidor do Dashboard.
Nada aqui coleta dados, roda backtest ou envia ordem.
"""
import threading
from collections import OrderedDict

from .studies import StudyError

MAX_SNAPSHOTS = 12
_LOCK = threading.Lock()
_SNAPSHOTS: "OrderedDict[str, dict]" = OrderedDict()


def options(config, db) -> dict:
    """Séries da base e robôs do catálogo para montar o formulário."""
    from mt5_extracao import timeframes
    from mt5_extracao.robots import catalog
    names = {tf.label: tf.name for tf in timeframes.Timeframe}
    inventory = db.data_inventory()
    series = [{"symbol": s["symbol"], "timeframe": names.get(s["timeframe"], s["timeframe"])} for s in inventory]
    coverage = [{**series[i], "rows": int(s["rows"] or 0), "start": s.get("start"), "end": s.get("end")}
                for i, s in enumerate(inventory)]
    robots = [{"key": r.key, "name": r.name, "kind": r.kind} for r in catalog.load_catalog(config, db)]
    return {"series": series, "robots": robots, "coverage": coverage, "time_basis": getattr(db, "time_basis", "broker")}


def robot_runs(db, robot_key, as_of):
    """Somente escolhas já persistidas e elegíveis pela mesma regra do gerador."""
    from .studies import StudyError
    from mt5_extracao.dashboard.generator import _stamp, MAX_ROBOT_RUNS
    from mt5_extracao.dashboard.sections import _within_cut
    from mt5_extracao.robots import store
    try:
        cut = _stamp(as_of, "as_of")
        eligible, offset = [], 0
        while True:
            page = store.run_index(db, limit=100, offset=offset, robot_key=robot_key)
            eligible.extend(r for r in page if _within_cut(r.get("created_at"), cut))
            if len(page) < 100:
                break
            offset += 100
            if offset >= MAX_ROBOT_RUNS:
                raise ValueError("ROBOT_RUNS_LIMIT: limite de execuções do dossiê.")
        return {"runs": eligible}
    except ValueError as error:
        raise StudyError("recusado_pelo_dossie", str(error), 400)


def _text(body, key):
    value = body.get(key)
    if value in (None, ""):
        return None
    if not isinstance(value, str):
        raise StudyError("parametro_invalido", f"{key} deve ser texto.", 400)
    return value.strip() or None


def generate(db, body) -> dict:
    """Mesmas regras de ``dashboard/commands.run``: modo ativo (ativo, TF e corte) ou modo robô (robô e corte)."""
    from mt5_extracao.dashboard import generator
    body = body if isinstance(body, dict) else {}
    mode = body.get("mode")
    as_of = _text(body, "as_of")
    try:
        if mode == "robot":
            robot = _text(body, "robot")
            if not (robot and as_of):
                raise ValueError("Modo Robô: informe o robô e o corte (as_of), como mt5x dashboard --robot --as-of.")
            snapshot = generator.generate_robot(db, robot_key=robot, as_of=as_of, run_id=_text(body, "run_id"))
        elif mode == "asset":
            symbol, tf = _text(body, "symbol"), _text(body, "timeframe")
            if not all((symbol, tf, as_of)):
                raise ValueError("Informe o ativo, o TF e o corte (as_of) juntos, como mt5x dashboard --symbol --tf --as-of.")
            versions = body.get("versions") or {}
            snapshot = generator.generate(db, symbol=symbol, timeframe=tf, as_of=as_of, start=_text(body, "date_from"),
                                          end=_text(body, "date_to"), versions=versions)
        else:
            raise ValueError("Escolha o modo: ativo ou robô.")
    except ValueError as error:
        raise StudyError("recusado_pelo_dossie", str(error), 400)
    with _LOCK:
        _SNAPSHOTS[snapshot["snapshot_id"]] = snapshot
        _SNAPSHOTS.move_to_end(snapshot["snapshot_id"])
        while len(_SNAPSHOTS) > MAX_SNAPSHOTS:
            _SNAPSHOTS.popitem(last=False)
    return summary(snapshot)


def summary(snapshot) -> dict:
    """O que a tela mostra antes de abrir o documento: assunto, corte, capacidades, seções e erros."""
    facts = snapshot.get("facts", [])
    valid = [f["observation_time"] for f in facts if f.get("display_state") == "AVAILABLE" and f.get("observation_time")]
    return {"snapshot_id": snapshot["snapshot_id"], "subject": snapshot["subject"], "as_of_utc": snapshot["as_of_utc"],
            "generated_at_utc": snapshot["generated_at_utc"], "data_cutoff_utc": snapshot.get("data_cutoff_utc"),
            "selection": snapshot.get("selection", {}), "fact_count": len(facts),
            "latest_valid_observation_utc": max(valid, default=None),
            "errors": snapshot.get("errors", []),
            "capabilities": {k: {"state": v.get("state"), "reason": v.get("reason"), "reason_code": v.get("reason_code")}
                             for k, v in snapshot.get("capabilities", {}).items()},
            "sections": [{"id": s.get("id"), "kind": s.get("kind"), "title": s.get("title"), "state": s.get("display_state"),
                          "visible": s.get("default_visible"), "hidden_reason": s.get("hidden_reason_short")}
                         for s in snapshot.get("sections", [])]}


def document(snapshot_id: str, *, plus_layout=False):
    """(html, csp) da fotografia guardada, com controles de leitura opcionais do Plus."""
    from mt5_extracao.dashboard.document import render
    with _LOCK:
        snapshot = _SNAPSHOTS.get(snapshot_id)
    if snapshot is None:
        raise StudyError("fotografia_ausente", "Fotografia não encontrada nesta sessão; gere o dossiê de novo.", 404)
    try:
        html, csp = render(snapshot, plus_layout=plus_layout)
    except ValueError as error:
        raise StudyError("recusado_pelo_dossie", str(error), 409)
    return html, csp + "; frame-ancestors 'none'", snapshot


def filename(snapshot) -> str:
    import re
    subject = snapshot["subject"]
    name = subject.get("robot_key") or subject.get("symbol") or "dossie"
    parts = [name, subject.get("timeframe") or "", snapshot["as_of_utc"][:16]]
    return "dossie_" + re.sub(r"[^A-Za-z0-9._-]+", "_", "_".join(p for p in parts if p)).strip("_") + ".html"
