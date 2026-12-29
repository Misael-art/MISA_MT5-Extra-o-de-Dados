"""Revisões de pesquisa de um ensaio Python. Não altera Default, Manual ou seleção ativa."""
import json
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

from sqlalchemy import inspect, text

from mt5_extracao.composition import BaseAdapter, base_composition
from mt5_extracao.experiments import frozen, forward, store
from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.robots import catalog
from mt5_extracao.strategies import verdicts
from .compiler import PresetIdentity, TestContext, compile_package, load_package

_DDL = """CREATE TABLE IF NOT EXISTS _preset_candidates (
 candidate_id TEXT NOT NULL, revision INTEGER NOT NULL, parent TEXT,
 fingerprint TEXT NOT NULL UNIQUE, run_id TEXT NOT NULL UNIQUE, subject TEXT NOT NULL,
 created_at TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(candidate_id,revision)
)"""


def _method(trial):
    record = trial.record
    if trial.adapter:
        return trial.adapter.composition.to_dict(), None
    if trial.source != trial.target:
        return None, "A fonte múltipla exige adaptador próprio com o mesmo lote e a mesma confirmação."
    try:
        comp = base_composition(trial.strategy.key, symbol=record["symbol"], timeframe=trial.target.name,
                                params=record["params"], risk_fraction=trial.settings.risk_per_trade,
                                compound=trial.settings.compound)
        if trial.strategy.key == "pullback":
            # A referência usa o legado sem ajuste modular. O contrato nativo deve representar
            # exatamente sua parcial. Só o comparador decide se o preenchimento e o BE coincidem.
            from mt5_extracao.composition.pullback_native import PARTIAL
            from mt5_extracao.strategies.base import ExitRules
            rules = trial.strategy.exit_rules()
            params = PARTIAL["params"]
            expected = ExitRules(target_r=trial.strategy.params["target_r"], partial_r=params["trigger_r"],
                                 partial_fraction=params["fraction"],
                                 breakeven_after_partial=params["breakeven_after_confirmation"])
            if rules != expected or comp.to_dict()["strategy"]["params"] != trial.strategy.params:
                raise ValueError("A parcial do Pullback não corresponde ao contrato do Expert.")
            return dict(comp.to_dict(), partial_exit_plan=PARTIAL), None
        adapter = BaseAdapter(comp)
        if (adapter.strategy().params != trial.strategy.params or
                adapter.rules() != trial.strategy.exit_rules() or
                adapter.backtest_config(trial.settings) != trial.settings):
            raise ValueError("A composição nativa difere da estratégia calculada.")
        return comp.to_dict(), None
    except ValueError as error:
        return None, str(error)


def _content(trial, revision, parent):
    rec = trial.record
    metrics = rec["metrics"]
    family = dict(robot=rec["robot_key"], symbol=rec["symbol"], timeframe=rec["timeframe"])
    candidate_id = "study-" + digest(family)[:32]
    composition, reason = _method(trial)
    from mt5_extracao.robots.tester_history import digest_python
    try:
        bars = digest_python(trial.snapshot)
    except ValueError as error:
        reason = str(error)
        bars = None
    return dict(schema="plus_candidate_v1", candidate_id=candidate_id, revision=revision, parent=parent,
                family=family, run_id=rec["run_id"], subject=trial.subject,
                manifest=rec["data_manifest_id"], source=trial.source.name, start=rec["data_start"],
                end=rec["data_end"], history=bars, trade_from=metrics["comparison_context"]["trade_from"],
                protocol=forward._scope(rec), identity=metrics["execution_identity"],
                parameters=rec["params"], method=metrics["method"], composition=composition,
                settings=asdict(trial.settings), currency=metrics["comparison_context"].get("currency"),
                receipt=metrics["execution_receipt"], cost_profile=digest(metrics["financial_evidence"]),
                parity_policy=dict(version=2, entry_seconds=0, exit_seconds=0, opening_basis="first_unique_tick_v1",
                                   exit_basis="causal_phase_v1", price=trial.snapshot.spec.tick/2,
                                   volume=1e-9, money=.005, event_clock="server", model="4"),
                mapping_error=reason, research_only=True, activation_authorized=False)


def _row(raw):
    data = json.loads(raw["payload"])
    if (digest(data) != raw["fingerprint"] or any(data[k] != raw[k] for k in (
            "candidate_id", "revision", "parent", "run_id", "subject"))):
        raise ValueError("A revisão foi alterada. Preserve as evidências e confira a origem.")
    return dict(fingerprint=raw["fingerprint"], candidate=data)


def get(db, *, run_id=None, fingerprint=None, conn=None):
    if not run_id and not fingerprint:
        raise ValueError("Escolha uma revisão ou uma execução.")
    if conn is None:
        if not inspect(db.engine).has_table("_preset_candidates"):
            return None
        with db.engine.connect() as connection:
            return get(db, run_id=run_id, fingerprint=fingerprint, conn=connection)
    column, value = ("run_id", run_id) if run_id else ("fingerprint", fingerprint)
    row = conn.execute(text(f"SELECT * FROM _preset_candidates WHERE {column}=:v"), dict(v=value)).mappings().first()
    if not row:
        return None
    result = _row(row)
    ident, revision, parent = row["candidate_id"], row["revision"], row["parent"]
    # A cadeia começa em 1 e cada elo aponta para o conteúdo da revisão imediatamente anterior.
    if revision < 1:
        raise ValueError("Número de revisão inválido.")
    if revision > 1:
        previous = conn.execute(text("SELECT * FROM _preset_candidates WHERE candidate_id=:i AND revision<:r "
                                "ORDER BY revision DESC"), dict(i=ident, r=revision)).mappings()
        for pred in previous:
            if pred["revision"] != revision-1 or _row(pred)["fingerprint"] != parent:
                raise ValueError("Histórico da revisão não confere.")
            revision, parent = pred["revision"], pred["parent"]
    if revision != 1 or parent is not None:
        raise ValueError("Histórico da revisão incompleto.")
    return result


def create(db, run_id, *, check=None, expected_subject=None, shared=None, keep=False):
    trial = frozen.load(db, run_id, expected_subject=expected_subject, shared=shared)
    result = trial.reproduce(db, check=check)
    doc = _save_reproduced(db, trial, check)
    return (doc, trial, result) if keep else doc


def _save_reproduced(db, trial, check):
    run_id = trial.record["run_id"]
    data = _content(trial, 1, None)
    if check:
        check()
    with store.transaction(db) as conn:
        conn.execute(text(_DDL))
        existing = get(db, run_id=run_id, conn=conn)
        if existing:
            item = existing["candidate"]
            if data != dict(item, revision=1, parent=None):
                raise ValueError("A execução difere do preset preservado.")
            return existing
        prior = conn.execute(text("SELECT revision,fingerprint FROM _preset_candidates WHERE candidate_id=:id "
                             "ORDER BY revision DESC LIMIT 1"), dict(id=data["candidate_id"])).first()
        if prior:
            get(db, fingerprint=prior[1], conn=conn)
            data.update(revision=prior[0]+1, parent=prior[1])
        conn.execute(text("INSERT INTO _preset_candidates(candidate_id,revision,parent,fingerprint,run_id,subject,"
                          "created_at,payload) VALUES (:id,:r,:p,:f,:k,:s,:t,:d)"),
                     dict(id=data["candidate_id"], r=data["revision"], p=data["parent"], f=digest(data),
                          k=run_id, s=trial.subject, t=datetime.now(timezone.utc).isoformat(), d=encoded(data)))
        return get(db, run_id=run_id, conn=conn)


def verify(db, doc, *, run_id, check=None, keep=False, shared=None):
    """Apenas um pacote reprodutível com o mesmo manifesto local. Nunca confie em flags do arquivo."""
    if (not isinstance(doc, dict) or set(doc) != {"candidate", "fingerprint"} or
            not isinstance(doc["candidate"], dict) or doc["candidate"].get("run_id") != run_id or
            digest(doc["candidate"]) != doc["fingerprint"]):
        raise ValueError("Pacote alterado ou de outra execução.")
    stored = get(db, run_id=run_id)
    if not stored or encoded(stored) != encoded(doc):
        raise ValueError("Pacote sem vínculo com a revisão local. Restaure o ensaio e o manifesto originais.")
    data = doc["candidate"]
    trial = frozen.load(db, run_id, expected_subject=data["subject"], shared=shared)
    if encoded(_content(trial, data["revision"], data["parent"])) != encoded(data):
        raise ValueError("Parâmetros, ambiente, regras ou custos incompatíveis com a revisão.")
    result = trial.reproduce(db, check=check)
    return (trial, result) if keep else trial


def reimport(db, doc, *, run_id, check=None):
    trial = verify(db, doc, run_id=run_id, check=check)
    result = dict(candidate=doc["fingerprint"], activation_authorized=False,
                  receipt=trial.record["metrics"]["execution_receipt"], verified=True)
    if check:
        check()
    return verdicts.get(db, verdicts.record(db, trial, "reimport", result))


def native(doc, robot):
    """Pacote de pesquisa nomeado. Não publica no catálogo Manual nem muda o preset ativo."""
    from . import STRATEGY_EXPERT
    data = doc["candidate"]
    strategy = data["family"]["robot"].removeprefix("python:")
    if STRATEGY_EXPERT.get(strategy) != robot.key or robot.kind != catalog.MQL5:
        raise ValueError("Não há correspondência entre este ensaio e o Expert selecionado.")
    if (data["composition"] or {}).get("bar_policy", {}).get("gradient"):
        raise ValueError("Uma cesta exige o UltraPreset. O Expert individual não recebe ordens dessa revisão.")
    if data["mapping_error"] or not data["composition"] or data["trade_from"]:
        raise ValueError(data["mapping_error"] or "Aquecimento externo sem adaptação equivalente no Tester.")
    start = datetime.fromisoformat(data["start"]).date()
    stop = datetime.fromisoformat(data["end"]).date() + timedelta(days=1)
    ctx = TestContext(start.isoformat(), stop.isoformat(), data["settings"]["initial_equity"],
                      model=data["parity_policy"]["model"])
    binding = digest([doc["fingerprint"], robot.key])
    identity = PresetIdentity("research-"+binding[:24], data["revision"], category="Manual",
                              label="Pesquisa "+binding[:12])
    package = compile_package(data["composition"], robot, identity, ctx, canonical_filename=True)
    return load_package(package.manifest, package.set_bytes, robot)


def options(robots, doc):
    from . import STRATEGY_EXPERT
    data = doc["candidate"]
    strategy = data["family"]["robot"].removeprefix("python:")
    key = STRATEGY_EXPERT.get(strategy)
    if data["mapping_error"]:
        return [], data["mapping_error"]
    if not key:
        return [], "Ainda não há Expert registrado para a mesma regra de entrada, confirmação e saída."
    matched = [r for r in robots if r.kind == catalog.MQL5 and r.key == key]
    if len(matched) != 1:
        return [], f"Confira a biblioteca. É preciso ter uma única versão local do Expert {key}."
    robot, = matched
    try:
        package = native(doc, robot)
    except ValueError as error:
        return [], str(error)
    return [dict(key=robot.key, name=robot.name, package=package.package_hash, execution=package.execution_hash,
                 tests=package.manifest["test_context"])], None



def reimport_receipt(db, doc):
    info = doc["candidate"]
    for row in verdicts.latest(db, run_id=info["run_id"], kind="reimport", limit=1):
        item = row["payload"]
        if (row["subject"] == info["subject"] and item.get("candidate") == doc["fingerprint"]
                and item.get("verified") is True and item.get("receipt") == info["receipt"]):
            return row["id"]


def materialize(config, package):
    from mt5_extracao.robots.sessions import session_root
    from .manual import publish_named
    # Ao lado das sessões, fora da árvore privada de qualquer execução ou terminal principal.
    base = session_root(config).parent / "mt5x_research"
    if base.is_symlink():
        raise ValueError("Diretório de revisão redirecionado. Preserve os arquivos e confira o ambiente.")
    return publish_named(package, base)["manifest_path"]
