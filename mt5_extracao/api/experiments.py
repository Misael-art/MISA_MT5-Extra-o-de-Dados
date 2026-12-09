"""Validar e comparar › Experimentos no MT5 Plus: journal canônico de ``mt5_extracao.experiments``.

Consulta igual ao "Registro de estudos" do Tk e a ``mt5x experiments status``; escrita pelos mesmos serviços de
``experiments create/request/evaluate/holdout_access``. O rascunho de protocolo congela uma janela por papel pelo
``laboratory freeze`` (``service.capture_selection``) e só devolve a definição: registrar é outro passo explícito.
O journal não aprova estatística, não qualifica reserva final e nada aqui executa o MT5 ou envia ordem.
"""
import threading
from dataclasses import asdict
from .studies import StudyError

ROLE_SHARE = (("train", 0.6), ("validation", 0.2), ("holdout", 0.2))
_EVALUATING = threading.Lock()          # uma avaliação por vez: é um backtest sobre o snapshot do papel


def _jsonable(value):
    # Mesmo conversor da saída --json da CLI: a paridade é comparada objeto a objeto.
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _refused(error: Exception, state: str = "recusado_pelo_journal") -> StudyError:
    return StudyError(state, str(error))


def protocols(db) -> dict:
    from mt5_extracao.experiments import store
    return _jsonable({"items": store.list_protocols(db)})


def status(db, protocol_id: str) -> dict:
    """``experiments status`` + recibos de padrões persistidos (as abas Pedidos, Padrões, Dados, Protocolo, Eventos)."""
    from mt5_extracao import sdk
    from mt5_extracao.experiments import store
    try:
        found = store.status(db, protocol_id)
    except (KeyError, LookupError, ValueError) as error:
        raise StudyError("protocolo_ausente", str(error), 404)
    return _jsonable({"status": found, "patterns": sdk.pattern_evaluations(db, protocol_id=protocol_id)})


def split_suggestion(db, symbol: str, timeframe: str) -> dict:
    """Janelas treino/validação/reserva 60/20/20 da série gravada (até o limite do ``laboratory freeze``). Só lê."""
    from mt5_extracao import timeframes
    from mt5_extracao.laboratory import service
    tf = timeframes.parse(timeframe) if isinstance(timeframe, str) else None
    if tf is None or not isinstance(symbol, str) or not symbol.strip():
        raise StudyError("parametro_invalido", "Escolha ativo e timeframe.")
    times = db.load_ohlcv(symbol, tf.label)["time"]
    if len(times) > service.MAX_BARS:
        times = times.iloc[-service.MAX_BARS:]
    if len(times) < 30:
        raise StudyError("sem_dados", f"{symbol} {tf.name}: {len(times)} barra(s); são precisas ao menos 30 para três papéis.", 404)
    times = times.reset_index(drop=True)
    roles, first = [], 0
    for index, (role, share) in enumerate(ROLE_SHARE):
        last = len(times) - 1 if index == len(ROLE_SHARE) - 1 else first + int(len(times) * share) - 1
        roles.append({"role": role, "evaluation_start": times.iloc[first].isoformat(), "end": times.iloc[last].isoformat()})
        first = last + 1
    return {"symbol": symbol, "timeframe": tf.name, "start": times.iloc[0].isoformat(), "bars": len(times), "roles": roles}


def protocol_draft(db, body) -> dict:
    """Congela um snapshot por papel (início comum, fim do papel) e devolve a definição pronta para revisar."""
    from mt5_extracao.experiments.schema import ROLES
    from mt5_extracao.laboratory import service
    from mt5_extracao.robots.budget import Limits
    body = body if isinstance(body, dict) else {}
    symbol, timeframe, start = body.get("symbol"), body.get("timeframe"), body.get("start") or None
    roles = body.get("roles")
    if not isinstance(roles, list) or not roles or any(not isinstance(r, dict) for r in roles):
        raise StudyError("parametro_invalido", "Declare ao menos um papel com evaluation_start e fim.")
    declared = {}
    for item in roles:
        role = item.get("role")
        if role not in ROLES or role in declared or not isinstance(item.get("end"), str) or not isinstance(item.get("evaluation_start"), str):
            raise StudyError("parametro_invalido", "Cada papel (train, validation, holdout) uma vez, com evaluation_start e fim ISO.")
        try:
            frozen = service.capture_selection(db, symbol=symbol, timeframes_selected=[timeframe], start=start, end=item["end"])
        except (TypeError, ValueError) as error:
            raise _refused(error, "congelamento_recusado")
        declared[role] = {"data_manifest_id": frozen[0].manifest_id, "evaluation_start": item["evaluation_start"]}
    name = body.get("name") if isinstance(body.get("name"), str) and body.get("name").strip() else f"{symbol}-{timeframe}"
    definition = {"schema_version": 1, "name": name, "revision": 1,
                  "criteria": {"id": "criterio-declarado", "version": 1},
                  "objective": {"id": "objetivo-declarado", "version": 1}, "grid": [], "seed": 42,
                  "budget": {"scope": "evaluation_request", "limits": asdict(Limits())},
                  "roles": {role: declared[role] for role in ROLES if role in declared}}
    return {"definition": definition,
            "note": "Snapshots congelados pelo laboratory freeze. Revise nome, critério e objetivo declarados antes de "
                    "registrar: a revisão registrada fica imutável."}


def create(db, definition) -> dict:
    """``experiments create --file``."""
    from mt5_extracao.experiments import service
    if not isinstance(definition, dict):
        raise StudyError("parametro_invalido", "Envie a definição do protocolo como objeto JSON.")
    try:
        return _jsonable(service.create(db, definition))
    except (KeyError, TypeError, ValueError) as error:
        raise _refused(error)


def composition(strategy: str, symbol: str, timeframe: str, risk_fraction: float) -> dict:
    """Composição BASE da estratégia registrada (``base_composition``), como o arquivo de ``experiments request``."""
    from mt5_extracao.composition import base_composition
    try:
        return base_composition(strategy, symbol=symbol, timeframe=timeframe, risk_fraction=risk_fraction).to_dict()
    except (KeyError, TypeError, ValueError) as error:
        raise _refused(error, "composicao_recusada")


def request(config, db, protocol_id: str, body) -> dict:
    """``experiments request``: composição inválida vira pedido ``rejected`` no journal, como na CLI."""
    from mt5_extracao.experiments import service
    body = body if isinstance(body, dict) else {}
    if not isinstance(body.get("composition"), dict):
        raise StudyError("parametro_invalido", "Envie a composição como objeto JSON.")
    try:
        return _jsonable(service.request(
            db, protocol_id, body.get("key"), body["composition"], role=body.get("role", "train"),
            origin=body.get("origin", "manual"), purpose=body.get("purpose", "evaluation"),
            use_cache=body.get("use_cache", True), discard_reason=body.get("discard_reason", "") or "",
            config=config, executor=body.get("executor", "base_v1")))
    except (KeyError, TypeError, ValueError) as error:
        raise _refused(error)


def evaluate(config, db, request_id: str) -> dict:
    """``experiments evaluate``: uma por vez; o journal registra o acesso antes do cálculo."""
    from mt5_extracao.experiments import service
    if not _EVALUATING.acquire(blocking=False):
        raise StudyError("avaliacao_em_andamento", "Já há uma avaliação em andamento; aguarde o resultado.", 409)
    try:
        return _jsonable(service.evaluate(db, request_id, config=config))
    except (KeyError, LookupError, ValueError) as error:
        raise _refused(error)
    finally:
        _EVALUATING.release()


def holdout_access(db, protocol_id: str, body) -> dict:
    """``experiments holdout_access``: registra o acesso antes de consumir o resultado reservado."""
    from mt5_extracao.experiments import service
    body = body if isinstance(body, dict) else {}
    try:
        return _jsonable(service.holdout_access(db, protocol_id, body.get("key"), role=body.get("role", "holdout"),
                                                purpose=body.get("purpose", "evaluation")))
    except (KeyError, TypeError, ValueError) as error:
        raise _refused(error)

