"""Validar e comparar › Padrões T13.4 no MT5 Plus: campanhas de pesquisa de padrões no journal canônico.

Mesmos serviços de ``mt5x laboratory pattern-sources/-qualify/-freeze/-evaluations/-evaluation`` e
``mt5x experiments pattern-create/-request/-evaluate/-status`` (via ``sdk``): qualificar e congelar o recorte,
registrar a campanha (roster, janelas globais, orçamento e critérios imutáveis), reservar tentativas tipadas no
orçamento, avaliar contra o snapshot congelado e consultar os recibos persistidos. Pesquisa exploratória: nenhum
recibo é aprovação estatística, econômica ou reserva final qualificada; nada aqui executa o MT5 ou envia ordem.
"""
import threading

from .studies import StudyError

FAMILIES = ("reversal", "continuation_time", "gap", "breakout_failure")
ROLE_SHARE = (("train", 0.6), ("validation", 0.2), ("holdout", 0.2))
_EVALUATING = threading.Lock()          # avaliação percorre o snapshot e persiste sinais/labels: uma por vez


def _jsonable(value):
    # Mesmo conversor da saída --json da CLI: a paridade é comparada objeto a objeto.
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _call(state, function, *args, **kwargs):
    try:
        return _jsonable(function(*args, **kwargs))
    except (KeyError, TypeError, ValueError) as error:
        raise StudyError(state, str(error).strip("'\""))


def sources(db) -> dict:
    """``laboratory pattern-sources``."""
    from mt5_extracao import sdk
    return _call("fontes_indisponiveis", sdk.pattern_sources, db)


def qualify(db, symbol: str, timeframe: str, family: str, start=None, end=None) -> dict:
    """``laboratory pattern-qualify``: elegibilidade do recorte, sem escrita."""
    from mt5_extracao import sdk
    return _call("recorte_recusado", sdk.qualify_pattern_source, db, symbol=symbol, timeframe=timeframe,
                 family=family, start=start or None, end=end or None)


def freeze(db, body) -> dict:
    """``laboratory pattern-freeze``: congela o recorte elegível no store de snapshots."""
    from mt5_extracao import sdk
    body = body if isinstance(body, dict) else {}
    return _call("congelamento_recusado", sdk.freeze_pattern_source, db, symbol=body.get("symbol"),
                 timeframe=body.get("timeframe"), family=body.get("family"),
                 start=body.get("start") or None, end=body.get("end") or None)


def campaign_template(db, manifest_ids) -> dict:
    """Rascunho de campanha com o roster dos snapshots e janelas 60/20/20 em UTC (só lê; registrar é outro passo)."""
    import pandas as pd
    from dataclasses import asdict
    from mt5_extracao import timeframes
    from mt5_extracao.analytics import datasets
    from mt5_extracao.robots.budget import Limits
    if not manifest_ids or len(manifest_ids) > 16:
        raise StudyError("parametro_invalido", "Monte a campanha com 1 a 16 recortes congelados.")
    roster, times = [], None
    for manifest_id in manifest_ids:
        try:
            snapshot = datasets.load(db, manifest_id)
        except (KeyError, ValueError) as error:
            raise StudyError("snapshot_ausente", str(error), 404)
        manifest = snapshot.manifest
        roster.append({"data_manifest_id": manifest_id, "source_namespace": manifest["source"]["namespace"],
                       "symbol": manifest["symbol"], "timeframe": manifest["timeframe"]})
        if times is None and not snapshot.bars.empty:
            offset = manifest["time"].get("broker_utc_offset_hours") or 0
            step = pd.Timedelta(minutes=timeframes.parse(manifest["timeframe"]).minutes or 1440)
            times = (pd.to_datetime(snapshot.bars.time, format="ISO8601").dt.tz_localize("UTC")
                     - pd.Timedelta(hours=offset)).reset_index(drop=True)
            times = (times, step)
    if times is None or len(times[0]) < 3:
        raise StudyError("sem_dados", "Snapshot sem barras suficientes para três janelas.")
    stamps, step = times
    cuts, first = [], 0
    for index, (role, share) in enumerate(ROLE_SHARE):
        last = len(stamps) if index == len(ROLE_SHARE) - 1 else first + max(1, int(len(stamps) * share))
        end = stamps.iloc[last - 1] + step if last == len(stamps) else stamps.iloc[last]
        cuts.append((role, stamps.iloc[first], end))
        first = last
    iso = lambda stamp: stamp.isoformat().replace("+00:00", "Z")
    return {"definition": {
        "schema_version": 2, "type": "pattern_campaign_v1", "name": "padroes-" + roster[0]["symbol"].lower(),
        "revision": 1, "roster": roster,
        "roles": {role: {"start_utc": iso(start), "end_utc": iso(end)} for role, start, end in cuts},
        "endpoints": [{"id": "terminal_return", "kind": "primary"}], "grid": [],
        "budget": {"scope": "campaign", "max_attempts": 8, "limits": asdict(Limits())},
        "criteria": {"alpha": 0.05, "confidence": 0.95, "minimum_effect": 0.0, "maximum_drawdown": 0.2},
        "seed": 42, "validation_plan": {}, "economic_plan": {}},
        "note": "Revise janelas, endpoints, orçamento e critérios declarados antes de registrar: a revisão registrada "
                "fica imutável e todas as tentativas contam no orçamento."}


def create(db, definition) -> dict:
    """``experiments pattern-create``."""
    from mt5_extracao import sdk
    if not isinstance(definition, dict):
        raise StudyError("parametro_invalido", "Envie a definição da campanha como objeto JSON.")
    return _call("campanha_recusada", sdk.create_pattern_campaign, db, definition)


def campaigns(db) -> dict:
    """Protocolos do journal que são campanhas de padrões (os demais aparecem em Experimentos)."""
    from mt5_extracao.experiments import store
    items = []
    for row in store.list_protocols(db):
        definition = store.protocol(db, row["protocol_id"])["definition"]
        if definition.get("type") == "pattern_campaign_v1":
            items.append({**row, "roster": definition["roster"], "max_attempts": definition["budget"]["max_attempts"]})
    return _jsonable({"items": items})


def status(db, protocol_id: str) -> dict:
    """``experiments pattern-status``."""
    from mt5_extracao import sdk
    try:
        return _jsonable(sdk.pattern_campaign_status(db, protocol_id))
    except ValueError as error:
        raise StudyError("campanha_ausente", str(error), 404)


def compile_definition(family: str, parameters: dict, *, symbol, timeframe, clock_version, calendar_version,
                       cost_model_id, horizon_bars) -> dict:
    """Definição tipada de uma família inicial (``pattern_families.compile_family``), como o arquivo de --definition."""
    from mt5_extracao.analytics.pattern_families import compile_family
    try:
        return compile_family(family, parameters, symbol=symbol, timeframe=timeframe, clock_version=clock_version,
                              calendar_version=calendar_version, cost_model_id=cost_model_id,
                              horizon_bars=horizon_bars).export()
    except (KeyError, TypeError, ValueError) as error:
        raise StudyError("definicao_recusada", str(error))


def request(db, protocol_id: str, body) -> dict:
    """``experiments pattern-request``: a tentativa nova conta no orçamento global da campanha."""
    from mt5_extracao import sdk
    body = body if isinstance(body, dict) else {}
    if not isinstance(body.get("definition"), dict):
        raise StudyError("parametro_invalido", "Envie a definição tipada como objeto JSON.")
    return _call("tentativa_recusada", sdk.register_pattern_attempt, db, protocol_id, body.get("key"),
                 body["definition"], role=body.get("role", "train"), origin=body.get("origin", "manual"),
                 purpose=body.get("purpose", "evaluation"), discard_reason=body.get("discard_reason", "") or "")


def evaluate(db, request_id: str, body) -> dict:
    """``experiments pattern-evaluate``: registra o acesso ao papel antes de abrir o snapshot."""
    from mt5_extracao import sdk
    body = body if isinstance(body, dict) else {}
    if not _EVALUATING.acquire(blocking=False):
        raise StudyError("avaliacao_em_andamento", "Já há uma avaliação de padrões em andamento; aguarde.", 409)
    try:
        return _call("avaliacao_recusada", sdk.evaluate_pattern_attempt, db, request_id, body.get("manifest"),
                     session_mode=body.get("session_mode", "observed"))
    finally:
        _EVALUATING.release()


def evaluations(db, *, protocol_id=None, symbol=None, timeframe=None, as_of=None) -> list:
    """``laboratory pattern-evaluations``: recibos persistidos, sem executar pesquisa."""
    from mt5_extracao import sdk
    return _call("consulta_recusada", sdk.pattern_evaluations, db, protocol_id=protocol_id or None,
                 symbol=symbol or None, timeframe=timeframe or None, as_of=as_of or None)


def evaluation(db, protocol_id, request_id, manifest_id, *, as_of=None, facts=False) -> dict:
    """``laboratory pattern-evaluation``: um recibo e, quando pedido, os fatos de sinal e desfecho."""
    from mt5_extracao import sdk
    return _call("recibo_ausente", sdk.pattern_evaluation, db, protocol_id, request_id, manifest_id,
                 as_of=as_of or None, include_facts=bool(facts))


def evaluations_html(db, **filters) -> str:
    """O HTML de ``pattern-evaluations --html`` (``pattern_report.render`` sobre o resultado do SDK)."""
    from mt5_extracao import sdk
    from mt5_extracao.laboratory.pattern_report import render
    try:
        return render(sdk.pattern_evaluations(db, **{k: v or None for k, v in filters.items()}))
    except (KeyError, TypeError, ValueError) as error:
        raise StudyError("consulta_recusada", str(error))


def evaluation_html(db, protocol_id, request_id, manifest_id, *, as_of=None, facts=False) -> str:
    """O HTML de ``pattern-evaluation --html``."""
    from mt5_extracao import sdk
    from mt5_extracao.laboratory.pattern_report import render
    try:
        return render(sdk.pattern_evaluation(db, protocol_id, request_id, manifest_id, as_of=as_of or None,
                                             include_facts=bool(facts)))
    except (KeyError, TypeError, ValueError) as error:
        raise StudyError("recibo_ausente", str(error))
