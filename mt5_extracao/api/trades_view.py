"""Livro de operações dos robôs no MT5 Plus (Performance, ``mt5x trades``), com os mesmos serviços da CLI.

Importar os backtests gravados para o livro (``trades import``), listar os runs (``trades runs``), consultar a
trajetória de um run (``trades trajectory``), o relatório, os insights e a simulação de regras por robô ou por ativo
(``trades report|insights|simulate``), a comparação de modos de execução (``trades compare``) e o calendário
econômico já importado (``trades calendar status|import``). Os números vêm das funções de dados de
``trade_analytics.commands`` que a CLI também usa; aqui só há validação de entrada e a conversão para JSON da CLI.

Fora daqui: ``trades calendar install|export`` (instalam o script e abrem o terminal MT5) seguem na CLI. A importação
do calendário lê só os caminhos padrão (``[SCREENER] events_file`` ou a exportação mais recente do MT5), nunca um
caminho digitado na tela. Nada aqui envia, altera ou cancela ordens.
"""
import threading

from .studies import StudyError

_RUNNING = threading.Lock()          # uma análise ou gravação do livro por vez nesta sessão da API
MAX_RULES = 20


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _exclusive(function, *args, **kwargs):
    if not _RUNNING.acquire(blocking=False):
        raise StudyError("livro_ocupado", "Outra análise do livro de operações está em andamento; aguarde.", 409)
    try:
        return _jsonable(function(*args, **kwargs))
    except StudyError:
        raise
    except ValueError as error:
        raise StudyError("recusado_pelo_livro", str(error), 400)
    finally:
        _RUNNING.release()


def _text(body, key, limit=200):
    value = body.get(key)
    if value in (None, ""):
        return None
    if not isinstance(value, str) or len(value) > limit:
        raise StudyError("parametro_invalido", f"{key} deve ser texto de até {limit} caracteres.", 400)
    return value.strip() or None


def _lens(body):
    robot, symbol = _text(body, "robot"), _text(body, "symbol")
    if bool(robot) == bool(symbol):
        raise StudyError("parametro_invalido", "Escolha uma lente: um robô ou um ativo (não os dois).", 400)
    return {"robot": robot, "symbol": symbol}


def runs(db) -> dict:
    """``mt5x trades runs``: os runs do livro (robô, ativo, TF, operações, completo ou parcial)."""
    from mt5_extracao.trade_analytics import ledger
    items = _jsonable(ledger.runs(db))
    return {"runs": items, "robots": sorted({r["robot_key"] for r in items}),
            "symbols": sorted({r["symbol"] for r in items if r["symbol"]})}


def qualification(config, db, run_id: str, preset: str = None) -> dict:
    """Pré-requisitos de comparação da execução selecionada, sem recalcular ou gravar."""
    from mt5_extracao import timeframes
    from mt5_extracao.analytics import datasets
    from mt5_extracao.robots import catalog
    from mt5_extracao.trade_analytics import ledger
    from mt5_extracao.trade_analytics.execution import modes as registry
    row = next((item for item in ledger.runs(db) if item["run_id"] == run_id), None)
    result = {"run": run_id, "allowed_modes": [], "reason": ""}
    if row is None:
        return {**result, "reason": "Execução não encontrada no livro."}
    if row["completeness"] != ledger.COMPLETE:
        return {**result, "reason": "Comparação exige entradas e direções completas. Relatórios de saída continuam disponíveis."}
    tf = timeframes.parse(row["timeframe"]) if row["timeframe"] else None
    if tf is None:
        return {**result, "reason": "Timeframe desconhecido. Recupere a origem antes de comparar."}
    try:
        snapshot = datasets.for_run(db, run_id)
    except ValueError as error:
        return {**result, "reason": str(error)}
    if snapshot is None and not any(item["symbol"] == row["symbol"] and item["timeframe"] == tf.label and item["rows"]
                                    for item in db.data_inventory()):
        return {**result, "reason": "Sem série local nem referência congelada para comparar. Recupere as barras de origem."}
    try:
        robot = catalog.get_robot(catalog.load_catalog(config, db, summary_runs=[]), row["robot_key"] or "")
    except Exception:
        robot = None
    from mt5_extracao.trade_analytics.execution import runner
    available = registry.available(robot, preset)
    allowed, reason, blocked = runner.comparison_options(db, run_id, available, robot_key=row["robot_key"])
    for key in registry.MODES:
        if key not in available:
            blocked[key] = "O robô e o preset precisam declarar suporte ao dimensionamento sequencial."
    if allowed:
        source = "Referência congelada conferida. " if snapshot else "Série local sem origem histórica congelada. "
        reason = source + reason
    return {**result, "allowed_modes": allowed, "blocked": blocked, "reason": reason}


def import_runs(db, body) -> dict:
    """``mt5x trades import [--include-hidden]``: aditivo; run já no livro ou auxiliar fica de fora."""
    from mt5_extracao.trade_analytics import importers
    hidden = body.get("include_hidden", False)
    if not isinstance(hidden, bool):
        raise StudyError("parametro_invalido", "include_hidden deve ser verdadeiro ou falso.", 400)
    return _exclusive(importers.import_existing_runs, db, include_hidden=hidden)


def _numbers(body, key, limit=12):
    values = body.get(key) or []
    if not isinstance(values, list) or len(values) > limit or any(
            isinstance(v, bool) or not isinstance(v, (int, float)) for v in values):
        raise StudyError("parametro_invalido", f"{key} deve ser uma lista de até {limit} números.", 400)
    return [float(v) for v in values]


def trajectory(config, db, body) -> dict:
    """``mt5x trades trajectory --run [--seq] [--as-of] [--unit] [--threshold ...] [--age ...]``."""
    from mt5_extracao.trade_analytics import aggregate
    from mt5_extracao.trade_analytics.trajectories import service
    run_id = _text(body, "run")
    if not run_id:
        raise StudyError("parametro_invalido", "Escolha o run do livro.", 400)
    seq = body.get("seq")
    if seq is not None and (isinstance(seq, bool) or not isinstance(seq, int)):
        raise StudyError("parametro_invalido", "seq deve ser um inteiro do livro.", 400)
    unit = body.get("unit") or "money"
    return _exclusive(service.query, db, run_id, seq=seq, as_of=_text(body, "as_of", 40), unit=unit,
                      thresholds=_numbers(body, "thresholds"), ages=_numbers(body, "ages"),
                      minimum=aggregate.min_trades(config))


def report(config, db, body) -> dict:
    """``mt5x trades report``; ``context_text`` são as duas linhas de contexto que a CLI imprime."""
    from mt5_extracao.trade_analytics import commands, context
    by = _text(body, "by", 400) or commands.DEFAULT_BY
    data = _exclusive(commands.report_data, db, config, by=by, **_lens(body))
    data["context_text"] = [context.summary(data["context"]), context.details(data["context"])]
    return data


def insights(config, db, body) -> dict:
    from mt5_extracao.trade_analytics import commands
    save = body.get("save", False)
    if not isinstance(save, bool):
        raise StudyError("parametro_invalido", "save deve ser verdadeiro ou falso.", 400)
    return _exclusive(commands.insights_data, db, config, save=save, **_lens(body))


def simulate(config, db, body) -> dict:
    """``mt5x trades simulate``: as regras da tela são os atalhos da CLI mais a lista JSON de ``--rules``."""
    from mt5_extracao.trade_analytics import commands
    rules = body.get("rules") or []
    if not isinstance(rules, list) or len(rules) > MAX_RULES or not all(isinstance(r, dict) for r in rules):
        raise StudyError("parametro_invalido", f"rules deve ser uma lista de até {MAX_RULES} regras.", 400)
    days = body.get("exclude_days") or []
    if not isinstance(days, list) or any(isinstance(d, bool) or not isinstance(d, int) or not 0 <= d <= 6
                                         for d in days):
        raise StudyError("parametro_invalido", "exclude_days deve listar dias de 0 (segunda) a 6.", 400)
    flags = {k: body.get(k, False) for k in ("no_news", "no_high_vol", "export")}
    if not all(isinstance(v, bool) for v in flags.values()):
        raise StudyError("parametro_invalido", "no_news, no_high_vol e export devem ser verdadeiro ou falso.", 400)
    lens = _lens(body)
    try:
        chosen = commands.simulate_rules(rules, days, _text(body, "window", 20), flags["no_news"], flags["no_high_vol"])
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    return _exclusive(commands.simulate_data, db, config, chosen, export_proposal=flags["export"], **lens)


def compare(config, db, body) -> dict:
    from mt5_extracao.trade_analytics import commands
    run_id = _text(body, "run")
    if not run_id:
        raise StudyError("parametro_invalido", "Escolha o run do livro.", 400)
    modes = body.get("modes") or []
    if not isinstance(modes, list) or len(modes) > 20 or not all(isinstance(m, str) for m in modes):
        raise StudyError("parametro_invalido", "modes deve ser uma lista de nomes de modo.", 400)
    return _exclusive(commands.compare_data, db, config, run_id, [m.strip() for m in modes if m.strip()],
                      _text(body, "preset"), parameters=body.get("parameters", {}))


def modes() -> dict:
    """Modos de execução conhecidos (os de saída são o padrão de ``trades compare``)."""
    from mt5_extracao.trade_analytics.execution import modes as registry
    exits = set(registry.exit_modes())
    return {"modes": [{"key": key, "name": mode.name, "exit": key in exits, "sequence": key in registry.SEQUENCE,
                       "kind": mode.kind, "help": mode.help, "parameters": mode.params}
                      for key, mode in registry.MODES.items()]}


def calendar_status(db) -> dict:
    """``mt5x trades calendar status``: eventos por fonte e o total unido."""
    from mt5_extracao.trade_analytics import calendar as cal
    return _jsonable({"sources": cal.status(db), "merged_events": len(cal.merged(db))})


def calendar_import(config, db, body) -> dict:
    """``mt5x trades calendar import --source csv|mt5`` pelo caminho padrão (sem ``--path``)."""
    from mt5_extracao.trade_analytics import calendar as cal
    source = body.get("source")
    if source not in cal.SOURCES:
        raise StudyError("parametro_invalido", f"Fonte desconhecida; use {', '.join(cal.SOURCES)}.", 400)

    def run():
        try:
            return {"source": source, "events": cal.import_source(db, config, source)}
        except FileNotFoundError as error:
            raise StudyError("fonte_ausente", str(error), 404)
    return _exclusive(run)
