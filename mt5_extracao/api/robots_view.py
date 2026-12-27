"""Robôs no MT5 Plus: detalhe do robô, backtest Python, reler e importar, pelos serviços da CLI e do Tk.

Detalhe como o painel do robô do Tk (``ui/robot_detail``): fatos, descrição, avisos, parâmetros agrupados com os
valores do código ou de um preset e o risco correspondente, validações, backtests e baterias gravados. Rodar backtest
é ``mt5x robots backtest <python:...> --symbol --tf [--from]`` (``backtest.run_python``) com o período do Tk; robôs MQL5
rodam no Strategy Tester, que segue no MT5 Extração. Importar é ``mt5x robots import <arquivo ou pasta>`` com um
caminho deste computador. Bateria de segurança é ``mt5x robots battery <robô> [--preset] [--symbol]`` sem ``--deep``
(``battery.run_battery``: itens estáticos e estatísticos sobre o backtest mais recente, gravados em ``_robot_checks``);
a bateria completa repete o Strategy Tester e segue no MT5 Extração. Contrato é ``mt5x robots validate`` (MQL5).
Arquivos lista o que o catálogo conhece do robô (o "Abrir a pasta do robô" do Tk, sem abrir o gerenciador de arquivos).
Nada aqui inicia, pausa ou para robôs, nem envia ordem.
"""
import threading
from pathlib import Path

from .studies import StudyError

PERIODS = (("1 mês", 30), ("3 meses", 90), ("6 meses", 180), ("1 ano", 365), ("Tudo", None))   # study.PERIODS
_RUNNING = threading.Lock()
_BATTERY = threading.Lock()


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _catalog(config, db):
    from mt5_extracao.robots import catalog
    return catalog.overview(config, db)          # lido na hora: estágio e resultados mudam com cada teste


def _robot(config, db, key: str):
    from mt5_extracao.robots import catalog
    try:
        return catalog.get_robot(_catalog(config, db), key)
    except ValueError as error:
        raise StudyError("robo_ausente", str(error), 404)


def _run_view(run):
    """O backtest como o Tk mostra: métricas, curva e as notas do resultado (sem a lista de operações)."""
    if not run:
        return None
    from mt5_extracao.analytics.data_eligibility import summary as data_quality_summary
    from mt5_extracao.composition.presentation import recorded_summary
    m = run["metrics"]
    from mt5_extracao.robots.saved_evidence import financial_status
    notes = list(recorded_summary(run))
    notes.append(financial_status(m, run.get("source", "backtest"))["label"])
    scope = m.get("backtest_scope")
    batch_id = None
    if isinstance(scope, dict) and scope.get("forward_protocol"):
        notes.append(f"Estudo cronológico · protocolo {scope['forward_protocol']}")
    elif isinstance(scope, dict) and isinstance(scope.get("preset_identity"), dict):
        identity = scope["preset_identity"]
        if identity.get("id") and identity.get("content_hash"):
            notes.append(f"Preset {identity.get('label') or identity['id']} · revisão "
                         f"{identity.get('revision') or 'por conteúdo'} · hash {identity['content_hash']}")
            if scope.get("batch_id") and "start" in scope and "end" in scope:
                batch_id = scope["batch_id"]
                notes.append(f"Plano {batch_id} · janela solicitada {scope['start']} a {scope['end']}")
    if m.get("skipped_min_lot"):
        notes.append(f"{m['skipped_min_lot']} sinal(is) ignorado(s): lote para o risco abaixo do mínimo.")
    if m.get("spec_known") is False:
        notes.append("Reveja o contrato e repita o teste. Atualizar a base preserva os valores históricos.")
    notes.append(data_quality_summary(m.get("data_quality")))
    if m.get("trades", 0) < 30:
        notes.append("Poucas operações: o resultado diz pouco. Use um período maior e a validação.")
    return {**{k: v for k, v in run.items() if k != "trades"}, "notes": notes,
            "batch_id": batch_id}


def detail(config, db, key: str, preset: str = "") -> dict:
    from mt5_extracao.robots import store
    robot = _robot(config, db, key)
    if preset and preset not in robot.presets:
        raise StudyError("preset_ausente", f"Preset '{preset}' não existe neste robô.", 404)
    values = robot.presets.get(preset, {}) if preset else {}
    rating = robot.preset_risks.get(preset, robot.risk) if preset else robot.risk
    inputs = []
    for item in robot.inputs:
        shown = robot.display_value(item, values.get(item.name))
        inputs.append({"group": item.group or "", "name": item.name, "value": shown, "comment": item.comment,
                       "changed": shown.split(" (")[0] != robot.display_value(item).split(" (")[0]})
    selected = [r["run_id"] for r in robot.runs[:20]]
    runs = store.load_run_summaries(db, robot=robot.key, run_ids=selected, with_chart=True) if selected else []
    return _jsonable({
        "key": robot.key, "name": robot.name, "kind": robot.kind, "kind_label": robot.kind_label,
        "version": robot.version, "regime": robot.regime, "timeframes": list(robot.timeframes),
        "markets": robot.markets, "stage": robot.stage_label, "description": robot.description or "",
        "notes": list(robot.notes), "path": robot.path, "files": len(robot.files), "has_source": robot.has_source,
        "presets": list(robot.presets), "preset": preset or None,
        "risk": {"level": rating.level, "summary": rating.summary},
        "inputs": inputs, "results": robot.results, "checks": robot.checks[:10],
        "runs": [_run_view(r) for r in runs], "run_count": len(robot.runs),
        "can_backtest_here": robot.kind == "python",
        "backtest_source_timeframe": robot.backtest_source_timeframe,
        "periods": [label for label, _ in PERIODS]})


def backtest(config, db, key: str, body) -> dict:
    """``mt5x robots backtest`` de um robô Python: barras da base, custos e lote pelo risco; grava o run."""
    from mt5_extracao import timeframes
    from mt5_extracao.robots import backtest as service, catalog
    body = body if isinstance(body, dict) else {}
    robot = _robot(config, db, key)
    if robot.kind != catalog.PYTHON:
        raise StudyError("tester_no_mt5_extracao", "Robô MQL5 roda no Strategy Tester, que segue no MT5 Extração.", 409)
    symbol, tf = body.get("symbol"), timeframes.parse(body.get("timeframe")) if isinstance(body.get("timeframe"), str) else None
    if not isinstance(symbol, str) or not symbol.strip() or tf is None:
        raise StudyError("parametro_invalido", "Escolha ativo e timeframe da base.")
    days = dict(PERIODS).get(body.get("period") or "Tudo", "invalido")
    if days == "invalido":
        raise StudyError("parametro_invalido", "Período: " + ", ".join(label for label, _ in PERIODS) + ".")
    from .backtests_view import _dates
    start, end = _dates(body)
    if (days and (start or end)) or (start and end and start > end):
        raise StudyError("periodo_invalido", "Confira o período do robô. Escolha datas ou uma duração.")
    from mt5_extracao.backtest_progress import current
    restart = current().watch.restart if current() else None
    if days and not restart:                    # como o Tk: os últimos N dias corridos até a última barra da série
        from mt5_extracao.study import period_start
        source_tf = timeframes.parse(robot.backtest_source_timeframe) or tf
        series = next((i for i in db.data_inventory() if i["symbol"] == symbol and timeframes.parse(i["timeframe"]) == source_tf), None)
        if series is None:
            raise StudyError("sem_dados", f"Sem série {symbol} {source_tf.name} na base.", 404)
        start = period_start(series["end"], days)
    if not _RUNNING.acquire(blocking=False):
        raise StudyError("backtest_em_andamento", "Já há um backtest em andamento; aguarde.", 409)
    try:
        from .individual import execute
        from mt5_extracao.robots import eligibility
        strategy, source = eligibility.select(robot, tf)
        if not restart:
            facts = eligibility.read(db, symbol, source, start, end)
            verdict = eligibility.check(config, facts, strategy, tf)
            eligibility.require(verdict)
            body = dict(body, approved_content=verdict["fingerprint"])

        def calculate(manifest, control, prior, guard, frozen_start):
            from mt5_extracao.analytics import datasets
            frozen = eligibility.check(config, eligibility.frozen(datasets.load(db, manifest)), strategy, tf)
            eligibility.require(frozen)
            if frozen["fingerprint"] != body.get("approved_content"):
                raise ValueError("O conteúdo da série mudou antes da captura. Revise novamente.")
            run = prior or service.run_python(db, config, robot, symbol, tf.label, frozen_start, end,
                                              data_manifest_id=manifest, control=control)
            return _jsonable({"run": _run_view(run)})

        request = {k: body[k] for k in ("symbol", "timeframe", "period", "date_from", "date_to", "approved_content") if k in body}
        return execute(config, db, "robot", robot, symbol, tf, start, end, request, calculate)
    except StudyError:
        raise
    except (KeyError, ValueError) as error:
        raise StudyError("backtest_recusado", str(error))
    finally:
        _RUNNING.release()


def import_path(db, path) -> dict:
    """``mt5x robots import``: um arquivo .mq5/.ex5 ou uma pasta de robôs deste computador entra no catálogo."""
    from mt5_extracao.robots import catalog
    if not isinstance(path, str) or not path.strip():
        raise StudyError("parametro_invalido", "Informe o caminho do arquivo .mq5/.ex5 ou da pasta de robôs.")
    target = Path(path.strip()).expanduser()
    folder = target.is_dir()
    if not folder and not (target.suffix.lower() in (".mq5", ".ex5") and target.is_file()):
        raise StudyError("caminho_ausente", "Escolha um arquivo .mq5/.ex5 existente ou uma pasta de robôs.", 404)
    try:
        found = catalog.import_library(db, target) if folder else [catalog.import_robot(db, target)]
    except (FileNotFoundError, ValueError, OSError) as error:
        raise StudyError("caminho_recusado", str(error))
    return _jsonable({"robots": [{"key": r.key, "name": r.name, "kind": r.kind, "risk": r.risk.level, "notes": list(r.notes)}
                                 for r in found], "folder": folder})


def battery(config, db, key: str, body) -> dict:
    """``mt5x robots battery <robô> [--preset] [--symbol]`` (sem ``--deep``): o mesmo relatório, gravado como na CLI."""
    from mt5_extracao.robots import battery as service
    body = body if isinstance(body, dict) else {}
    robot = _robot(config, db, key)
    preset, symbol = body.get("preset") or None, body.get("symbol") or None
    if (preset is not None and not isinstance(preset, str)) or (symbol is not None and not isinstance(symbol, str)):
        raise StudyError("parametro_invalido", "preset e symbol devem ser texto.", 400)
    if preset and preset not in robot.presets:
        raise StudyError("preset_ausente", f"Preset '{preset}' não existe neste robô.", 404)
    if not _BATTERY.acquire(blocking=False):
        raise StudyError("bateria_em_andamento", "Já há uma bateria em andamento; aguarde.", 409)
    try:
        report = service.run_battery(db, config, robot, _catalog(config, db), preset, deep=False, symbol=symbol)
    except (OSError, RuntimeError, ValueError) as error:
        raise StudyError("bateria_recusada", str(error), 400)
    finally:
        _BATTERY.release()
    return _jsonable({"battery": report.to_dict()})


def contract(config, db, key: str) -> dict:
    """``mt5x robots validate <robô>``: o contrato do SDK para robôs MQL5, com os problemas encontrados."""
    from mt5_extracao.robots import catalog, contract as service
    robot = _robot(config, db, key)
    if robot.kind != catalog.MQL5:
        raise StudyError("contrato_mql5", f"{robot.name} é uma estratégia Python: o contrato vale para robôs MQL5.", 400)
    problems = service.validate(robot)
    return _jsonable({"robot": robot.key, "contract": service.CONTRACT_VERSION, "valid": not problems,
                      "problems": [vars(p) for p in problems]})


KINDS = {".mq5": "fonte", ".ex5": "compilado", ".mqh": "include", ".set": "preset"}


def files(config, db, key: str) -> dict:
    """Os arquivos do robô que o catálogo conhece: caminho, tipo, tamanho e data (só leitura)."""
    import datetime as _dt
    robot = _robot(config, db, key)
    out = []
    for item in robot.files:
        path = Path(item)
        try:
            stat = path.stat()
            size, modified = stat.st_size, _dt.datetime.fromtimestamp(stat.st_mtime).isoformat(timespec="seconds")
        except OSError:
            size, modified = None, None
        out.append({"path": str(path), "name": path.name, "kind": KINDS.get(path.suffix.lower(), path.suffix.lower() or "—"),
                    "size": size, "modified": modified, "exists": size is not None})
    from mt5_extracao.robots import catalog
    folder = str(Path(robot.path).parent) if robot.path and robot.kind == catalog.MQL5 else None   # Python: módulo
    return _jsonable({"robot": robot.key, "path": robot.path, "folder": folder, "files": out})
