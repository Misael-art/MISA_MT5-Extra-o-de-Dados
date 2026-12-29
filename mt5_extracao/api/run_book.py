"""Leitura paginada do livro canônico. Nada é estimado a partir de um resultado antigo."""
from mt5_extracao.robots.saved_evidence import financial_status, veto_count
from .studies import StudyError

PAGE = 50


class BookReader:
    """Reaproveita a decodificação só nesta instância da API. Cada leitura revê a fonte."""

    def __init__(self):
        from threading import Lock
        self._lock = Lock()
        self._reader = None

    def load(self, db, manifest_id):
        from mt5_extracao.analytics.datasets import BatchReader
        # BatchReader pertence à base e faz uma leitura por vez. Não guardar
        # pareceres, lançamentos, trajetórias ou resultados de uma consulta.
        with self._lock:
            if self._reader is None or self._reader.db is not db:
                self._reader = BatchReader(db)
            return self._reader.load(db, manifest_id)

    def __call__(self, db, run_id, offset=0):
        return book(db, run_id, offset, reader=self)


def book(db, run_id, offset=0, *, reader=None):
    from mt5_extracao.cli import _jsonable
    from mt5_extracao.robots import store
    from mt5_extracao.strategies import verdicts
    from mt5_extracao.experiments.frozen import subject
    from mt5_extracao.experiments.schema import digest
    from mt5_extracao.trade_analytics import cache, ledger
    from mt5_extracao.trade_analytics.trajectories import store as observations
    records = store.load_run_summaries(db, run_id=run_id, with_chart=offset == 0)
    if not records or records[0]["source"] != "backtest":
        raise StudyError("ensaio_ausente", "Ensaio Python ausente. Selecione uma execução local.", 404)
    record = records[0]
    m = record["metrics"]
    rows = ledger.load(db, run_id=run_id)
    ledger_id = cache._frame_digest(rows)
    issues = []
    trajectory = None
    try:
        trajectory = observations.load(db, run_id, review=True, reader=reader)
        if trajectory and ledger_id != trajectory["ledger_review"]["current_sha256"]:
            issues.append("O livro mudou durante a consulta. Abra a execução novamente.")
            trajectory = None
    except ValueError as error:
        issues.append(str(error))
    if len(rows) != m.get("trades"):
        issues.append("A contagem do livro diverge do resultado gravado.")
    if not trajectory or trajectory.get("producer_identity") != m.get("execution_identity"):
        issues.append("Trajetória completa e vínculo com a execução não comprovados.")
        trajectory = None
    added = trajectory["ledger_review"]["added_columns"] if trajectory else ()
    if added:
        fields = {"entry_pattern": "padrão de entrada", "linear_gradient_applied": "gradiente linear",
                  "trailing_stop_applied": "stop móvel"}
        issues.append("O livro confere com as colunas originais. A conferência vale somente para consulta. "
                      "Campos sem valores adicionados posteriormente — " + ", ".join(fields[name] for name in added) + ".")
    signature = subject(record) if trajectory and not added else None
    origin_issues = list(issues)
    evidence = []
    if not offset and signature:
        try:
            evidence = [item for item in verdicts.latest(db, run_id=run_id, kind="diagnostic", limit=1) if item["subject"] == signature]
        except ValueError as exc:
            issues.append(str(exc))
    plan = None
    if not offset and signature:
        from mt5_extracao.experiments import forward
        try:
            plan = forward.state(db, record)
            if plan:
                for ident in plan["evidence_ids"]:
                    item = verdicts.get(db, ident)
                    if (item["kind"] == "forward" and item["subject"] == signature and
                            item["run_id"] == run_id and item["payload"]["protocol"] == plan["id"]):
                        evidence.append(item)
        except ValueError as error:
            issues.append(str(error))
    sheet = m.get("method") or {}
    if not sheet:
        issues.append("Sem ficha congelada. As regras atuais não serão atribuídas a este resultado.")
    page = rows.iloc[offset:offset+PAGE]
    trades = page.astype(object).where(page.notna(), None).to_dict("records")
    cycles = (trajectory or {}).get("observations", {}).get("gradient_cycles", [])
    if m.get("gradient") and len(cycles) != len(rows):
        issues.append("O número de ciclos da grade diverge do livro. Confira a trajetória.")
    for trade in trades:
        if cycles and 0 <= int(trade["seq"]) < len(cycles):
            trade["gradient"] = cycles[int(trade["seq"])]
        side = {1: "Compra", -1: "Venda"}.get(trade["direction"])
        trade["entry_reason"] = sheet.get(side) if side else None
    if not rows["direction"].isin([1, -1]).all():
        issues.append("Há operações sem lado registrado no livro.")
    vetoes = ((trajectory or {}).get("observations", {}).get("entry_vetoes")
              if trajectory else None)
    if vetoes is None:
        vetoes = m.get("entry_veto_examples") or []
    count = veto_count(m)
    if count is None:
        issues.append("Contagem de vetos indisponível para este ensaio.")
    elif len(vetoes) < count:
        issues.append("Só existe uma amostra dos vetos. A contagem completa consta no resumo.")
    elif len(vetoes) > count:
        issues.append("A lista de vetos excede a contagem do resumo.")
    # A página seguinte pode chegar após uma correção do livro ou da origem.
    # Vincular os campos comuns, sem misturar a avaliação de uma página com a de outra.
    read_version = digest(_jsonable(dict(
        record={k: record.get(k) for k in ("run_id", "robot_key", "symbol", "timeframe", "source",
                                         "data_start", "data_end", "created_at", "bars", "metrics", "params")},
        ledger=ledger_id, trajectory=(trajectory or {}).get("trajectory_id"), subject=signature,
        origin_issues=origin_issues)))
    # Rascunho local para um novo lote. Nenhum recibo, declaração ou permissão
    # de negociação pode ser reutilizado por essa conveniência de edição.
    draft = None
    context = m.get("comparison_context") or {}
    if (signature and not offset and not plan and not context.get("trade_from")
            and not context.get("external_cashflows") and context.get("settings")
            and record["robot_key"].startswith("python:")):
        draft = dict(start=str(record["data_start"])[:10], end=str(record["data_end"])[:10],
                     strategy=record["robot_key"].removeprefix("python:"), params=record["params"],
                     symbol=record["symbol"], timeframe=record["timeframe"],
                     composition=m.get("composition"), currency=context.get("currency"))
    return _jsonable(dict(run_id=run_id, read_version=read_version, batch_draft=draft, robot=record["robot_key"], symbol=record["symbol"],
                    timeframe=record["timeframe"], data_manifest_id=m.get("data_manifest_id"),
                    evidence=evidence, subject=signature, forward=plan, veto_count=count,
                    financial_status=financial_status(m),
                    method=sheet, gradient=m.get("gradient"), params=record.get("params"), equity=record.get("equity") if offset == 0 else None,
                    identity=m.get("execution_identity"), receipt=m.get("execution_receipt"),
                    clock=(m.get("comparison_context") or {}).get("clock"),
                    offline_derivation=(m.get("data_quality") or {}).get("offline_derivation"),
                    costs=(m.get("comparison_context") or {}).get("settings"), financial=m.get("financial_evidence"),
                    totals={k: m.get(k) for k in ("entry_signals", "entry_attempts", "entry_vetoes", "trades",
                                                   "net_profit", "currency", "delayed_day_exits", "exploratory")},
                    issues=issues, trades=trades, vetoes=vetoes[offset:offset+PAGE], offset=offset,
                    page_size=PAGE, total_trades=len(rows), total_vetoes=len(vetoes) if vetoes or count is not None else None,
                    more=offset+PAGE < max(len(rows), len(vetoes))))

def history(db, offset=0, series_of=None):
    """Histórico paginado por ensaio. A matriz corrente pode ocultar variantes anteriores."""
    import json
    from sqlalchemy import inspect, text
    size, items = 25, []
    exists = inspect(db.engine).has_table("_robot_runs")
    missing = StudyError("ensaio_ausente", "Ensaio de referência ausente. Atualize a matriz.", 404)
    if series_of is not None and not exists:
        raise missing
    if exists:
        with db.engine.connect() as conn:
            where = " WHERE source='backtest' AND robot_key LIKE 'python:%' "
            params = dict(n=size+1, o=offset)
            if series_of is not None:
                # Uma nova execução não desloca as páginas abertas da matriz anterior.
                anchor = conn.execute(text("SELECT robot_key,symbol,timeframe,created_at FROM _robot_runs" +
                                           where + "AND run_id=:id"), dict(id=series_of)).mappings().first()
                if not anchor:
                    raise missing
                where += ("AND robot_key=:robot_key AND symbol=:symbol AND timeframe=:timeframe "
                          "AND (created_at<:created_at OR (created_at=:created_at AND run_id<=:id)) ")
                params.update(anchor, id=series_of)
            rows = conn.execute(text("SELECT run_id,robot_key,source,symbol,timeframe,data_start,data_end,created_at,"
                                     "metrics_json FROM _robot_runs" + where +
                                     "ORDER BY created_at DESC,run_id DESC LIMIT :n OFFSET :o"), params).mappings()
            for row in rows:
                item = dict(row)
                metrics = json.loads(item.pop("metrics_json"))
                item["financial_status"] = financial_status(metrics)
                scope = metrics.get("backtest_scope")
                item["protocol"] = scope.get("forward_protocol") if isinstance(scope, dict) else None
                item["variant"] = metrics.get("method_variant") or ("Ver ficha" if metrics.get("method") else None)
                items.append(item)
    return dict(items=items[:size], size=size, offset=offset, more=len(items)>size)
