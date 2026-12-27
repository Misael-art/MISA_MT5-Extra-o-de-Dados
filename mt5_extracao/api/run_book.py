"""Leitura paginada do livro canônico. Nada é estimado a partir de um resultado antigo."""
from mt5_extracao.robots.saved_evidence import financial_status, veto_count
from .studies import StudyError

PAGE = 50


def book(db, run_id, offset=0):
    from mt5_extracao.cli import _jsonable
    from mt5_extracao.robots import store
    from mt5_extracao.strategies import verdicts
    from mt5_extracao.experiments.frozen import subject
    from mt5_extracao.trade_analytics import cache, ledger
    from mt5_extracao.trade_analytics.trajectories import store as observations
    records = store.load_runs(db, run_id=run_id)
    if not records or records[0]["source"] != "backtest":
        raise StudyError("ensaio_ausente", "Ensaio Python ausente. Selecione uma execução local.", 404)
    record = records[0]
    m = record["metrics"]
    rows = ledger.load(db, run_id=run_id)
    issues = []
    trajectory = None
    try:
        trajectory = observations.load(db, run_id, review=True)
        if trajectory and cache._frame_digest(rows) != trajectory["ledger_review"]["current_sha256"]:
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
    for trade in trades:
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
    return _jsonable(dict(run_id=run_id, robot=record["robot_key"], symbol=record["symbol"],
                    timeframe=record["timeframe"], data_manifest_id=record.get("data_manifest_id"),
                    evidence=evidence, subject=signature, forward=plan, veto_count=count,
                    financial_status=financial_status(m),
                    method=sheet, params=record.get("params"), equity=record.get("equity") if offset == 0 else None,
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
