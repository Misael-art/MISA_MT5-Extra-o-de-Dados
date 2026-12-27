"""Leitura paginada do livro canônico. Nada é estimado a partir de um resultado antigo."""
from .studies import StudyError

PAGE = 50


def book(db, run_id, offset=0):
    from mt5_extracao.cli import _jsonable
    from mt5_extracao.robots import store
    from mt5_extracao.trade_analytics import ledger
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
        trajectory = observations.load(db, run_id)
    except ValueError as error:
        issues.append(str(error))
    if len(rows) != m.get("trades"):
        issues.append("A contagem do livro diverge do resultado gravado.")
    if not trajectory or trajectory.get("producer_identity") != m.get("execution_identity"):
        issues.append("Trajetória completa e vínculo com a execução não comprovados.")
        trajectory = None
    sheet = m.get("method") or {}
    if not sheet:
        issues.append("Sem ficha congelada. As regras atuais não serão atribuídas a este resultado.")
    trades = rows.iloc[offset:offset+PAGE].to_dict("records")
    for trade in trades:
        side = "Compra" if trade["direction"] == 1 else "Venda"
        trade["entry_reason"] = sheet.get(side)
    vetoes = ((trajectory or {}).get("observations", {}).get("entry_vetoes")
              if trajectory else None)
    if vetoes is None:
        vetoes = m.get("entry_veto_examples", [])
    if len(vetoes) != sum(m.get("entry_vetoes", {}).values()):
        issues.append("Só existe uma amostra dos vetos. A contagem completa consta no resumo.")
    return _jsonable(dict(run_id=run_id, robot=record["robot_key"], symbol=record["symbol"],
                    timeframe=record["timeframe"], data_manifest_id=record.get("data_manifest_id"),
                    method=sheet, params=record.get("params"), equity=record.get("equity") if offset == 0 else None,
                    identity=m.get("execution_identity"), receipt=m.get("execution_receipt"),
                    costs=(m.get("comparison_context") or {}).get("settings"), financial=m.get("financial_evidence"),
                    totals={k: m.get(k) for k in ("entry_signals", "entry_attempts", "entry_vetoes", "trades",
                                                   "net_profit", "currency", "delayed_day_exits", "exploratory")},
                    issues=issues, trades=trades, vetoes=vetoes[offset:offset+PAGE], offset=offset,
                    page_size=PAGE, total_trades=len(rows), total_vetoes=len(vetoes),
                    more=offset+PAGE < max(len(rows), len(vetoes))))
