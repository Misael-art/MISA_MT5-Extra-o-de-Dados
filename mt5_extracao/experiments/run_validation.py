"""Confirmações por execução. Diagnóstico histórico é separado da reserva temporal."""
from dataclasses import asdict

from sqlalchemy import inspect, text

from mt5_extracao.strategies import session_statistics as statistics
from mt5_extracao.strategies import verdicts
from . import frozen


def family_size(db, run):
    """Contagem conservadora de tentativas do lote e do histórico local comparável."""
    if not inspect(db.engine).has_table("_robot_runs"):
        return 1
    with db.engine.connect() as conn:
        rows = conn.execute(text("SELECT COUNT(*) FROM _robot_runs WHERE symbol=:s AND timeframe=:t "
                                 "AND source='backtest' AND data_start<=:last AND data_end>=:first"),
                            dict(s=run["symbol"], t=run["timeframe"], first=run["data_start"],
                                 last=run["data_end"])).scalar_one()
        largest = 0
        if inspect(conn).has_table("_robot_batch_jobs"):
            largest = conn.execute(text("SELECT MAX(n) FROM (SELECT COUNT(*) n FROM _robot_batch_jobs "
                "WHERE batch_id IN (SELECT batch_id FROM _robot_batch_jobs WHERE run_id=:r) "
                "GROUP BY batch_id) AS family"), dict(r=run["run_id"])).scalar_one() or 0
    return max(1, int(rows), int(largest))


def pair(experiment, policy, *, baseline=None, start_index=None, snapshot=None, check=None):
    """Uma oportunidade temporal por cenário. Sem recalibrar sinais, lotes ou limiares."""
    snap = snapshot or experiment.snapshot
    start = experiment.start_index if start_index is None else start_index
    original = baseline or experiment.run(start_index=start, snapshot=snap, check=check)
    base = statistics.summary(original, policy, start_index=start, check=check)
    adverse = experiment.adverse(policy, snap.spec)
    stressed = experiment.run(settings=adverse, start_index=start, snapshot=snap, check=check)
    cost = statistics.summary(stressed, policy, start_index=start, check=check)
    return dict(baseline=base, adverse=cost, adverse_settings=asdict(adverse), passed=base["passed"] and cost["passed"])


def diagnose(db, config, run_id, *, check=None):
    trial = frozen.load(db, run_id)
    policy = statistics.Protocol.for_config(config, family=family_size(db, trial.record))
    result = trial.reproduce(db, check=check)
    tests = pair(trial, policy, baseline=result, check=check)
    payload = dict(version=1, kind="diagnostic", verification=trial.record["metrics"]["execution_receipt"],
                   manifest=trial.snapshot.manifest_id, historical=True, statistics=tests, approved=False,
                   limitations=trial.evidence["limitations"],
                   status="Reprodução conferida. A janela já foi observada e serve somente para diagnóstico.",
                   family_basis="local_runs_and_batch_lower_bound", activation_authorized=False)
    return verdicts.get(db, verdicts.record(db, trial, "diagnostic", payload))
