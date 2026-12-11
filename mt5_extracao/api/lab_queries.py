"""Laboratório › Consultas da base no MT5 Plus: as consultas de ``mt5x laboratory`` pelos mesmos serviços.

``catalog`` (``laboratory.service.catalog``), ``inventory`` (``laboratory.inventory.search``, paginado), ``sources``
(``service.sources``), ``derived`` (``laboratory.derived``: índice, resumo e comparação sincronizada dos tempos de dia
exato gravados), ``runs`` (``robots.store.run_index``), ``compare-runs`` (``sdk.compare_laboratory_runs`` e o HTML de
``--html``), ``preset-assets`` (``laboratory.preset_assets.compare``) e, sobre um estudo salvo, ``matrix`` e
``target`` (``service.relation_matrix``/``target_matrix``). As consultas do Laboratório devolvem o ``data`` da CLI.
Relações salvas devolvem o envelope de ``sdk.query_saved_relations`` (``data.query`` de
``analytics features relation-list``) e o DTO de ``sdk.load_feature_relation`` (``data.relation`` de
``relation-result``). Nada aqui calcula backtest, grava fatos, reprocessa pares ou envia ordem.
"""
import shutil
from pathlib import Path
from typing import Optional

from .studies import StudyError

SOURCE_SCOPE = "OHLCV tables supported by datasets.capture and timeframes.Timeframe; derived facts use Analytics"


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _refused(function, *args, **kwargs):
    try:
        return _jsonable(function(*args, **kwargs))
    except StudyError:
        raise
    except (ValueError, KeyError) as error:
        raise StudyError("recusado_pelo_laboratorio", str(error).strip("'\""), 400)


def catalog() -> dict:
    from mt5_extracao.laboratory import service
    return _jsonable(service.catalog())


def inventory(db, query=None, family=None, state=None, symbol=None, timeframe=None, page_size=50, cursor=None) -> dict:
    from mt5_extracao.laboratory import inventory as service
    return _refused(service.search, db, query=query or None, family=family or None, state=state or None,
                    symbol=symbol or None, timeframe=timeframe or None, page_size=page_size, cursor=cursor or None)


def sources(db) -> dict:
    from mt5_extracao.laboratory import service
    return _jsonable({"sources": service.sources(db), "source_scope": SOURCE_SCOPE})


def derived(db, symbol=None, tfs=(), start=None, end=None, head=0, relations=False, features=None, strategy=None,
            as_of=None) -> dict:
    """``laboratory derived``: sem TF, o índice; com TFs, o resumo; com ``relations``, a comparação sincronizada."""
    import pandas as pd
    from mt5_extracao.laboratory import derived as service, service as lab
    tfs = [t for t in (tfs or []) if t]
    if tfs and relations:
        if not symbol:
            raise StudyError("parametro_invalido", "Informe o ativo junto com os tempos. Esta comparação não varre a conta.", 400)
        if len(tfs) < 2:
            raise StudyError("parametro_invalido", "A comparação sincronizada pede ao menos dois tempos de dia exato.", 400)
        return _refused(lambda: service.public_comparison(service.compare_stored(
            db, symbol, tfs, start=start or None, end=end or None,
            feature_ids=features if features else lab.DEFAULT_FEATURES, strategy_key=strategy or None,
            as_of=as_of or pd.Timestamp.now(tz="UTC").isoformat())))
    if tfs:
        if not symbol:
            raise StudyError("parametro_invalido", "Informe o ativo junto com os tempos. Esta leitura não varre a conta.", 400)
        return _refused(lambda: service.public_summary(service.read_stored(db, symbol, tfs, start=start or None,
                                                                           end=end or None), head=head))
    listed = service.list_stored(db)
    if symbol:
        listed = [item for item in listed if item["symbol"] == symbol]
    return _jsonable({"series": listed, "note": service.NOTE, "kind": "stored_derived_index"})


def runs(db, offset: int = 0, limit: int = 50) -> dict:
    from mt5_extracao.robots import store
    return _refused(lambda: {"runs": store.run_index(db, limit=limit, offset=offset), "opened_backtest": False})


def compare_runs(db, run_ids, mode: str) -> dict:
    from mt5_extracao import sdk
    return _refused(sdk.compare_laboratory_runs, db, list(run_ids), mode=mode)


def compare_runs_html(db, run_ids, mode: str) -> dict:
    """``compare-runs --html``: o arquivo num diretório temporário em exports/ (o chamador entrega e apaga)."""
    from mt5_extracao import sdk
    from .data_tools import _workdir
    comparison = compare_runs(db, run_ids, mode)
    folder = _workdir()
    target = folder / f"comparacao_execucoes_{mode}.html"
    try:
        sdk.export_laboratory_runs(comparison, target)
    except (OSError, ValueError) as error:
        shutil.rmtree(folder, ignore_errors=True)
        raise StudyError("exportacao_recusada", str(error), 400)
    return {"path": str(target), "filename": target.name, "folder": str(folder)}


def preset_assets(db, robot: str) -> dict:
    from mt5_extracao.laboratory import preset_assets as service
    if not robot:
        raise StudyError("parametro_invalido", "Escolha o robô.", 400)
    return _refused(service.compare, db, robot)


def saved_relations(db, symbol=None, timeframe=None, analysis_id=None, page_size=25, cursor=None) -> dict:
    """``analytics features relation-list``: índice paginado, sem recalcular o par."""
    from mt5_extracao import sdk
    return _jsonable(sdk.query_saved_relations(
        db, symbol=symbol or None, timeframe=timeframe or None, analysis_id=analysis_id or None,
        page_size=page_size, cursor=cursor or None))


def saved_relation(db, analysis_id: str) -> dict:
    """``analytics features relation-result``: o recibo original, sem recalcular."""
    from mt5_extracao import sdk
    if not isinstance(analysis_id, str) or len(analysis_id) > 64:
        raise StudyError("parametro_invalido", "Informe o identificador hexadecimal de 64 caracteres do resultado.", 400)
    return _refused(sdk.load_feature_relation, db, analysis_id)


def _report(db, study_id: str, revision: Optional[int]):
    from . import studies
    return studies._frozen(db, study_id, revision)[1]


def matrix(db, study_id: str, revision: Optional[int] = None, lag: int = 0) -> dict:
    """``laboratory matrix --analysis --lag`` sobre o relatório congelado do estudo salvo."""
    from mt5_extracao.laboratory import service
    return _refused(service.relation_matrix, _report(db, study_id, revision), lag=lag)


def target(db, study_id: str, revision: Optional[int] = None, horizon: int = 1) -> dict:
    """``laboratory target --analysis --horizon`` sobre o relatório congelado do estudo salvo."""
    from mt5_extracao.laboratory import service
    return _refused(service.target_matrix, _report(db, study_id, revision), horizon=horizon)
