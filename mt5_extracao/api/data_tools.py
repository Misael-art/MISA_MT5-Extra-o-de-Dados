"""Dados no MT5 Plus: tabelas, qualidade por bloco, resample offline e exportação, pelos serviços da CLI e do Tk.

``mt5x tables`` (``data_inventory`` + ``resample.origins``), ``mt5x quality`` (``quality_reports`` +
``data_quality.summarize``), ``mt5x resample`` sem ``--session-aware`` (``resample.resample_symbol``; o modo por sessão
exige o terminal) e ``mt5x export``/exportações do Tk (``DataExporter``). Diferença deliberada: o Tk aceita uma cláusula
WHERE livre, que o exportador concatena no SQL; pela API local o filtro é um intervalo de datas validado sobre ``time``
(o exemplo do próprio diálogo) e a tabela precisa estar na lista da base, como a CLI exige. Nada aqui usa o MT5.
"""
import shutil
import tempfile
import threading
from datetime import datetime
from pathlib import Path

from .studies import StudyError

FORMATS = {"csv": "csv", "excel": "xlsx", "parquet": "parquet", "duckdb": "duckdb"}
MULTI_FORMATS = ("xlsx", "csv", "duckdb")
MAX_TABLES = 200
_RESAMPLING = threading.Lock()


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def tables(db) -> dict:
    """``mt5x tables``: tabelas da base e séries do inventário com a origem das montadas."""
    from mt5_extracao import resample, timeframes
    names = db.get_all_tables()
    series = db.data_inventory()
    built = resample.origins(db)
    for item in series:
        tf = timeframes.parse(item["timeframe"])
        item["built_from"] = built.get((item["symbol"], tf.name if tf else ""), "")
    return _jsonable({"tables": names, "series": series})


def _table(db, name: str) -> str:
    names = db.get_all_tables()
    if name not in names:
        raise StudyError("tabela_ausente", f"tabela '{name}' não existe. Tabelas: {', '.join(names) or '(nenhuma)'}", 404)
    return name


def quality(db, table: str, *, show_all=False, details=False) -> dict:
    """``mt5x quality``: blocos extraídos e seus relatórios; as linhas são as mesmas que a CLI imprime."""
    from mt5_extracao import data_quality
    table = _table(db, table)
    reports = db.quality_reports(table)
    blocks, lines, problems = [], [], 0
    keys = ("invalid_ohlc", "nonfinite_ohlc", "invalid_time", "unordered_time", "invalid_volume", "zero_volume",
            "duplicate_time", "gaps")
    for block_start, report in reports:
        bad = data_quality.has_problems(report)
        problems += bad
        summary = data_quality.summarize(report)
        examples = {key: report.get(key, {}).get("examples", []) for key in keys if report.get(key, {}).get("examples")}
        blocks.append({"block_start": block_start, "problems": bad, "summary": summary,
                       "examples": examples if details else {}, "report": report})
        if bad or show_all:
            flag = "!" if bad else " "
            lines.append(f"{flag} {block_start[:10]}  {summary}")
            if bad and details:
                for key in keys:
                    for ex in report.get(key, {}).get("examples", []):
                        lines.append(f"      {key}: {ex}")
    lines.append(f"\n{len(reports)} bloco(s) verificados, {problems} com problemas." if reports else
                 f"Nenhum relatório de qualidade para '{table}' (extraia dados primeiro).")
    return _jsonable({"table": table, "blocks": blocks, "problems": problems, "lines": lines})


def resample(db, body) -> dict:
    """``mt5x resample`` offline: monta TFs maiores a partir do menor já extraído (spread = o menor do período)."""
    from mt5_extracao import resample as service, timeframes
    body = body if isinstance(body, dict) else {}
    symbols = [s.strip() for s in (body.get("symbols") or []) if isinstance(s, str) and s.strip()]
    base = timeframes.parse(body.get("base")) if isinstance(body.get("base"), str) else None
    targets = [timeframes.parse(t) for t in (body.get("targets") or []) if isinstance(t, str)]
    if not symbols or base is None or not targets or None in targets:
        raise StudyError("parametro_invalido", "Informe ativos, o timeframe de origem e os timeframes a montar.")
    start, end = _day(body.get("start")), _day(body.get("end"), end_of_day=True)
    try:
        for target in targets:
            service.check_pair(base, target)
    except ValueError as error:
        raise StudyError("resample_recusado", str(error))
    if not _RESAMPLING.acquire(blocking=False):
        raise StudyError("resample_em_andamento", "Já há um resample em andamento; aguarde.", 409)
    try:
        done, failed = [], []
        for symbol in symbols:
            try:
                done += service.resample_symbol(db, symbol, base, targets, start, end)
            except (ValueError, RuntimeError) as error:
                failed.append({"symbol": symbol, "error": str(error)})
    finally:
        _RESAMPLING.release()
    return _jsonable({"resampled": done, "failed": failed})


def _day(text, *, end_of_day=False):
    """Como ``_parse_date`` da CLI: AAAA-MM-DD; o fim vai até 23:59:59 do dia."""
    if not text:
        return None
    try:
        day = datetime.strptime(str(text), "%Y-%m-%d")
    except ValueError:
        raise StudyError("parametro_invalido", f"Data inválida: {text} (use AAAA-MM-DD).")
    return day.replace(hour=23, minute=59, second=59) if end_of_day else day


def _filter(start, end):
    """Intervalo de datas validado sobre ``time`` no formato do exemplo do Tk; nunca texto SQL do navegador."""
    begin, finish = _day(start), _day(end, end_of_day=True)
    parts = []
    if begin is not None:
        parts.append(f"time >= '{begin:%Y-%m-%d %H:%M:%S}'")
    if finish is not None:
        parts.append(f"time <= '{finish:%Y-%m-%d %H:%M:%S}'")
    if begin is not None and finish is not None and begin > finish:
        raise StudyError("parametro_invalido", "Início depois do fim.")
    return " AND ".join(parts) or None


def _workdir() -> Path:
    """Pasta temporária privada dentro de exports/ (destino padrão do DataExporter, em disco; /tmp pode ser RAM)."""
    from mt5_extracao.bootstrap import paths
    root = paths.PROJECT_ROOT / "exports"
    root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=".mt5p-download-", dir=root))


def export(db, table: str, fmt: str, *, start=None, end=None) -> dict:
    """``mt5x export`` / Exportar do Tk para um arquivo temporário; o chamador entrega e apaga a pasta."""
    from mt5_extracao.data_exporter import DataExporter
    from mt5_extracao.error_handler import ExportError
    table = _table(db, table)
    ext = FORMATS.get(fmt)
    if ext is None:
        raise StudyError("parametro_invalido", "Formato: csv, excel, parquet ou duckdb.")
    filters = _filter(start, end)
    folder = _workdir()
    target = folder / f"{table}.{ext}"
    exporter = DataExporter(db)
    try:
        if ext == "csv":
            path = exporter.export_to_csv(table, caminho_arquivo=target, filtros=filters, adicionar_timestamp=False)
        elif ext == "xlsx":
            path = exporter.export_to_excel(table, caminho_arquivo=target, filtros=filters, adicionar_timestamp=False)
        elif ext == "parquet":
            path = exporter.export_to_parquet(table, caminho_arquivo=target, filtros=filters, adicionar_timestamp=False)
        else:
            path = exporter.export_to_duckdb([table], caminho_arquivo=target, filtros=filters)
    except (ExportError, ValueError) as error:
        shutil.rmtree(folder, ignore_errors=True)
        raise StudyError("exportacao_recusada", str(error))
    if not path:
        shutil.rmtree(folder, ignore_errors=True)
        raise StudyError("sem_dados", "Nada exportado: tabela vazia ou sem barras no intervalo.", 404)
    return {"path": str(path), "filename": Path(path).name, "folder": str(folder)}


def export_many(db, names, fmt: str, *, start=None, end=None) -> dict:
    """Exportar Múltiplas Tabelas do Tk: um .xlsx (uma aba por tabela), CSV em .zip com index.json, ou um .duckdb."""
    from mt5_extracao.data_exporter import DataExporter
    from mt5_extracao.error_handler import ExportError
    if not isinstance(names, list) or not names or len(names) > MAX_TABLES:
        raise StudyError("parametro_invalido", f"Escolha de 1 a {MAX_TABLES} tabelas.")
    if fmt not in MULTI_FORMATS:
        raise StudyError("parametro_invalido", "Formato: xlsx, csv ou duckdb.")
    chosen = [_table(db, str(name)) for name in dict.fromkeys(names)]
    filters = _filter(start, end)
    folder = _workdir()
    exporter = DataExporter(db)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    try:
        if fmt == "duckdb":
            path = exporter.export_to_duckdb(chosen, caminho_arquivo=folder / f"mt5_dados_{stamp}.duckdb", filtros=filters)
        else:
            path = exporter.export_multiple_tables({name: filters for name in chosen},
                                                   caminho_arquivo=folder / f"multi_export_{stamp}.{fmt}", formato=fmt)
            if fmt == "csv":                       # uma pasta export_<data>/ com os CSV e o index.json
                path = shutil.make_archive(str(folder / Path(path).name), "zip", root_dir=path)
    except (ExportError, ValueError) as error:
        shutil.rmtree(folder, ignore_errors=True)
        raise StudyError("exportacao_recusada", str(error))
    if not path:
        shutil.rmtree(folder, ignore_errors=True)
        raise StudyError("sem_dados", "Nada exportado.", 404)
    return {"path": str(path), "filename": Path(path).name, "folder": str(folder)}
