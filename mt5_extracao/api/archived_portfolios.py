"""Consulta explícita de carteiras arquivadas. Nenhum caminho vem do navegador ou do recibo."""
import codecs
import hashlib
import json
from pathlib import Path
import re

from sqlalchemy import inspect, text

from ..laboratory import portfolio_attribution as attribution, portfolio_journal
from ..laboratory.ultra_platform import compare_report
from ..presets import STRATEGY_EXPERT
from ..robots import mql, mt5_tools, parity
from .archived_campaigns import PASSES, _many
from .studies import StudyError
from .ultra_replay import replay, strict_json

SCHEMA = "mt5x-carteira-campeoes-nativa/1"
MAX_BYTES = 16 * 1024 * 1024
MAX_ROWS = 50000
STRATEGIES = {**STRATEGY_EXPERT, "pullback": "mql5:hdk_pullback"}


def _check(condition):
    if not condition:
        raise ValueError("Arquivo ou vínculo inconsistente.")


def _regular(path, limit=MAX_BYTES):
    _check(path.is_absolute() and not path.is_symlink() and path.is_file()
           and path.resolve(strict=True) == path and 0 < path.stat().st_size <= limit)
    return path


def _read_artifacts(saved):
    key = saved["pass_id"].split("-conclusao-", 1)[0]
    _check(saved["schema"] == SCHEMA and saved["status"] == "aprovado" and
           saved["receipt_status"] == "portfolio_matches" and re.fullmatch("[a-f0-9]{32}", key))
    path = _regular(Path(saved["receipt_path"]), 4 * 1024 * 1024)
    output = path.parent if path.parent.name != "reconciled" else path.parent.parent
    _check(path.name == "receipt.json" and output.name == key and output.parent.name == "tester")
    receipt = strict_json(path.read_bytes())
    view = replay(receipt)
    comp = receipt["comparison"]
    plan = receipt["preset"]["policy"]
    _check(receipt["attempt"] == key and plan["source"] == saved["source"] and
           saved["plan_sha256"] == plan["plan_sha256"] and plan["identity"] == saved["identity"]
           and receipt["manifest_hash"] == saved["snapshot_sha256"] and view["symbol"] == saved["symbol"]
           and all(row["inputs_checked"] for row in view["attribution"]) and
           view["blocked"] == saved["blocked_entries"] and
           sum(owner["entries"] for owner in comp["owners"]) == saved["filled_entries"])
    _check(len(saved["owners"]) == len(comp["owners"]))
    for recorded, observed in zip(saved["owners"], comp["owners"]):
        _check(all(observed[field] == recorded[field] for field in
                   ("key", "magic", "entries", "refused", "evaluated_bars", "signal_bars")))
    html = None
    for filename, fingerprint in (("UltraMarketPortfolio.mq5", "source_sha256"),
                                  ("UltraMarketPortfolio.ex5", "binary_sha256"), ("report.htm", "report_sha256")):
        body = _regular(output / filename).read_bytes()
        _check(hashlib.sha256(body).hexdigest() == saved[fingerprint] == receipt[fingerprint])
        if filename == "report.htm":
            html = body.decode("utf-16" if body[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig")
    _check(strict_json(_regular(output / "preset-frozen.json").read_bytes()) == receipt["preset"])
    report = compare_report({"specification": comp["units"]},
                            {"cycles": [{"deals": comp["deals"]}],
                             "platform_account": {"symbol": plan["symbol"], "cash": plan["deposit_cents"]},
                             "platform_final": comp["final"]}, html)
    _check(report["status"] == "report_matches" and report == comp["report_comparison"])
    return receipt, view


def _saved(db, ident):
    with db.consistent_read() as conn:
        if not inspect(conn).has_table(PASSES):
            raise ValueError("Base sem passes de carteira.")
        row = conn.execute(text("SELECT result_json, identity, source FROM _champion_portfolio_passes "
                                "WHERE pass_id=:id AND status='aprovado'"), dict(id=ident)).mappings().one_or_none()
    _check(row is not None)
    saved = strict_json(row["result_json"])
    _check(saved["pass_id"] == ident and saved["identity"] == row["identity"] and saved["source"] == row["source"])
    return saved


def _costs(common, book):
    """Distingue arquivo ausente de evidência contraditória. Permite a conferência líquida sem CSV."""
    m = book["metrics"]
    if common is None or not m.get("trades_csv"):
        return None
    path = Path(m["trades_csv"])
    if path.parent != common or not path.is_file():
        return None
    match = re.fullmatch(r"mt5x_session_([0-9a-f]{32})_trades\.csv", path.name)
    _check(match is not None and m.get("native_profile_isolated") is True)
    artifact = m["artifact_id"]
    _check(re.fullmatch(re.escape(book["run_id"]) + "_[0-9a-f]{32}", artifact))
    report = _regular(Path(m["report"]))
    _check(report.name == f"mt5x_{artifact}.htm" and report.parent.name == match[1] and
           report.parent.parent.name == "mt5x_sessions")
    _check(hashlib.sha256(mql.read_text(report).encode()).hexdigest() == m["data_quality"]["report_sha256"])
    return attribution.csv_costs(parity.read_trade_export(_regular(path)))


def _journal(saved, receipt):
    folder = Path(saved["receipt_path"]).parent
    if folder.name == "reconciled":
        path = folder / "journal-completo.log"
    else:
        port = receipt["tester_port"]
        _check(type(port) is int and 0 < port < 65536)
        files = list((folder / "logs" / "Tester" / f"Agent-127.0.0.1-{port}" / "logs").glob("*.log"))
        _check(len(files) == 1 and re.fullmatch(r"[0-9]{8}\.log", files[0].name))
        path = files[0]
    # A cópia da sessão pode ter sido movida. O nome absoluto gravado pelo MT5 não é uma autorização de leitura.
    digest = hashlib.sha256()
    with _regular(path, 128 * 1024 * 1024).open("rb") as stream:
        decoder = None
        pending = ""
        while True:
            chunk = stream.read(65536)
            if decoder is None:
                encoding = "utf-16" if chunk[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig"
                decoder = codecs.getincrementaldecoder(encoding)()
            digest.update(chunk)
            block = pending + decoder.decode(chunk, final=not chunk)
            if not chunk:
                if block:
                    yield block
                break
            *rows, pending = block.split("\n")
            _check(len(pending) < 1048576)
            yield from rows
    _check(digest.hexdigest() == receipt["journal_sha256"])


def _books(db, config, plan):
    routes = {route["run_id"]: route for route in plan["routes"]}
    _check(all(re.fullmatch("[0-9a-f]{32}", key) for key in routes))
    with db.consistent_read() as conn:
        if not all(inspect(conn).has_table(k) for k in ("_robot_runs", "_trade_ledger")):
            raise ValueError("Faltam livros desta campanha.")
        query = ("SELECT run_id, robot_key, source, symbol, timeframe, data_start, data_end, metrics_json "
                 "FROM _robot_runs WHERE run_id IN :ids")
        books = {}
        for row in _many(conn, query, routes):
            book = dict(row)
            key = book["run_id"]
            _check(STRATEGIES[routes[key]["strategy"]] == book["robot_key"])
            m = book["metrics"] = json.loads(book.pop("metrics_json"))
            _check(m["tester_configuration"]["leverage"] == f"1:{int(plan['leverage'])}")
            _check(type(m["trades"]) is int and 0 <= m["trades"] <= MAX_ROWS)
            book["trades"] = []
            books[key] = book
        _check(books.keys() == routes.keys() and sum(b["metrics"]["trades"] for b in books.values()) <= MAX_ROWS)
        query = ("SELECT run_id, seq, entry_time, exit_time, volume, entry_price, exit_price, pnl, direction, completeness "
                 "FROM _trade_ledger WHERE run_id IN :ids ORDER BY run_id, seq LIMIT 50001")
        for i, row in enumerate(_many(conn, query, routes)):
            _check(i < MAX_ROWS)
            books[row["run_id"]]["trades"].append(dict(row))
    common = mt5_tools.common_files_dir(config)
    for book in books.values():
        book["costs"] = _costs(common, book)
    return books


def compare(config, db, ident, *, positions=False):
    try:
        saved = _saved(db, ident)
        receipt, view = _read_artifacts(saved)
        detail = attribution.attribute(receipt, _books(db, config, receipt["preset"]["policy"]))
        _check(detail["study"] == attribution.cents(saved["study_net"]) and
               detail["native"] == attribution.cents(saved["net"]) and
               detail["delta"] == attribution.cents(saved["study_gap"]))
        portfolio_journal.associate(receipt, detail, _journal(saved, receipt))
        if positions:
            return dict(detail, id=ident, preset_sha256=view["sha"], binary_sha256=saved["binary_sha256"],
                        currency=view["currency"], volume_step=receipt["comparison"]["units"]["volume_step"])
        detail.pop("positions")
        return dict(view, difference=detail, id=ident, binary_sha256=saved["binary_sha256"])
    except (ValueError, KeyError, TypeError, OSError, RecursionError, ArithmeticError, AttributeError, IndexError) as error:
        raise StudyError("passe_incompativel",
                         "A prova de origem, relatório ou livros desta carteira está incompleta ou divergente. "
                         "Preserve os originais para conferência.", 409) from error
