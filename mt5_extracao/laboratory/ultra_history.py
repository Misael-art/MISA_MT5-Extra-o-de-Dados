"""Conferência de uma janela da fita DEMO histórica em base de ensaio vazia."""
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path

import numpy as np
import pandas as pd

from ..analytics import datasets
from ..experiments.schema import digest
from . import ultra_market as market

DAY = 86400000
MAX_FILE = 32 * 1024**2


def _require(valid):
    if not valid:
        raise ValueError("Janela, origem, ordem ou conteúdo da fita DEMO incompatível.")


def interval(folder, symbol, start, end):
    path = Path(folder) / "manifest.json"
    _require(path.is_file() and not path.is_symlink() and path.stat().st_size <= MAX_FILE)
    doc = json.loads(path.read_text(encoding="utf-8"))
    signature = doc.pop("manifest_hash")
    source, clock, account = doc["source"], doc["time"], doc["account"]
    _require(digest(doc) == signature and doc["schema"] == "mt5x-ultra-market/1" and
             doc["symbol"] == symbol and source["mode"] == "demo" and source["server"] and
             source["provider"] == "mt5" and source["origin"] == "observed_broker_ticks" and
             source["copy_mode"] == "COPY_TICKS_ALL" and account["currency_digits"] == account["margin_mode"] == 2
             and clock["basis"] == "mt5_raw_clock" and start % DAY == end % DAY == 0
             and clock["start_msc"] <= start < end <= clock["end_msc"])
    blocks = [r for r in doc["blocks"] if r["start_msc"] < end and r["end_msc"] > start]
    cursor = start
    for row in blocks:
        a,b = row["start_msc"], row["end_msc"]
        _require(a == cursor < b <= end and a % 1000 == b % 1000 == 0 and
                 row["file"] == f"{a//1000}-{b//1000}.csv" and row["rows"] >= 0)
        cursor = b
    _require(cursor == end and any(b["rows"] for b in blocks))
    return dict(source=source, account=account, contract=doc["contract"], blocks=blocks,
                start=start, end=end, symbol=symbol, original=signature, economic_approval=False,
                activation_authorized=False, purpose="diagnostic_only")


def ticks(folder, window, check):
    """Verifica os mesmos bytes que serão consumidos, inclusive os empates de horário."""
    tick = window["contract"]["current"]["trade_tick_size"]
    for part in window["blocks"]:
        check()
        file = Path(folder) / part["file"]
        _require(file.is_file() and not file.is_symlink() and file.stat().st_size <= MAX_FILE)
        raw = file.read_bytes()
        _require(sha256(raw).hexdigest() == part["sha256"])
        frame = pd.read_csv(BytesIO(raw), float_precision="round_trip")
        _require(set(frame.columns) == set(market.STORED.names) and len(frame) == part["rows"])
        if not len(frame):
            continue
        for field in market.STORED.names:
            if market.STORED[field].kind == "i":
                _require(frame[field].dtype == np.dtype("int64"))
        block = np.fromiter(frame[list(market.STORED.names)].itertuples(index=False,name=None), dtype=market.STORED, count=len(frame))
        market._check_rows(block, -1, -1, tick)
        _require(part["start_msc"] <= int(block["time_msc"][0]) == part["first_msc"] and
                 int(block["time_msc"][-1]) == part["last_msc"] < part["end_msc"])
        yield frame


def import_diagnostic(db, folder, symbol, start, end, *, check):
    """Importa apenas para uma base de QA nova. A indicação de vigência permanece a da origem."""
    window = interval(folder, symbol, start, end)
    if db.find_table_for_symbol(symbol, "ticks"):
        raise ValueError("Use uma base isolada sem ticks do ativo. Preserve qualquer leitura anterior.")
    datasets.declare_source(db, dict(provider="mt5", server=window["source"]["server"]))
    table = db.get_table_name_for_symbol(symbol, "ticks")
    rows, stream = 0, sha256()
    for frame in ticks(folder, window, check):
        binary = np.empty(len(frame), dtype=market.TICK)
        for name in market.FIELDS:
            binary[name] = frame[name]
        stream.update(binary.tobytes())
        _require(db.save_ticks(table, frame) == len(frame))
        rows += len(frame)
    window.update(rows=rows,tick_sha256=stream.hexdigest())
    return dict(window,signature=digest(window))


def local_window(db, observed, symbol, start, end, check):
    """Vincula um dia da base existente ao servidor DEMO e à ordem exata dos ticks."""
    from sqlalchemy import text
    _require(observed["source"]["mode"]=="demo" and start%DAY==0 and end-start==DAY)
    plan=dict(symbol=symbol,start_msc=start,end_msc=end,
              basis=dict(terms=dict(server=observed["source"]["server"])))
    stream=sha256()
    n=0
    with db.consistent_read() as conn:
        origin,source,params,count=market._local(conn,db,plan)
        query=text("SELECT "+",".join(market.FIELDS)+source+" ORDER BY time_msc,seq")
        data=conn.execution_options(stream_results=True).execute(query,params)
        while block:=data.fetchmany(market.CHUNK):
            check()
            binary=np.fromiter(map(tuple,block),dtype=market.TICK,count=len(block))
            stream.update(binary.tobytes())
            n+=len(block)
    _require(n==count)
    window=dict(symbol=symbol,start=start,end=end,source=observed["source"],account=observed["account"],
                contract=observed["contract"],original=digest(origin),purpose="diagnostic_only",
                rows=n,tick_sha256=stream.hexdigest(),activation_authorized=False,economic_approval=False)
    return dict(window,signature=digest(window))
