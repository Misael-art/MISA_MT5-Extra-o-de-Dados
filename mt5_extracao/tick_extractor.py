"""
Extração de ticks (bid/ask/last) por blocos, com retomada.

    extractor = TickExtractor(connector, db_manager)
    resultado = extractor.extract("WIN$N", datetime(2024, 1, 2), datetime(2024, 1, 31))

- Blocos de chunk_hours (padrão 24 h) gravados assim que chegam, na tabela <símbolo>_ticks
  (chave time_msc + seq; ver DatabaseManager.save_ticks).
- Cada bloco é registrado em _extraction_log ('ok', 'empty' ou 'failed'); numa nova execução os
  blocos concluídos são pulados e só os que falharam são buscados de novo.
- Blocos consecutivos compartilham a borda (o MT5 recebe segundos inteiros pela ponte); a chave
  primária evita duplicatas.
"""
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

log = logging.getLogger(__name__)

TICKS_TIMEFRAME = "ticks"   # compõe o nome da tabela: win_n_ticks


def _epoch_ms(when):
    return int(when.replace(tzinfo=timezone.utc).timestamp()) * 1000


class _TickWindow:
    """Uma janela no relógio da série, fechada à esquerda. Cada minuto inclui os empates na ordem recebida."""

    def __init__(self, extractor, symbol, table, a, b):
        self.db = extractor.db
        self.symbol, self.table = symbol, table
        self.start, self.last = a, b - timedelta(milliseconds=1)
        self.verify = extractor.connector.verify
        self.server = extractor.connector.account[1]
        self.bounds = {"lo": _epoch_ms(a), "hi": _epoch_ms(b)}
        self.filter = f'FROM "{table}" WHERE time_msc>=:lo AND time_msc<:hi'
        self.evidence = None

    def provenance(self, conn):
        from mt5_extracao.analytics import datasets
        origin = datasets.identity(self.db, connection=conn)
        if origin["provider"] != "mt5" or origin["server"] != self.server:
            raise ValueError("A base não corresponde à origem do terminal. Revise o servidor antes de retomar.")
        return dict(provider="mt5", server=self.server, clock_basis="mt5_raw_clock", protected_v1=self.bounds)

    def count(self, conn):
        from sqlalchemy import inspect, text
        if not inspect(conn).has_table(self.table):
            return 0
        return int(conn.execute(text("SELECT count(*) " + self.filter), self.bounds).scalar_one())

    def _match(self, conn, expected):
        import pandas as pd
        from sqlalchemy import text
        from mt5_extracao.analytics import data_eligibility as quality

        saved = pd.read_sql_query(text(f"SELECT {', '.join(self.db.TICK_FIELDS)} {self.filter} "
                                       "ORDER BY time_msc,seq"), conn, params=self.bounds)
        stamp = self.db._to_storage(pd.to_datetime(saved.time_msc, unit="ms")).dt.strftime(self.db._TIME_FMT)
        if (saved["time"].tolist() != stamp.tolist() or
                saved.seq.tolist() != saved.groupby("time_msc").cumcount().tolist() or
                quality.acquisition(saved, "ticks")["minute_proofs"] != expected["minute_proofs"]):
            raise ValueError("Ticks diferentes na base para o mesmo intervalo. Conservei a versão anterior.")

    def checkpoint(self):
        import json
        from sqlalchemy import text
        with self.db.engine.connect() as conn:
            row = conn.execute(text("SELECT rows, quality_json FROM _extraction_log WHERE table_name=:t "
                                    "AND block_start=:a AND block_end=:z AND status='ok'"),
                               dict(t=self.table, a=self.start.strftime(self.db._TIME_FMT),
                                    z=self.last.strftime(self.db._TIME_FMT))).first()
            if not row or not row[1]:
                return 0
            receipt = json.loads(row[1])
            if "protected_v1" not in receipt:
                return 0
            if (any(receipt.get(k) != v for k, v in self.provenance(conn).items())
                    or receipt.get("symbol") != self.symbol):
                raise ValueError("Origem ou horário do bloco salvo divergente. Confira a base antes de retomar.")
            self._match(conn, receipt)
            count = sum(x["rows"] for x in receipt["minute_proofs"])
            if not count or count != row[0] or receipt.get("origin") != "observed":
                raise ValueError("Prova de ticks divergente no bloco salvo.")
            return count

    def confirm(self, conn):
        count = sum(x["rows"] for x in self.evidence["minute_proofs"])
        if count:
            self._match(conn, self.evidence)
        elif self.count(conn):
            raise ValueError("A leitura vazia diverge dos ticks salvos. Conferir o histórico no terminal.")
        self.verify()
        self.db.record_block(self.table, self.start, self.last, count, "ok" if count else "empty", "mt5",
                             quality=dict(self.evidence, **self.provenance(conn)), transaction=conn)


class TickExtractor:
    def __init__(self, connector, db_manager, chunk_hours: int = 24, max_retries: int = 3,
                 retry_delay: float = 1.0):
        self.connector = connector
        self.db = db_manager
        self.chunk = timedelta(hours=max(1, int(chunk_hours)))
        self.max_retries = max_retries
        self.retry_delay = retry_delay

    def table_name(self, symbol: str) -> str:
        return self.db.get_table_name_for_symbol(symbol, TICKS_TIMEFRAME)

    def _blocks(self, start: datetime, end: datetime):
        cur = start
        while cur < end:
            block_end = min(cur + self.chunk, end)
            yield cur, block_end
            cur = block_end

    def _fetch(self, symbol, a, b):
        delay = self.retry_delay
        for attempt in range(1, self.max_retries + 1):
            df = self.connector.get_ticks_range(symbol, a, b)
            if df is not None:
                return df
            log.warning(f"[{symbol}] ticks {a:%Y-%m-%d %H:%M}–{b:%H:%M}: tentativa {attempt}/{self.max_retries} falhou")
            if attempt < self.max_retries:
                time.sleep(delay)
                delay *= 2
        return None

    def extract(self, symbol: str, start: datetime, end: datetime, overwrite: bool = False,
                progress: Optional[Callable[[int, str], None]] = None, *, protected=False) -> dict:
        """Retorna {'ok', 'empty', 'failed', 'skipped', 'rows'} (contagem de blocos e de ticks gravados)."""
        if end <= start:
            raise ValueError("a data final deve ser posterior à inicial")
        table = self.table_name(symbol)
        if protected and (overwrite or any(x.tzinfo or x.microsecond or x.second for x in (start, end))):
            raise ValueError("Use minutos inteiros no relógio do servidor e preserve o histórico.")
        done = set() if overwrite or protected else self.db.completed_blocks(table)
        total = (end - start) // self.chunk + int(bool((end - start) % self.chunk))
        result = {"ok": 0, "empty": 0, "failed": 0, "skipped": 0, "rows": 0}
        if protected:
            result.update(verified=0, blocks=total)
        for i, (a, b) in enumerate(self._blocks(start, end), 1):
            pct = int(100 * i / total)
            if protected:
                self.connector.verify()
                window = _TickWindow(self, symbol, table, a, b)
                saved = window.checkpoint()
                if saved:
                    result["verified"] += saved
                    result["skipped"] += 1
                    if progress:
                        progress(pct, f"{symbol} · {i}/{total} · {saved} ticks reconferidos")
                    continue
            if (a, b) in done:
                result["skipped"] += 1
                continue
            df = self._fetch(symbol, a, b)
            if protected:
                from mt5_extracao.analytics import data_eligibility as quality
                if df is None:
                    raise ValueError(f"Falha ao ler ticks em {a:%d/%m/%Y %H:%M}. Repita o pedido para retomar.")
                self.connector.verify()
                window.evidence = quality.acquisition(df, "ticks", symbol=symbol, origin="observed",
                                                       received_at=datetime.now(timezone.utc).isoformat())
                added = self.db.save_ticks(table, df, protected=window)
                result["rows"] += added
                result["verified"] += len(df)
                result["empty" if df.empty else "ok"] += 1
                msg = f"{symbol} · {i}/{total} · {a:%d/%m %H:%M} · {added} ticks novos"
            elif df is None:
                self.db.record_block(table, a, b, 0, "failed", "mt5")
                result["failed"] += 1
                msg = f"{symbol}: falha nos ticks de {a:%Y-%m-%d %H:%M} (será tentado de novo na próxima execução)"
            elif df.empty:
                self.db.record_block(table, a, b, 0, "empty", "mt5")
                result["empty"] += 1
                msg = f"{symbol}: sem ticks em {a:%Y-%m-%d %H:%M}"
            else:
                from mt5_extracao.analytics import data_eligibility as quality
                evidence = quality.acquisition(df, "ticks", origin=quality.provider_origin(self.connector, symbol),
                                               received_at=datetime.now(timezone.utc).isoformat(), symbol=symbol)
                rows = self.db.save_ticks(table, df)
                self.db.record_block(table, a, b, rows, "ok", "mt5", quality=evidence)
                result["ok"] += 1
                result["rows"] += rows
                msg = f"{symbol}: {rows} ticks em {a:%Y-%m-%d %H:%M}"
            log.info(msg)
            if progress:
                progress(pct, msg)
        return result
