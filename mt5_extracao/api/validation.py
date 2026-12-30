"""Validar e comparar no MT5 Plus: triagem A/B/C pelos serviços de ``strategies.research`` (CLI e Tk).

Triagem (Filtros A e B) e relatório só leem. A validação (Filtro C: walk-forward, robustez ±20 % e Monte Carlo)
grava o veredito em ``_strategy_validation`` exatamente como ``mt5x validate`` e o diálogo do Tk; roda em segundo
plano, uma por vez, e o cancelamento vale entre combinações (as já validadas ficam gravadas, como na CLI
interrompida). O executor também recebe validações por ensaio e a solicitação exclusiva do
Tester DEMO pela rota específica, sem ativar presets ou enviar ordens a contas.
"""
import logging
import secrets
import threading
import time
from typing import List, Optional

from .studies import StudyError

log = logging.getLogger(__name__)

MAX_JOBS = 8
MAX_SYMBOLS = 200


def _jsonable(value):
    # Mesmo conversor da saída --json da CLI: a paridade é comparada byte a byte.
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _tf(timeframe):
    from mt5_extracao import timeframes
    tf = timeframes.parse(timeframe) if isinstance(timeframe, str) else None
    if tf is None:
        raise StudyError("parametro_invalido", "Timeframe inválido.")
    return tf


def _symbols(db, tf, symbols, keys=None) -> List[str]:
    """Como ``_research_symbols`` da CLI: lista explícita ou todos os símbolos com dados no timeframe."""
    from mt5_extracao.strategies import research
    if isinstance(symbols, str):
        symbols = symbols.split(",")
    chosen = [s.strip() for s in (symbols or []) if isinstance(s, str) and s.strip()]
    if len(chosen) > MAX_SYMBOLS:
        raise StudyError("parametro_invalido", f"No máximo {MAX_SYMBOLS} símbolos por pedido.")
    if chosen:
        return list(dict.fromkeys(chosen))
    found = research.validation_symbols(db, tf, keys) if keys else research.symbols_with_data(db, tf)
    if not found:
        raise StudyError("sem_dados", f"Nenhum símbolo com dados em {tf.name}. Extraia dados primeiro.", 404)
    return found


def _keys(strategies) -> List[str]:
    from mt5_extracao.strategies import parse_keys
    text = ",".join(s for s in strategies if isinstance(s, str)) if isinstance(strategies, list) else (strategies or "")
    if not isinstance(text, str):
        raise StudyError("parametro_invalido", "Estratégias inválidas.")
    try:
        keys = list(dict.fromkeys(parse_keys(text, include_pairs=True)))
        if not keys:
            raise ValueError("Selecione uma estratégia.")
        return keys
    except (KeyError, ValueError) as error:
        raise StudyError("parametro_invalido", str(error).strip("\"'"))


def options(db, timeframe: str = "") -> dict:
    """Estratégias do REGISTRY, timeframes principais e símbolos com dados no timeframe pedido."""
    from mt5_extracao import timeframes
    from mt5_extracao.strategies import BACKTEST_REGISTRY, research
    tf = _tf(timeframe) if timeframe else None
    return {"timeframes": [t.name for t in timeframes.MAIN],
            "strategies": [{"key": key, "name": cls.info.name, "regime": cls.info.regime,
                            "timeframes": list(cls.info.timeframes), "summary": cls.info.summary}
                           for key, cls in BACKTEST_REGISTRY.items()],
            "symbols": research.validation_symbols(db, tf, BACKTEST_REGISTRY) if tf else []}


def screen(config, db, timeframe: str, symbols=None) -> dict:
    """``mt5x screen``: Filtros A e B (aptidão, regime, estratégia sugerida, score) e o veredito C gravado."""
    from mt5_extracao.strategies import research
    tf = _tf(timeframe)
    rows, missing = research.run_screen(db, _symbols(db, tf, symbols), tf, config)
    return _jsonable({"timeframe": tf.name, "rows": rows, "missing": missing})


def verdicts(db, timeframe: str, symbols=None) -> dict:
    """Vereditos do Filtro C gravados (os mesmos que a triagem, o relatório e os cards de robô leem)."""
    from mt5_extracao.strategies import validation
    tf = _tf(timeframe)
    chosen = _symbols(db, tf, symbols) if symbols else None
    frame = validation.load_validations(db, chosen, tf.name)
    return _jsonable({"timeframe": tf.name, "items": frame.to_dict("records")})


def verdict_detail(db, timeframe: str, symbol: str, strategy: str) -> dict:
    from mt5_extracao.strategies import validation
    tf = _tf(timeframe)
    frame = validation.load_validations(db, [symbol], tf.name, include_result=True)
    frame = frame[frame["strategy"] == strategy]
    if frame.empty:
        raise StudyError("veredito_ausente", "Sem veredito gravado para esta combinação.", 404)
    return _jsonable(frame.iloc[0].to_dict())


def report(config, db, timeframe: str, symbols=None) -> dict:
    """``mt5x report`` sem gravar em exports/: o HTML vai como download."""
    from mt5_extracao.strategies import research
    tf = _tf(timeframe)
    from mt5_extracao.strategies import BACKTEST_REGISTRY
    html, _rows, missing = research.report_html(db, _symbols(db, tf, symbols, BACKTEST_REGISTRY), tf, config)
    return {"html": html, "missing": missing, "filename": f"relatorio_estrategias_{tf.name}_{time.strftime('%Y%m%d_%H%M')}.html"}


class Cancelled(RuntimeError):
    pass


class ValidationJobs:
    """Uma validação por vez (trabalho pesado do host): outra só começa quando a atual termina ou é cancelada."""

    def __init__(self):
        self._lock = threading.Lock()
        self._jobs: dict = {}

    def submit(self, ctx, body, *, native=False) -> dict:
        body = body if isinstance(body, dict) else {}
        db = ctx.db
        if db is None:
            raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
        if native:
            if body.get("action") == "comparison_pending":
                from .comparison_native import parse
            elif body.get("action") in ("ultra_tester","ultra_gradient","ultra_research_tester"):
                from .ultra_view import parse
            else:
                from .candidate_view import parse
            request = parse(body, native=True)
            tf, total = None, 1
        elif "action" in body:
            from .run_assessments import parse
            request = parse(body)
            tf, total = None, 1
        else:
            tf = _tf(body.get("timeframe"))
            keys = _keys(body.get("strategies"))
            symbols = _symbols(db, tf, body.get("symbols"), keys)
            request = {"timeframe": tf.name, "symbols": symbols, "strategies": keys}
            total = len(symbols) * len(keys)
        with self._lock:
            busy = next((j for j in self._jobs.values() if j["state"] in ("na_fila", "executando")), None)
            if busy is not None:
                raise StudyError("validacao_em_andamento", "Já há uma validação em andamento; aguarde ou cancele-a.", 409)
            job = {"job_id": secrets.token_hex(8), "state": "na_fila", "stage": "na_fila", "request": request,
                   "created": time.monotonic(), "cancel": threading.Event(), "current": 0,
                   "total": total, "result": None, "error": None}
            self._jobs[job["job_id"]] = job
            finished = [k for k, v in sorted(self._jobs.items(), key=lambda kv: kv[1]["created"])
                        if v["state"] not in ("na_fila", "executando")]
            for key in finished[:-MAX_JOBS]:
                self._jobs.pop(key, None)
        threading.Thread(target=self._run, args=(ctx, job, tf), name=f"mt5p-validacao-{job['job_id']}",
                         daemon=True).start()
        return self.public(job)

    def _run(self, ctx, job, tf):
        from mt5_extracao.strategies import research
        job["state"] = "executando"
        started = time.monotonic()
        request = job["request"]

        def progress(message: str):
            if job["cancel"].is_set():
                raise Cancelled("Validação cancelada; as combinações já validadas ficaram gravadas.")
            if message.startswith("Validando "):
                job["current"] += 1        # anunciada antes de cada combinação
            job["stage"] = message

        try:
            db = ctx.db
            if db is None:
                raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
            if "action" in request:
                from .run_assessments import execute
                def check():
                    if job["cancel"].is_set():
                        raise Cancelled("Conferência interrompida. Consulte as evidências já gravadas.")
                job["result"] = _jsonable(execute(ctx, request, check=check, progress=progress))
                job["current"] = 1
            else:
                found, missing = research.run_validation(db, request["symbols"], tf, request["strategies"], ctx.config,
                                                         progress=progress)
                job["result"] = _jsonable({"timeframe": tf.name, "approved": sum(1 for v in found if v["approved"]),
                                           "missing": missing,
                                           "verdicts": [research.public_verdict(v) for v in found]})
            ctx.invalidate_results()
            job["state"] = "concluido"
        except Cancelled as error:
            job.update(state="cancelado", error={"state": "cancelado", "message": str(error)})
        except StudyError as error:
            job.update(state="erro", error=error.payload())
        except ValueError as error:
            job.update(state="erro", error={"state": "incompativel", "message": str(error)})
        except Exception as error:                       # falha inesperada não derruba a API
            log.exception("Validação do Filtro C falhou")
            job.update(state="erro", error={"state": "falha", "message": str(error)})
        job["elapsed_s"] = round(time.monotonic() - started, 3)
        if job["state"] != "concluido":
            job["stage"] = job["state"]
        task = request.get("action") or f"Filtro C {request['timeframe']}"
        ctx.events.add("validacao", f"{task}: {job['state']} "
                                    f"({job['current']}/{job['total']} combinação(ões), {job['elapsed_s']} s).")

    def get(self, job_id: str) -> Optional[dict]:
        with self._lock:
            return self._jobs.get(job_id)

    def items(self) -> list:
        with self._lock:
            return list(self._jobs.values())

    def cancel(self, job_id: str) -> Optional[dict]:
        job = self.get(job_id)
        if job is not None and job["state"] in ("na_fila", "executando"):
            job["cancel"].set()
        return job

    @staticmethod
    def public(job: dict) -> dict:
        data = {k: job.get(k) for k in ("job_id", "state", "stage", "request", "current", "total", "elapsed_s", "error")}
        if "document" in data["request"]:
            data["request"] = {k:v for k,v in data["request"].items() if k != "document"}
        if job["state"] == "concluido":
            data["result"] = job["result"]
        return data
