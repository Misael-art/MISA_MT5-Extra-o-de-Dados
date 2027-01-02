"""Aplicação FastAPI do MT5 Plus: rotas de leitura, sessão e WebSocket por tópicos (§9.2, §13.4, §18.1.3).

Prévia sem negociação. A lista de ações de escrita fica no teste de contrato das rotas. A atualização incremental
lê barras fechadas pelo terminal e grava pelo extrator histórico do MT5 Extração. Conectar ao
terminal exige confirmação explícita (HTTP 428).
"""
from __future__ import annotations

import asyncio
import datetime as _dt
import hashlib
import json
import logging
import threading
import time
from pathlib import Path
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles

from mt5_extracao.api import session as session_mod
from mt5_extracao.api import topics as topics_mod

log = logging.getLogger(__name__)

WEB_DIR = Path(__file__).with_name("web")
CONNECT_CONFIRM = ("Conectar pode iniciar a ponte e abrir o terminal MetaTrader 5 no Wine. A conexão é somente "
                   "leitura: nenhuma ordem é enviada.")


class Hub:
    """Conexões WebSocket ativas e o relógio de ociosidade da API."""

    def __init__(self):
        self.clients = 0
        self.last_seen = time.monotonic()

    def enter(self):
        self.clients += 1
        self.last_seen = time.monotonic()

    def leave(self):
        self.clients = max(0, self.clients - 1)
        self.last_seen = time.monotonic()

    def idle_for(self) -> float:
        return 0.0 if self.clients else time.monotonic() - self.last_seen


def _digest(value) -> str:
    return hashlib.sha1(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def _poll_order(subscriptions, now, clock=time.monotonic):
    """Uma cotação prioritária por janela, sem concorrer pelo terminal.

    Um lote de históricos ou favoritos pode levar mais de um intervalo.
    Entre consultas indivisíveis, retomar a cotação vencida. Os demais
    tópicos preservam a ordem e o instante comum do ciclo (posições e ordens).
    """
    names = tuple(subscriptions)
    price = next((n for n in names if subscriptions[n][0].name == "quote"), None)
    if price:
        yield price, now
        # Se a própria leitura for lenta, evitar outra chamada imediata.
        resume = clock() + .005
    for name in names:
        if name == price:
            continue
        yield name, now
        if price:
            topic, _, _, checked, _ = subscriptions[price]
            instant = clock()
            if instant >= resume and instant - checked >= topic.interval_s:
                yield price, instant
                resume = clock() + .005


def _browser_ids(record):
    """Preserva o contrato numérico e acrescenta a grafia exata fora da faixa segura de JS."""
    if isinstance(record, list):
        return [_browser_ids(item) for item in record]
    if not isinstance(record, dict):
        return record
    result = dict(record)
    for key in ("login", "ticket", "position_id", "id", "magic", "order_ticket"):
        value = record.get(key)
        if type(value) is int and abs(value) >= 2**53:
            result[key + "_text"] = str(value)
    for key in ("deals", "magics", "magic", "revised_deals", "divergent_tickets"):
        values = record.get(key)
        if isinstance(values, list) and any(type(v) is int and abs(v) >= 2**53 for v in values):
            result[key + "_text"] = [str(v) for v in values]
    if record.get("field") in ("magic", "order_ticket", "position_id"):
        for key in ("current", "observed"):
            value = record.get(key)
            if type(value) is int and abs(value) >= 2**53:
                result[key + "_text"] = str(value)
    for key in ("account", "accounts", "fact_revisions", "pending_items", "revision", "revisions", "fields",
                "history", "impact", "operations", "incomplete", "open", "ranking", "last_attempt", "items",
                "curves_by_magic", "filters"):
        if key in record:
            result[key] = _browser_ids(record[key])
    return result


def create_app(ctx, guard: session_mod.SessionGuard, shutdown=None) -> FastAPI:
    app = FastAPI(title="MT5 Plus", version="0.1.0", docs_url=None, redoc_url=None, openapi_url="/api/openapi.json")
    from .sampler import Supervisor
    from mt5_extracao.backtest_progress import Registry, Stopped
    ctx.backtest_monitor = Registry()

    @app.exception_handler(Stopped)
    async def stopped_test(request, exc):
        return JSONResponse({"error": "Teste interrompido pelo monitor."}, status_code=409)

    app.state.sampler = Supervisor(ctx)
    hub = Hub()
    app.state.ctx, app.state.guard, app.state.hub = ctx, guard, hub

    # --- sessão e páginas ------------------------------------------------------------------------------

    @app.get("/entrar", include_in_schema=False)
    def entry_page():
        return FileResponse(WEB_DIR / "entrar.html", headers={"Cache-Control": "no-store"})

    @app.post("/api/session")
    async def open_session(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = {}
        if not guard.key_ok((body or {}).get("key")):
            ctx.events.add("sessão", "Chave recusada na abertura da janela.", "WARNING")
            return JSONResponse({"error": "Chave inválida. Abra o MT5 Plus pelo atalho."}, status_code=403)
        response = JSONResponse({"ok": True})
        response.set_cookie(session_mod.COOKIE, guard.key, httponly=True, samesite="strict", path="/")
        ctx.events.add("sessão", "Janela autenticada.")
        return response

    @app.get("/", include_in_schema=False)
    def index():
        return FileResponse(WEB_DIR / "index.html", headers={"Cache-Control": "no-store"})

    app.mount("/assets", StaticFiles(directory=str(WEB_DIR)), name="assets")

    # Módulos JS e CSS revalidam a cada carga (ETag): uma prévia nova não roda com módulos velhos do cache.
    @app.middleware("http")
    async def assets_revalidate(request: Request, call_next):
        response = await call_next(request)
        if request.url.path.startswith("/assets/"):
            response.headers["Cache-Control"] = "no-cache"
        return response

    # --- leitura ----------------------------------------------------------------------------------------

    @app.get("/api/health")
    def health():
        data = ctx.health()
        data.update({"ws_clients": hub.clients, "topics": len(topics_mod.TOPICS)})
        return data

    @app.get("/api/tokens")
    def tokens():
        return ctx.tokens()

    @app.get("/api/topics")
    def topics():
        return {"topics": topics_mod.catalog(), "classes": list(topics_mod.CLASSES)}

    @app.get("/api/capabilities")
    def capabilities():
        from mt5_extracao.capabilities import manifest
        return ctx.cached("manifest", 300, manifest.build)

    @app.get("/api/parity")
    def parity():
        from mt5_extracao.api import parity as parity_mod
        return ctx.cached("parity", 300, parity_mod.report)

    @app.get("/api/terminal")
    def terminal():
        return ctx.gateway.status()

    @app.post("/api/terminal/connect")
    async def connect(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = {}
        if not isinstance(body, dict) or set(body) - {"confirm", "action", "offset", "feed"}:
            return JSONResponse({"error": "Ação inválida."}, status_code=422)
        action = body.get("action", "connect")
        if "feed" in body and (action != "clock" or not isinstance(body["feed"], str) or not body["feed"]):
            return JSONResponse({"error": "Referência de conta inválida."}, status_code=422)
        messages = {"connect": CONNECT_CONFIRM,
                    "background": "Iniciar o MT5 em segundo plano para leitura? Sessões existentes serão preservadas. "
                                  "A tela privada não isola arquivos nem permissões. Nenhuma ordem será enviada.",
                    "show": "Mostrar o MT5 neste computador? Dados da conta podem ficar visíveis.",
                    "hide": "Ocultar a visualização sem encerrar o terminal?",
                    "clock": "Aplicar o fuso à leitura e à simulação desta conta até fechar a API? Confira o relógio do servidor."}
        if not isinstance(action, str) or action not in messages or ("offset" in body) != (action == "clock"):
            return JSONResponse({"error": "Modo inválido."}, status_code=422)
        if body.get("confirm") is not True:
            return JSONResponse({"error": messages[action], "confirm": action}, status_code=428)
        if action == "clock":
            value = body["offset"]
            if type(value) not in (float, int) or not -14 <= value <= 14 or (value*4) % 1:
                return JSONResponse({"error": "Informe UTC de −14 a +14 h em passos de 15 minutos."}, status_code=422)
            owner = await run_in_threadpool(ctx.gateway.account_identity)
            if not owner:
                return JSONResponse({"error": "Conecte uma conta antes de declarar o fuso."}, status_code=409)
            if "feed" in body:
                from .market_flow import feed_id
                if feed_id(owner) != body["feed"]:
                    return JSONResponse({"error": "A conta mudou. Confira a fonte antes de declarar o fuso."}, status_code=409)
            ctx.sim_clock = (owner, int(value*3600000))
            return {"offset": value}
        if action != "connect":
            from .backstage import control
            import subprocess
            try:
                return await run_in_threadpool(control, ctx, action)
            except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as error:
                return JSONResponse({"error": str(error) if type(error) is RuntimeError else
                                     "Confira a instalação e a posse da sessão privada."}, status_code=409)
        ctx.events.add("terminal", "Conexão ao terminal solicitada pela janela.")
        result = await run_in_threadpool(_connect, ctx)
        ctx.events.add("terminal", "Conectado." if result.get("connected") else
                       f"Conexão não concluída: {result.get('mode') or result.get('error', '')}",
                       "INFO" if result.get("connected") else "WARNING")
        return result

    @app.get("/api/instances")
    def instances(retry: bool = False):
        from .instances import registered
        db = ctx.retry_database() if retry else ctx.db
        return {"instances": ctx.instances() + registered(db), "registry_available": db is not None}

    @app.get("/api/instances/discovery")
    def discover_instances():
        from .instances import discover
        return discover()

    @app.post("/api/instances/registry")
    async def register_instance(request: Request):
        from sqlalchemy.exc import IntegrityError, SQLAlchemyError
        from .instances import Conflict, save
        body = await _body(request)
        if not isinstance(body, dict) or body.get("confirm") is not True:
            return JSONResponse({"error": "Confirme explicitamente o cadastro local."}, status_code=428)
        try:
            return await run_in_threadpool(save, ctx, body)
        except Conflict as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        except IntegrityError:
            return JSONResponse({"error": "Cadastro em conflito. Releia as instâncias."}, status_code=409)
        except (SQLAlchemyError, OSError):
            return JSONResponse({"error": "Não foi possível confirmar o cadastro."}, status_code=503)

    @app.get("/api/instances/{uid}/probe")
    def probe_instance(uid: str, revision: int = Query(..., ge=1)):
        from sqlalchemy.exc import SQLAlchemyError
        from .instance_probe import check
        from .instances import Conflict
        try:
            return check(ctx, uid, revision)
        except Conflict as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        except (SQLAlchemyError, OSError):
            return JSONResponse({"error": "Consulta temporariamente indisponível."}, status_code=503)

    @app.get("/api/account")
    def account():
        status = ctx.gateway.status()
        return {"state": status["state"], "message": status["message"], "account": status.get("account")}

    @app.get("/api/positions")
    def positions():
        rows = ctx.gateway.positions()
        return {"available": rows is not None, "items": rows or []}

    @app.get("/api/orders")
    def orders():
        rows = ctx.gateway.orders()
        return {"available": rows is not None, "items": rows or []}

    @app.get("/api/data/inventory")
    def inventory(fresh: bool = False):
        return ctx.inventory(fresh)

    @app.get("/api/chart/catalog")
    def chart_catalog(fresh: bool = False, training: bool = False):
        if training:
            from . import b3_training
            return b3_training.catalog(ctx._chart_indicators())
        return ctx.chart_catalog(fresh=fresh)

    @app.get("/api/chart/bars")
    def chart_bars(symbol: str = Query(..., min_length=1, max_length=64),
                   timeframe: str = Query("M5", max_length=4), count: int = Query(1000, ge=10, le=5000),
                   indicators: str = Query("", max_length=2000), source: str = Query("auto"),
                   closed_only: bool = Query(False), closed_revision: Optional[str] = Query(None, max_length=32),
                   date_from: str = Query("", max_length=10), date_to: str = Query("", max_length=10)):
        if source not in ("auto", "terminal", "base", "treino"):
            raise HTTPException(400, "Origem inválida.")
        ids = list(dict.fromkeys(item for item in indicators.split(",") if item))
        try:
            from .data_tools import _day
            window = dict(start=_day(date_from), end=_day(date_to, end_of_day=True)) if date_from or date_to else {}
            if closed_only:
                window["closed_only"] = True
                if closed_revision is not None:
                    window["closed_revision"] = closed_revision
            chart = ctx.chart(symbol, timeframe, count, ids, source, **window)
            # Na consulta em fluxo os estudos nativos e as barras já são JSON.
            # Serializar no worker, sem percorrer milhares de pontos no loop do WebSocket.
            if "closed_through" in chart:
                return JSONResponse(chart)
            return chart
        except (ValueError, LookupError) as error:
            raise HTTPException(404 if isinstance(error, LookupError) else 400, str(error))

    @app.get("/api/chart/book")
    def recorded_book(symbol: str = Query(..., min_length=1, max_length=64),
                      before: Optional[int] = Query(None, gt=0, le=8_640_000_000_000)):
        from . import chart_book
        from sqlalchemy.exc import SQLAlchemyError
        if ctx.db is None:
            raise HTTPException(503, "Base indisponível para o histórico de ofertas.")
        try:
            return chart_book.history(ctx.db, symbol, before)
        except (LookupError, ValueError) as error:
            raise HTTPException(404 if isinstance(error, LookupError) else 422, str(error))
        except SQLAlchemyError:
            raise HTTPException(503, "Falha ao consultar o livro. Confira a conexão com a base.")

    @app.get("/api/chart/drawings")
    def read_drawings(symbol: str, timeframe: str, source: str):
        from . import chart_drawings
        if ctx.db is None:
            raise HTTPException(503, "Base indisponível para os desenhos.")
        try:
            return chart_drawings.load(ctx.db.engine, source, symbol, timeframe)
        except ValueError as error:
            raise HTTPException(422, str(error))

    async def chart_input(request, limit):
        from .ultra_replay import strict_json
        raw = bytearray()
        async for part in request.stream():
            if len(raw) + len(part) > limit:
                raise HTTPException(413, "A solicitação do gráfico excede o limite.")
            raw.extend(part)
        try:
            return strict_json(raw)
        except (ValueError, RecursionError):
            raise HTTPException(422, "Confira os campos da solicitação do gráfico.")

    @app.get("/api/chart/layouts")
    def read_layouts():
        from . import chart_layouts
        if ctx.db is None:
            raise HTTPException(503, "Base indisponível para consultar as mesas.")
        try:
            return chart_layouts.load(ctx.db.engine)
        except (ValueError, RecursionError):
            raise HTTPException(422, "Não foi possível validar as mesas salvas.")

    @app.post("/api/chart/layouts")
    async def save_layout(request: Request):
        from . import chart_layouts
        body = await chart_input(request, 32 * 1024)
        def write():
            if ctx.db is None:
                raise HTTPException(503, "Base indisponível para salvar mesas.")
            return chart_layouts.save(ctx.db.engine, body)
        try:
            return await run_in_threadpool(write)
        except chart_layouts.LayoutConflict as error:
            raise HTTPException(409, str(error))
        except ValueError:
            raise HTTPException(422, "Confira a série, o nome e os painéis da mesa.")

    @app.post("/api/chart/indicators")
    async def read_chart_indicators(request: Request):
        import sqlite3
        from .market_simulation import chart_studies
        from .simulation import SimulationError
        body = await chart_input(request, 32 * 1024)
        try:
            return await run_in_threadpool(lambda: JSONResponse(chart_studies(ctx, body)))
        except SimulationError as error:
            raise HTTPException(422, str(error))
        except (LookupError, ArithmeticError, ValueError, TypeError, OSError, sqlite3.Error):
            raise HTTPException(503, "Estudos indisponíveis. Confira a série e a origem dos preços.")

    @app.post("/api/chart/estimate")
    async def estimate_contract(request: Request):
        from .market_flow import estimate
        from .simulation import SimulationError
        body = await chart_input(request, 4096)
        try:
            return await run_in_threadpool(estimate, ctx, body)
        except SimulationError as error:
            raise HTTPException(422, str(error))

    @app.post("/api/chart/drawings")
    async def save_drawings(request: Request, symbol: str, timeframe: str, source: str):
        from . import chart_drawings
        if ctx.db is None:
            raise HTTPException(503, "Base indisponível para os desenhos.")
        body = await chart_input(request, 256 * 1024)
        try:
            return await run_in_threadpool(chart_drawings.save, ctx.db.engine, source, symbol, timeframe, body)
        except chart_drawings.DrawingConflict as error:
            raise HTTPException(409, str(error))
        except ValueError as error:
            raise HTTPException(422, str(error))

    @app.get("/api/robots")
    def robots(fresh: bool = False):
        if fresh:                                   # "Reler o catálogo" do Tk: ignora o cache de 60 s
            with ctx._cache_lock:
                ctx._cache.pop("robots", None)
        return ctx.robots()

    @app.get("/api/activity")
    def activity(limit: int = Query(300, ge=10, le=2000), level: str = Query("", max_length=10)):
        from . import activity_view
        data = ctx.activity(limit, level)
        data["jobs"] = activity_view.jobs(_job_registries())
        return data

    def _job_registries():
        # Criados mais abaixo (Analisar, Validar, Campanhas); lidos na hora do pedido.
        return {"estudo": app.state.study_jobs, "validacao": app.state.validation_jobs,
                "campanha": app.state.campaign_runs, "lote": app.state.backtest_batches,
                "bateria": app.state.base_batteries, "caracteristicas": app.state.feature_materializations,
                "extracao": app.state.incremental_jobs}

    @app.get("/api/settings")
    def settings():
        return ctx.settings()

    def simulation_result(command=None, *, cut=None, preview=False):
        import sqlite3
        from . import simulation
        try:
            if preview == "chart":
                from .chart_orders import preview as chart_preview
                return chart_preview(ctx.config_path, command)
            if preview:
                return simulation.preview_exits(ctx.config_path, command)
            data = simulation.run(ctx.config_path, command, cut=cut)
            if not cut and data.get("deployments"):
                # O recibo permanece congelado. A observação corrente expira mesmo sem novo evento.
                from .simulation_robots import deployment_capacity, monitor_rows, observed, window_open
                now = simulation.time.time_ns() // 1_000_000
                data["deployment_summary"] = monitor_rows(data)
                data["deployment_capacity"] = deployment_capacity(data["deployments"])
                data["deployment_status"] = {r["deployment_id"]: observed(r, now) for r in data["deployments"]}
                data["entry_windows"] = {r["deployment_id"]: window_open(r, now) for r in data["deployments"]
                                         if "entry_calendar" in r}
                for uid, allowed in data["entry_windows"].items():
                    if not allowed and data["deployment_status"][uid] == "ATIVO":
                        data["deployment_status"][uid] = "FORA_DA_JANELA"
            return data
        except simulation.SimulationError as error:
            return JSONResponse({"error": str(error)}, status_code=error.status)
        except (sqlite3.Error, OSError, ValueError, KeyError, TypeError):
            return JSONResponse({"error": "Diário simulado indisponível. Confira antes de repetir a ação."},
                                status_code=503)

    @app.get("/api/simulation")
    def simulation_snapshot():
        return simulation_result()

    @app.get("/api/simulation/clock")
    def simulation_clock():
        from .simulation import service_clock
        return JSONResponse({"now_msc": service_clock()}, headers={"Cache-Control": "no-store"})

    @app.get("/api/simulation/levels")
    def simulation_levels(chart: bool = False):
        if chart:
            from .chart_orders import catalog
            return catalog()
        from .simulation import protection_levels
        return protection_levels()

    @app.get("/api/simulation/dossier")
    def simulation_dossier(seq: int = Query(..., ge=1, le=2**63 - 1),
                           digest: str = Query(..., pattern="^[0-9a-f]{64}$"),
                           day: Optional[int] = Query(None, ge=0)):
        return simulation_result(cut=(seq, digest) if day is None else (seq, digest, day))

    @app.post("/api/laboratory/ultra-audit")
    async def audit_ultra(request: Request):
        from .ultra_audit import audit
        from .ultra_replay import strict_json
        raw = bytearray()
        async for part in request.stream():
            if len(raw) + len(part) > 16 * 1024 * 1024:
                return JSONResponse({"error": "O relatório excede 16 MiB."}, status_code=413)
            raw.extend(part)
        try:
            return await run_in_threadpool(lambda: audit(strict_json(raw)))
        except (ValueError, TypeError, AttributeError, KeyError, OverflowError, RecursionError):
            return JSONResponse({"error": "Confira a assinatura, as execuções e as métricas do relatório."}, status_code=422)

    @app.post("/api/simulation/ultra-replay")
    async def replay_archived_ultra(request: Request):
        from .ultra_replay import read_receipt
        raw = bytearray()
        async for part in request.stream():
            if len(raw) + len(part) > 4 * 1024 * 1024:
                return JSONResponse({"error": "O recibo excede 4 MiB."}, status_code=413)
            raw.extend(part)
        try:
            return await run_in_threadpool(read_receipt, raw)
        except (ValueError, TypeError, RecursionError, OverflowError):
            return JSONResponse({"error": "Recibo Ultra incompatível. Confira plano, revisão, negócios e saldo."},
                                status_code=422)

    @app.post("/api/simulation/harmonic")
    async def simulate_harmonic(request: Request):
        import json
        import sqlite3
        from .harmonic_replay import replay
        from .simulation import SimulationError
        raw = bytearray()
        async for part in request.stream():
            if len(raw) + len(part) > 5_601_024:
                return JSONResponse({"error": "ZIP de até 4 MiB."}, status_code=413)
            raw.extend(part)
        try:
            return await run_in_threadpool(replay, ctx.config_path, json.loads(raw))
        except SimulationError as error:
            return JSONResponse({"error": str(error)}, status_code=error.status)
        except (ValueError, TypeError, RecursionError):
            return JSONResponse({"error": "Comando harmônico inválido."}, status_code=422)
        except (OSError, sqlite3.Error):
            return JSONResponse({"error": "Diário de replay indisponível."}, status_code=503)

    @app.post("/api/simulation/market")
    async def simulate_market(request: Request):
        import sqlite3
        from .market_simulation import PrecisionUnavailable, market_session
        from .simulation import SimulationError
        body = await _body(request)
        try:
            return await run_in_threadpool(market_session, ctx, body)
        except PrecisionUnavailable as error:
            return JSONResponse({"error": str(error), "diagnostic": error.diagnostic}, status_code=error.status)
        except SimulationError as error:
            return JSONResponse({"error": str(error)}, status_code=error.status)
        except (LookupError, ArithmeticError, ValueError, TypeError, AttributeError, OSError, sqlite3.Error):
            return JSONResponse({"error": "Sem prova da fonte ou do diário. Confira a conexão antes de prosseguir."},
                                status_code=503)

    @app.post("/api/simulation/chart/preview")
    async def chart_preview(request: Request):
        return await run_in_threadpool(simulation_result, await _body(request), preview="chart")

    @app.post("/api/simulation/partials/preview")
    async def simulation_preview(request: Request):
        return await run_in_threadpool(simulation_result, await _body(request), preview=True)

    @app.post("/api/simulation")
    async def simulation_command(request: Request):
        body = await _body(request)
        if not isinstance(body, dict):
            return JSONResponse({"error": "Comando de simulação inválido."}, status_code=400)
        return await run_in_threadpool(simulation_result, body)

    # --- fatos da conta, performance e calendário -------------------------------------------------------

    @app.get("/api/equity")
    def equity_history(hour: Optional[int] = Query(None, ge=0, le=23),
                       asof: Optional[int] = Query(None, ge=86400, lt=2**43)):
        from .equity import read
        return read(ctx, hour=hour, asof=asof)

    @app.get("/api/equity/collector")
    def collector_status():
        return app.state.sampler.status()

    @app.post("/api/equity/collector")
    async def collector_start(request: Request):
        from sqlalchemy.exc import SQLAlchemyError
        body = await _body(request)
        if (not isinstance(body, dict) or set(body) != {"scope", "interval"}
                or type(body["interval"]) is not int or not 1 <= body["interval"] <= 60
                or not isinstance(body["scope"], dict)):
            return JSONResponse({"error": "Informe a conta e um intervalo inteiro entre 1 e 60 s."}, status_code=400)
        try:
            return await run_in_threadpool(app.state.sampler.start, body["scope"], body["interval"])
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        except SQLAlchemyError:
            return JSONResponse({"error": "Não foi possível reservar a conta para coleta."}, status_code=503)

    @app.post("/api/equity/collector/stop")
    async def collector_stop(request: Request):
        body = await _body(request)
        if not isinstance(body, dict) or set(body) != {"generation"} or not isinstance(body["generation"], str):
            return JSONResponse({"error": "Informe a sessão de coleta."}, status_code=400)
        try:
            return await run_in_threadpool(app.state.sampler.stop, body["generation"])
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)

    @app.post("/api/equity/samples")
    async def equity_sample(request: Request):
        from .equity import read
        body = await _body(request)
        if not isinstance(body, dict) or set(body) != {"login", "server", "instance", "currency"}:
            return JSONResponse({"error": "Informe a identidade exibida da conta."}, status_code=400)
        result = await run_in_threadpool(read, ctx, body)
        if not result["available"]:
            return JSONResponse({"error": result["reason"]}, status_code=409)
        return result

    @app.get("/api/facts/accounts")
    def fact_accounts():
        from mt5_extracao.collector import account_facts
        db = ctx.db
        if db is None:
            return {"available": False, "message": ctx.db_error, "accounts": []}
        return _browser_ids({"available": True, "accounts": account_facts.accounts(db.engine)})

    @app.post("/api/facts/sync")
    async def facts_sync(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = {}
        if not isinstance(body, dict):
            body = {}
        days = body.get("days", 365)
        if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= 3650:
            return JSONResponse({"ok": False, "state": "parametro_invalido",
                                 "message": "days deve ser um inteiro entre 1 e 3650."}, status_code=422)
        include_orders = body.get("include_orders", False)
        if not isinstance(include_orders, bool):
            return JSONResponse({"ok": False, "state": "parametro_invalido",
                                 "message": "include_orders deve ser booleano."}, status_code=422)
        mode = body.get("mode", "integral")
        if mode not in ("integral", "recente"):
            return JSONResponse({"ok": False, "state": "parametro_invalido",
                                 "message": "mode deve ser integral ou recente."}, status_code=422)
        expected = None
        if "login" in body or "server" in body:
            expected = _requested_account(body)
            if expected is None:
                return JSONResponse({"ok": False, "state": "conta_invalida",
                                     "message": "Informe juntos o login e o servidor da conta."}, status_code=422)
        result = await run_in_threadpool(_sync_facts, ctx, days, include_orders, mode, expected)
        if result["state"] == "conta_divergente":
            return JSONResponse(result, status_code=409)
        ctx.events.add("fatos da conta", result["message"], "INFO" if result["ok"] else "WARNING")
        return result

    @app.get("/api/facts/orders")
    def fact_orders(login: Optional[int] = None, server: Optional[str] = Query(None, max_length=128),
                    limit: int = Query(250, ge=1, le=1000), cursor: str = Query("", max_length=64)):
        """Ordens históricas gravadas (finalizadas no MT5), paginadas. Não inclui pendentes atuais nem deals."""
        from mt5_extracao.collector import account_facts
        position = None
        if cursor:
            try:
                position = tuple(int(part) for part in cursor.split(":"))
                if (len(position) not in (2, 3) or not -1 <= position[-2] <= 2**63 - 1
                        or not 0 < position[-1] <= 2**63 - 1
                        or (len(position) == 3 and not 0 < position[0] <= 2**63 - 1)):
                    raise ValueError
            except ValueError:
                return JSONResponse({"state": "parametro_invalido", "message": "cursor inválido."}, status_code=422)
        resolved = _account_for(ctx, login, server)
        if "error" in resolved:
            return resolved
        login, server = resolved["account"]
        history = account_facts.order_history(ctx.db.engine, login, server, limit=limit, cursor=position)
        if history is None:
            if cursor:
                return JSONResponse({"state": "cursor_indisponivel", "message": "Recarregue a primeira página "
                                     "de ordens desta conta."}, status_code=409)
            return _browser_ids({"available": False, "state": "historico_ausente",
                                 "account": {"login": login, "server": server},
                                 "error": "Esta conta ainda não tem uma leitura confirmada de ordens históricas."})
        from datetime import datetime, timezone
        return _browser_ids({"available": True, "account": {"login": login, "server": server},
                             "checked_at": datetime.now(timezone.utc).isoformat(), **history})

    @app.post("/api/facts/magics")
    async def set_magic_tag(request: Request):
        from mt5_extracao.collector import account_facts
        try:
            body = await request.json()
        except ValueError:
            body = None
        fields = ("magic", "label", "color", "notes", "expected_version")
        selected = _requested_account(body) if isinstance(body, dict) else None
        if selected is None or set(body) != {"login", "server", *fields}:
            return JSONResponse({"state": "parametro_invalido", "message": "Confira conta, servidor e rótulo."},
                                status_code=422)
        if ctx.db is None:
            return JSONResponse({"state": "falha", "message": "Base indisponível."}, status_code=503)
        try:
            return await run_in_threadpool(account_facts.name_magic, ctx.db.engine, *selected,
                                           *(body[key] for key in fields))
        except account_facts.RevisionError as error:
            status = {"magic_ausente": 404, "conflito": 409}.get(error.code, 422)
            return JSONResponse({"state": error.code, "message": str(error)}, status_code=status)

    @app.get("/api/facts/revisions")
    def fact_revisions(login: Optional[int] = None, server: Optional[str] = Query(None, max_length=128),
                       state: str = Query("", max_length=16), limit: int = Query(200, ge=1, le=1000)):
        from mt5_extracao.collector import account_facts
        resolved = _account_for(ctx, login, server)
        if "error" in resolved:
            return resolved
        login, server = resolved["account"]
        return _browser_ids({
            "account": {"login": login, "server": server},
            "summary": account_facts.revision_summary(ctx.db.engine, login, server, limit=0),
            "revisions": account_facts.list_revisions(ctx.db.engine, login, server, state=state or None, limit=limit),
        })

    @app.post("/api/facts/revisions/{revision_id}/resolve")
    async def fact_revision_resolve(revision_id: int, request: Request):
        from mt5_extracao.collector import account_facts
        try:
            body = await request.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            return JSONResponse({"state": "parametro_invalido", "message": "Corpo JSON com login, server, decision, "
                                                                          "reason e expected_version."}, status_code=422)
        selected = _requested_account(body)
        if selected is None:
            return JSONResponse({"state": "conta_invalida", "message": "Informe juntos o login e o servidor da conta."},
                                status_code=422)
        login, server = selected
        if ctx.db is None:
            return JSONResponse({"state": "falha", "message": ctx.db_error or "Base indisponível."}, status_code=503)
        try:
            revision = await run_in_threadpool(account_facts.resolve_revision, ctx.db.engine, revision_id, login,
                                               server, body.get("decision"), body.get("reason"),
                                               expected_version=body.get("expected_version"))
        except account_facts.RevisionError as error:
            return _revision_error(error)
        message = (f"Revisão {revision['id']} do deal {revision['ticket']} ({login}@{server}): "
                   f"{body['decision']} → {revision['state']}.")
        ctx.events.add("fatos da conta", message, "INFO")
        return _browser_ids({"ok": True, "revision": revision, "message": message})

    @app.get("/api/facts/revisions/{revision_id}")
    def fact_revision_preview(revision_id: int, login: int = Query(..., gt=0, le=2**63 - 1),
                              server: str = Query(..., min_length=1, max_length=128),
                              decision: str = Query(..., max_length=16)):
        from mt5_extracao.collector import account_facts
        if ctx.db is None:
            return JSONResponse({"state": "falha", "message": ctx.db_error or "Base indisponível."}, status_code=503)
        try:
            return _browser_ids(account_facts.preview_revision(ctx.db.engine, revision_id, login, server, decision))
        except account_facts.RevisionError as error:
            return _revision_error(error)

    def _revision_error(error):
        status = {"revisao_inexistente": 404, "estado_incompativel": 409, "versao_desatualizada": 409,
                  "precondicao_ausente": 428}.get(error.code, 422)
        return JSONResponse({"state": error.code, "message": str(error)}, status_code=status)

    @app.get("/api/performance")
    def performance(login: Optional[int] = None, server: Optional[str] = Query(None, max_length=128),
                    period: str = Query("", max_length=16), days: int = Query(0, ge=0, le=36500),
                    magic: str = Query("", max_length=400),
                    symbol: str = Query("", max_length=800), origin: str = Query("", max_length=20),
                    chart_points: Optional[int] = Query(None, ge=64, le=10000)):
        facts = _facts_for(ctx, login, server)
        if "error" in facts:
            return facts
        from . import performance_view
        try:
            data = performance_view.performance(ctx.config, facts, days, magic, symbol, origin, period=period)
            if chart_points is not None:
                data = performance_view.chart_view(data, chart_points)
            return JSONResponse(_browser_ids(data))
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/performance/position")
    def performance_position(login: int, position_id: int = Query(..., gt=0, le=2**63 - 1),
                             server: str = Query(..., min_length=1, max_length=128),
                             digest: str = Query(..., pattern="^[0-9a-f]{64}$"),
                             period: str = Query("", max_length=16), days: int = Query(0, ge=0, le=36500),
                             magic: str = Query("", max_length=400),
                             symbol: str = Query("", max_length=800), origin: str = Query("", max_length=20)):
        from . import performance_view
        facts = _facts_for(ctx, login, server)
        if "error" in facts:
            return JSONResponse({"error": facts["error"]}, status_code=409)
        try:
            data = performance_view.performance(ctx.config, facts, days, magic, symbol, origin, export=True,
                                                period=period)
            if data["operations_digest"] != digest:
                raise studies_mod.StudyError("recorte_alterado", "O recorte mudou. Atualize Performance.", 409)
            details = performance_view.position_detail(ctx.db, facts, data, position_id)
            return JSONResponse(_browser_ids(details), headers={"Cache-Control": "no-store"})
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/performance/operations.csv")
    def performance_csv(login: int, server: str = Query(..., min_length=1, max_length=128),
                        digest: str = Query(..., pattern="^[0-9a-f]{64}$"),
                        period: str = Query("", max_length=16), days: int = Query(0, ge=0, le=36500),
                        magic: str = Query("", max_length=400),
                        symbol: str = Query("", max_length=800), origin: str = Query("", max_length=20)):
        from . import performance_view
        facts = _facts_for(ctx, login, server)
        if "error" in facts:
            return JSONResponse({"error": facts["error"]}, status_code=409)
        try:
            data = performance_view.performance(ctx.config, facts, days, magic, symbol, origin, export=True,
                                                period=period)
        except studies_mod.StudyError as error:
            return _study_error(error)
        if data["operations_digest"] != digest:
            return JSONResponse({"error": "O resultado mudou. Atualize Performance e confira antes de exportar."},
                                status_code=409)
        return StreamingResponse(performance_view.operations_csv(data["operations"]), media_type="text/csv",
                                 headers={"Content-Disposition": 'attachment; filename="mt5plus-operacoes.csv"',
                                          "Cache-Control": "no-store"})

    @app.get("/api/operate/history")
    def operate_history(login: Optional[int] = None, server: Optional[str] = Query(None, max_length=128)):
        facts = _facts_for(ctx, login, server)
        if "error" in facts:
            return facts
        from . import operate_view
        return _browser_ids(operate_view.day_history(ctx.config, facts))

    @app.get("/api/calendar")
    def calendar(login: Optional[int] = None, server: Optional[str] = Query(None, max_length=128),
                 period: str = Query("", max_length=16),
                 magic: str = Query("", max_length=400), symbol: str = Query("", max_length=800),
                 origin: str = Query("", max_length=20), grouping: str = Query("saída", max_length=20)):
        facts = _facts_for(ctx, login, server)
        if "error" in facts:
            return facts
        from . import calendar_view
        try:
            return _browser_ids(calendar_view.calendar(facts, magic, symbol, origin, grouping,
                                                       config=ctx.config, period=period))
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/calendar/day")
    def calendar_day(date: str = Query(..., max_length=10), login: Optional[int] = None,
                     period: str = Query("", max_length=16), reference: bool = False,
                     revision: str = Query("", max_length=64),
                     server: Optional[str] = Query(None, max_length=128), magic: str = Query("", max_length=400),
                     symbol: str = Query("", max_length=800), origin: str = Query("", max_length=20),
                     grouping: str = Query("saída", max_length=20)):
        facts = _facts_for(ctx, login, server)
        if "error" in facts:
            return facts
        from . import calendar_view
        try:
            return _browser_ids(calendar_view.day(facts, date, magic, symbol, origin, grouping, config=ctx.config,
                                                  period=period, revision=revision, reference=reference))
        except studies_mod.StudyError as error:
            return _study_error(error)

    # --- estudos persistidos (Laboratório · Analisar) ----------------------------------------------------

    from mt5_extracao.api import studies as studies_mod
    jobs = studies_mod.Jobs()
    app.state.study_jobs = jobs

    def _study_error(error):
        return JSONResponse(error.payload(), status_code=error.status)

    @app.get("/api/studies/catalog")
    def study_catalog():
        return ctx.cached("study_catalog", 300, studies_mod.catalog)

    @app.get("/api/studies/link-sources")
    def study_link_sources(q: str = Query("", max_length=120), page: int = Query(0, ge=0, le=10000)):
        db = ctx.db
        if db is None:
            return {"available": False, "message": ctx.db_error, "items": [], "total": 0}
        try:
            return {"available": True, **studies_mod.link_sources(db, query=q, page=page)}
        except ValueError as error:                    # QueryError do catálogo canônico
            return {"available": False, "message": str(error), "items": [], "total": 0}

    # --- Compor: presets Default/Manual (mesmos serviços do percurso de presets do Tk) -----------------------
    from . import presets as presets_mod

    def _preset_call(function, *args, **kwargs):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            return function(ctx.config, db, *args, **kwargs)
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/presets/robots")
    def preset_robots():
        from mt5_extracao.robots import mt5_tools
        from mt5_extracao.strategies import research
        return _preset_call(lambda config, db: {
            "items": presets_mod.robots(config, db),
            "initial_equity": research.backtest_config(config).initial_equity,
            "tester_models": mt5_tools.TESTER_MODELS, "default_model": mt5_tools.DEFAULT_TESTER_MODEL,
        })

    @app.get("/api/presets/list")
    def preset_list(robot: str = Query(..., min_length=1, max_length=256),
                    symbol: str = Query(..., min_length=1, max_length=128),
                    timeframe: str = Query(..., min_length=1, max_length=32)):
        return _preset_call(presets_mod.list_context, robot, symbol, timeframe)

    @app.post("/api/presets/open")
    async def preset_open(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        body = body if isinstance(body, dict) else {}
        return await run_in_threadpool(_preset_call, presets_mod.open_presets, str(body.get("robot", "")),
                                       body.get("symbol"), body.get("timeframe"))

    async def _preset_body(request: Request) -> dict:
        try:
            body = await request.json()
        except ValueError:
            body = None
        return body if isinstance(body, dict) else {}

    def _preset_event(result, message):
        if isinstance(result, dict) and "item" in result:
            ctx.events.add("preset", message.format(label=result["item"]["label"], revision=result["item"]["revision"]))
        return result

    @app.post("/api/presets/check")
    async def preset_check(request: Request):
        body = await _preset_body(request)
        return await run_in_threadpool(_preset_call, presets_mod.check, str(body.get("robot", "")),
                                       str(body.get("preset_id", "")), body.get("revision"), body.get("composition"))

    @app.post("/api/presets/import")
    async def preset_import(request: Request):
        body = await _preset_body(request)
        result = await run_in_threadpool(_preset_call, presets_mod.import_package, str(body.get("robot", "")),
                                         body.get("package"))
        return _preset_event(result, "Manual importado: {label} v{revision}.")

    @app.get("/api/presets/name-preview")
    def preset_name_preview(robot: str = Query(..., max_length=200), preset: str = Query(..., max_length=64),
                            revision: Optional[int] = Query(None, ge=1), name: str = Query("", max_length=200)):
        return _preset_call(presets_mod.name_preview, robot, preset, revision, name)

    @app.post("/api/presets/{preset_id}/revision")
    async def preset_save_revision(preset_id: str, request: Request):
        body = await _preset_body(request)
        result = await run_in_threadpool(_preset_call, presets_mod.save_revision, str(body.get("robot", "")), preset_id,
                                         body.get("composition"), body.get("expected_revision"))
        return _preset_event(result, "Revisão salva: {label} v{revision}.")

    @app.post("/api/presets/{preset_id}/manual")
    async def preset_save_manual(preset_id: str, request: Request):
        body = await _preset_body(request)
        result = await run_in_threadpool(_preset_call, presets_mod.save_as_manual, str(body.get("robot", "")), preset_id,
                                         body.get("revision"), body.get("name"))
        return _preset_event(result, "Manual criado: {label} v{revision}.")

    @app.post("/api/presets/{preset_id}/rename")
    async def preset_rename(preset_id: str, request: Request):
        body = await _preset_body(request)
        result = await run_in_threadpool(_preset_call, presets_mod.rename, str(body.get("robot", "")), preset_id,
                                         body.get("name"))
        return _preset_event(result, "Manual renomeado: {label} (v{revision}).")

    @app.get("/api/presets/{preset_id}/evidence")
    def preset_evidence(preset_id: str, robot: str = Query(..., max_length=200), revision: Optional[int] = Query(None, ge=1),
                        start: str = Query("", max_length=10), end: str = Query("", max_length=10),
                        deposit: Optional[float] = Query(None), model: str = Query("0", max_length=1)):
        return _preset_call(presets_mod.evidence, robot, preset_id, revision, start=start, end=end, deposit=deposit, model=model)

    @app.get("/api/presets/compare")
    def preset_compare(robot: str = Query(..., max_length=200), a: str = Query(..., max_length=64),
                       b: str = Query(..., max_length=64), ra: Optional[int] = Query(None, ge=1),
                       rb: Optional[int] = Query(None, ge=1)):
        return _preset_call(presets_mod.compare, robot, (a, ra), (b, rb))

    @app.get("/api/presets/{preset_id}/package.zip")
    def preset_package(preset_id: str, robot: str = Query(..., max_length=200), revision: Optional[int] = Query(None, ge=1),
                       start: str = Query("", max_length=10), end: str = Query("", max_length=10),
                       deposit: Optional[float] = Query(None), model: str = Query("0", max_length=1)):
        result = _preset_call(presets_mod.package_zip, robot, preset_id, revision, start=start, end=end, deposit=deposit, model=model)
        if not isinstance(result, dict):
            return result
        return Response(result["bytes"], media_type="application/zip",
                        headers={"Content-Disposition": f'attachment; filename="{result["filename"]}"'})

    @app.get("/api/presets/{preset_id}")
    def preset_detail(preset_id: str, robot: str = Query(..., max_length=200), revision: Optional[int] = Query(None, ge=1)):
        return _preset_call(presets_mod.detail, robot, preset_id, revision)

    @app.get("/api/studies/runs")
    def study_runs(offset: int = Query(0, ge=0, le=10000000)):
        db = ctx.db
        if db is None:
            return {"available": False, "message": ctx.db_error, "items": []}
        try:
            return {"available": True, "items": studies_mod.runs_page(db, offset=offset)}
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/studies/stored-catalog")
    def study_stored_catalog():
        db = ctx.db
        if db is None:
            return {"available": False, "message": ctx.db_error, "items": []}
        try:
            return {"available": True, "items": studies_mod.stored_catalog(db)}
        except ValueError as error:                    # QueryError do catálogo canônico (ex.: base sem store de fatos)
            return {"available": False, "message": str(error), "items": []}

    @app.post("/api/studies/jobs")
    async def study_submit(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        try:
            parsed = studies_mod.validate_request(body)
        except studies_mod.StudyError as error:
            return _study_error(error)
        job = jobs.submit(ctx, parsed)
        ctx.events.add("estudo", f"Cálculo pedido: {parsed['symbol']} {parsed['timeframe']} "
                                 f"({len(parsed['features'])} indicador(es), {parsed['bars']} barras).")
        return JSONResponse(job, status_code=202)

    @app.get("/api/studies/jobs/{job_id}")
    def study_job(job_id: str, report: bool = False, view: str = Query("completo", pattern="^(completo|tela)$")):
        job = jobs.get(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente",
                                 "message": "Cálculo não encontrado (a prévia foi reiniciada?)."}, status_code=404)
        return studies_mod.Jobs.public(job, full=report, screen=view == "tela")

    @app.delete("/api/studies/jobs/{job_id}")
    def study_job_drop(job_id: str):
        job = jobs.cancel(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Cálculo não encontrado."},
                                status_code=404)
        return studies_mod.Jobs.public(job)

    @app.get("/api/studies")
    def study_list():
        db = ctx.db
        if db is None:
            return {"available": False, "message": ctx.db_error, "items": []}
        return {"available": True, "items": studies_mod.listing(db.engine)}

    @app.post("/api/studies")
    async def study_save(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        body = body if isinstance(body, dict) else {}
        job = jobs.get(str(body.get("job_id", "")))
        if job is None or job["state"] != "concluido":
            return JSONResponse({"ok": False, "state": "sem_resultado",
                                 "message": "Calcule o estudo antes de salvar; só resultados concluídos são gravados."},
                                status_code=409)
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        study_id = body.get("study_id") or None
        title = body.get("title") if isinstance(body.get("title"), str) else ""
        try:
            result = await run_in_threadpool(studies_mod.save, db.engine, job["result"], title=title,
                                             study_id=str(study_id) if study_id else None)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("estudo", f"{result['message']} ({result['study_id']} · {result['analysis_id'][:12]}).",
                       reference={"type": "study", "id": result["study_id"], "revision": result["revision"]})
        return result

    @app.post("/api/studies/import")
    async def study_import(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        body = body if isinstance(body, dict) else {}
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            result = await run_in_threadpool(studies_mod.import_report, db.engine, body.get("report"),
                                             title=str(body.get("title") or ""), filename=str(body.get("filename") or ""))
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("estudo", f"Análise importada: {result['message']} ({result['study_id']} · "
                                 f"{result['analysis_id'][:12]}).",
                       reference={"type": "study", "id": result["study_id"], "revision": result["revision"]})
        return result

    @app.post("/api/studies/{study_id}/annotations")
    async def study_annotations(study_id: str, request: Request, revision: Optional[int] = Query(None, ge=1)):
        try:
            body = await request.json()
        except ValueError:
            body = None
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        if not isinstance(body, dict) or "study" not in body:
            return JSONResponse({"ok": False, "state": "parametro_invalido",
                                 "message": "Envie {\"study\": <estudo LAB-08>}."}, status_code=422)
        try:
            result = await run_in_threadpool(studies_mod.save_annotations, db.engine, study_id, revision, body["study"])
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("estudo", f"{study_id}: {result['message']}")
        return result

    @app.get("/api/studies/{study_id}")
    async def study_open(study_id: str, revision: Optional[int] = Query(None, ge=1),
                         view: str = Query("completo", pattern="^(completo|tela)$")):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            data = await run_in_threadpool(studies_mod.reopen, db, study_id, revision)
        except studies_mod.StudyError as error:
            return _study_error(error)
        if view == "tela" and data.get("report"):
            data["report"] = studies_mod.screen_view(data["report"])   # conferido por load_report antes do corte
        return data

    @app.get("/api/studies/{study_id}/report.json")
    def study_report(study_id: str, revision: Optional[int] = Query(None, ge=1)):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            row = studies_mod.load(db.engine, study_id, revision)["row"]
        except studies_mod.StudyError as error:
            return _study_error(error)
        name = f"laboratorio-{row['analysis_id'][:12]}.json"
        return Response(row["report_json"], media_type="application/json",
                        headers={"Content-Disposition": f'attachment; filename="{name}"'})

    @app.get("/api/studies/{study_id}/study.json")
    def study_annotations_file(study_id: str, revision: Optional[int] = Query(None, ge=1)):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            data = studies_mod.annotations_file(db.engine, study_id, revision)
        except studies_mod.StudyError as error:
            return _study_error(error)
        name = f"estudo-{data['analysis_id'][:12]}-r{data['revision']}.json"
        return Response(data["text"], media_type="application/json",
                        headers={"Content-Disposition": f'attachment; filename="{name}"'})

    @app.get("/api/studies/{study_id}/crossings")
    async def study_crossings(study_id: str, revision: Optional[int] = Query(None, ge=1)):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            return await run_in_threadpool(studies_mod.crossings, db, study_id, revision)
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/studies/{study_id}/report.html")
    def study_report_html(study_id: str, revision: Optional[int] = Query(None, ge=1),
                          protocol: str = Query("", max_length=128), key: str = Query("", max_length=128),
                          run: str = Query("", max_length=200)):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            execution = _execution(db, study_id, run, revision) if run else None
            data = studies_mod.report_html(db, study_id, revision, protocol_id=protocol, key=key, execution=execution)
        except studies_mod.StudyError as error:
            return _study_error(error)
        name = f"cruzamentos-{data['analysis_id'][:12]}.html"
        return Response(data["html"], media_type="text/html; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="{name}"'})

    def _with_db(function, *args):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            return function(db, *args)
        except studies_mod.StudyError as error:
            return _study_error(error)

    # --- Validar e comparar: triagem A/B/C (mesmos serviços de mt5x screen/validate/report e do diálogo do Tk) ------
    from . import validation as validation_mod
    validation_jobs = validation_mod.ValidationJobs()
    app.state.validation_jobs = validation_jobs

    @app.get("/api/validation/options")
    def validation_options(timeframe: str = Query("", max_length=8)):
        return _with_db(validation_mod.options, timeframe)

    @app.get("/api/validation/screen")
    def validation_screen(timeframe: str = Query(..., max_length=8), symbols: str = Query("", max_length=4000)):
        return _preset_call(validation_mod.screen, timeframe, symbols)

    @app.get("/api/validation/verdicts")
    def validation_verdicts(timeframe: str = Query(..., max_length=8), symbols: str = Query("", max_length=4000)):
        return _with_db(validation_mod.verdicts, timeframe, symbols)

    @app.get("/api/validation/verdicts/{symbol}/{strategy}")
    def validation_verdict(symbol: str, strategy: str, timeframe: str = Query(..., max_length=8)):
        return _with_db(validation_mod.verdict_detail, timeframe, symbol, strategy)

    @app.get("/api/validation/report.html")
    def validation_report(timeframe: str = Query(..., max_length=8), symbols: str = Query("", max_length=4000)):
        result = _preset_call(validation_mod.report, timeframe, symbols)
        if not isinstance(result, dict):
            return result
        return Response(result["html"], media_type="text/html; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="{result["filename"]}"'})

    @app.post("/api/validation/jobs")
    async def validation_submit(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        try:
            job = await run_in_threadpool(validation_jobs.submit, ctx, body)
        except studies_mod.StudyError as error:
            return _study_error(error)
        asked = job["request"]
        if "action" in asked:
            ctx.events.add("validacao", f"Solicitada conferência de ensaio · {asked['action']}.")
        else:
            ctx.events.add("validacao", f"Filtro C pedido: {asked['timeframe']} · {len(asked['symbols'])} ativo(s) × "
                                        f"{len(asked['strategies'])} estratégia(s).")
        return JSONResponse(job, status_code=202)

    @app.get("/api/validation/jobs/{job_id}")
    def validation_job(job_id: str):
        job = validation_jobs.get(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente",
                                 "message": "Validação não encontrada (a prévia foi reiniciada?)."}, status_code=404)
        return validation_mod.ValidationJobs.public(job)

    @app.delete("/api/validation/jobs/{job_id}")
    def validation_job_drop(job_id: str):
        job = validation_jobs.cancel(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Validação não encontrada."},
                                status_code=404)
        return validation_mod.ValidationJobs.public(job)

    # --- Validar e comparar › Experimentos: journal de mt5x experiments e "Registro de estudos" do Tk -----------
    from . import experiments as experiments_mod

    async def _body(request: Request):
        try:
            return await request.json()
        except ValueError:
            return None

    @app.get("/api/experiments")
    def experiment_protocols():
        return _with_db(experiments_mod.protocols)

    @app.get("/api/experiments/split-suggestion")
    def experiment_split(symbol: str = Query(..., max_length=64), timeframe: str = Query(..., max_length=8)):
        return _with_db(experiments_mod.split_suggestion, symbol, timeframe)

    @app.get("/api/experiments/composition")
    def experiment_composition(strategy: str = Query(..., max_length=40), symbol: str = Query(..., max_length=64),
                               timeframe: str = Query(..., max_length=8),
                               risk_fraction: float = Query(0.01, gt=0, le=0.2)):
        try:
            return experiments_mod.composition(strategy, symbol, timeframe, risk_fraction)
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.post("/api/experiments/protocol-draft")
    async def experiment_draft(request: Request):
        body = await _body(request)
        return await run_in_threadpool(_with_db, experiments_mod.protocol_draft, body)

    @app.post("/api/experiments")
    async def experiment_create(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, experiments_mod.create, body)
        if isinstance(result, dict):
            ctx.events.add("experimento", f"Protocolo registrado: {result['definition']['name']} "
                                          f"r{result['definition']['revision']} ({result['protocol_id'][:12]}).")
        return result

    @app.get("/api/experiments/{protocol_id}")
    def experiment_status(protocol_id: str):
        return _with_db(experiments_mod.status, protocol_id)

    @app.post("/api/experiments/{protocol_id}/requests")
    async def experiment_request(protocol_id: str, request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, experiments_mod.request, protocol_id, body)
        if isinstance(result, dict):
            ctx.events.add("experimento", f"Pedido {result['request_id'][:12]} ({result['state']}) no protocolo {protocol_id[:12]}.")
        return result

    @app.post("/api/experiments/{protocol_id}/access")
    async def experiment_access(protocol_id: str, request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, experiments_mod.holdout_access, protocol_id, body)
        if isinstance(result, dict):
            ctx.events.add("experimento", f"Acesso à reserva registrado no protocolo {protocol_id[:12]}.", "WARNING")
        return result

    @app.post("/api/experiments/requests/{request_id}/evaluate")
    async def experiment_evaluate(request_id: str):
        result = await run_in_threadpool(_preset_call, experiments_mod.evaluate, request_id)
        if isinstance(result, dict):
            ctx.events.add("experimento", f"Avaliação do pedido {request_id[:12]}: {result['request']['state']}.")
        return result

    # --- Validar e comparar › Campanhas: plano ativos × TFs (mt5x robots backtest-plan*, diálogo do Tk) ---------
    from . import campaigns as campaigns_mod
    campaign_runs = campaigns_mod.CampaignRuns()
    app.state.campaign_runs = campaign_runs

    @app.get("/api/campaigns")
    def campaign_plans():
        return _with_db(campaigns_mod.plans)

    @app.get("/api/campaigns/archive/matrices")
    def campaign_matrices():
        from .archived_campaigns import review
        return _with_db(review)

    @app.get("/api/campaigns/archive/matrices/{ident}")
    def campaign_matrix(ident: str, offset: int = Query(0, ge=0, le=10000000),
                        state: str = Query("attention", max_length=40)):
        from .archived_campaigns import review
        return _with_db(review, ident, offset, state)

    @app.get("/api/campaigns/archive/matrices/{ident}/pending")
    def campaign_pending(ident: str):
        from .archived_campaigns import tasks
        data = _with_db(tasks, ident)
        if isinstance(data, dict):
            return JSONResponse(data, headers={"Content-Disposition": 'attachment; filename="pendencias-de-campanha.json"'})
        return data

    @app.get("/api/campaigns/archive/passes/{ident}")
    def campaign_pass(ident: str, positions: bool = False):
        from .archived_portfolios import compare
        data = _preset_call(compare, ident, positions=positions)
        if positions and isinstance(data, dict):
            return JSONResponse(data, headers={"Content-Disposition": 'attachment; filename="carteira-por-posicao.json"'})
        return data

    @app.get("/api/campaigns/robots")
    def campaign_robots():
        return _preset_call(campaigns_mod.robots)

    @app.post("/api/campaigns/preview")
    async def campaign_preview(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, campaigns_mod.preview, body)
        if isinstance(result, dict):
            plan = result["backtest_plan"]
            ctx.events.add("campanha", f"Plano {plan['batch_id'][:12]} preparado: {plan['eligible']} elegível(is), "
                                       f"{plan['excluded']} excluída(s).")
        return result

    @app.post("/api/campaigns/runs")
    async def campaign_run(request: Request):
        body = await _body(request)
        try:
            job = await run_in_threadpool(campaign_runs.submit, ctx, body)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("campanha", f"Execução do plano {job['batch_id'][:12]} pedida ({job['total']} combinação(ões)).")
        return JSONResponse(job, status_code=202)

    @app.get("/api/campaigns/runs/{job_id}")
    def campaign_run_state(job_id: str):
        job = campaign_runs.get(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente",
                                 "message": "Execução não encontrada (a prévia foi reiniciada?)."}, status_code=404)
        return campaigns_mod.CampaignRuns.public(job)

    @app.delete("/api/campaigns/runs/{job_id}")
    def campaign_run_drop(job_id: str):
        job = campaign_runs.cancel(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Execução não encontrada."},
                                status_code=404)
        return campaigns_mod.CampaignRuns.public(job)

    @app.get("/api/campaigns/{batch_id}")
    def campaign_show(batch_id: str):
        return _with_db(campaigns_mod.show, batch_id)

    @app.get("/api/campaigns/{batch_id}/comparison")
    def campaign_compare(batch_id: str):
        return _with_db(campaigns_mod.compare, batch_id)

    @app.get("/api/campaigns/{batch_id}/comparison.html")
    def campaign_compare_html(batch_id: str):
        result = _with_db(campaigns_mod.compare_html, batch_id)
        if not isinstance(result, dict):
            return result
        return Response(result["html"], media_type="text/html; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="{result["filename"]}"'})

    # --- Validar e comparar › Matriz de resultados: ativo × TF × robô (mt5x panel, Painel de resultados do Tk) --
    from . import results_matrix as results_matrix_mod

    @app.get("/api/results-matrix")
    def results_matrix():
        return _preset_call(results_matrix_mod.view)

    @app.get("/api/results-matrix/positives")
    def results_matrix_positives(robot: str = Query(..., max_length=200)):
        return _preset_call(results_matrix_mod.positives, robot)

    @app.get("/api/results-matrix/panel.html")
    def results_matrix_panel():
        result = _preset_call(results_matrix_mod.panel_html)
        if not isinstance(result, dict):
            return result
        return Response(result["html"], media_type="text/html; charset=utf-8",
                        headers={"Content-Disposition": 'attachment; filename="painel_resultados.html"'})

    # --- Validar e comparar › Padrões T13.4 (laboratory pattern-* e experiments pattern-*) -----------------------
    from . import patterns as patterns_mod

    def _html(text, name):
        return Response(text, media_type="text/html; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="{name}"'})

    @app.get("/api/patterns/sources")
    def pattern_sources():
        return _with_db(patterns_mod.sources)

    @app.get("/api/patterns/qualify")
    def pattern_qualify(symbol: str = Query(..., max_length=64), timeframe: str = Query(..., max_length=8),
                        family: str = Query(..., max_length=32), start: str = Query("", max_length=40),
                        end: str = Query("", max_length=40)):
        return _with_db(patterns_mod.qualify, symbol, timeframe, family, start, end)

    @app.post("/api/patterns/freeze")
    async def pattern_freeze(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, patterns_mod.freeze, body)
        if isinstance(result, dict):
            ctx.events.add("padroes", f"Recorte congelado: {result['manifest_id'][:12]} ({result['rows']} barras).")
        return result

    @app.get("/api/patterns/campaign-template")
    def pattern_campaign_template(manifest: List[str] = Query(...)):
        return _with_db(patterns_mod.campaign_template, manifest)

    @app.get("/api/patterns/compile")
    def pattern_compile(family: str = Query(..., max_length=32), symbol: str = Query(..., max_length=64),
                        timeframe: str = Query(..., max_length=8), clock_version: str = Query(..., max_length=80),
                        calendar_version: str = Query(..., max_length=80), cost_model_id: str = Query(..., max_length=80),
                        horizon_bars: int = Query(..., ge=1, le=10000), parameters: str = Query(..., max_length=2000)):
        try:
            values = json.loads(parameters)
            return patterns_mod.compile_definition(family, values, symbol=symbol, timeframe=timeframe,
                                                   clock_version=clock_version, calendar_version=calendar_version,
                                                   cost_model_id=cost_model_id, horizon_bars=horizon_bars)
        except ValueError:
            return _study_error(studies_mod.StudyError("parametro_invalido", "Parâmetros da família: objeto JSON."))
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/patterns/campaigns")
    def pattern_campaigns():
        return _with_db(patterns_mod.campaigns)

    @app.post("/api/patterns/campaigns")
    async def pattern_campaign_create(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, patterns_mod.create, body)
        if isinstance(result, dict):
            ctx.events.add("padroes", f"Campanha registrada: {result['definition']['name']} r{result['definition']['revision']}.")
        return result

    @app.get("/api/patterns/campaigns/{protocol_id}")
    def pattern_campaign_status(protocol_id: str):
        return _with_db(patterns_mod.status, protocol_id)

    @app.post("/api/patterns/campaigns/{protocol_id}/attempts")
    async def pattern_attempt(protocol_id: str, request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, patterns_mod.request, protocol_id, body)
        if isinstance(result, dict):
            ctx.events.add("padroes", f"Tentativa {result['request_id'][:12]} ({result['state']}) na campanha {protocol_id[:12]}.")
        return result

    @app.post("/api/patterns/attempts/{request_id}/evaluate")
    async def pattern_evaluate(request_id: str, request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, patterns_mod.evaluate, request_id, body)
        if isinstance(result, dict):
            ctx.events.add("padroes", f"Tentativa {request_id[:12]} avaliada: {result['receipt']['event_count']} evento(s).")
        return result

    @app.get("/api/patterns/evaluations")
    def pattern_evaluations(protocol: str = Query("", max_length=64), symbol: str = Query("", max_length=64),
                            timeframe: str = Query("", max_length=8), as_of: str = Query("", max_length=40)):
        result = _with_db(lambda db: patterns_mod.evaluations(db, protocol_id=protocol, symbol=symbol, timeframe=timeframe,
                                                              as_of=as_of))
        return {"evaluations": result} if isinstance(result, list) else result

    @app.get("/api/patterns/evaluations.html")
    def pattern_evaluations_html(protocol: str = Query("", max_length=64), symbol: str = Query("", max_length=64),
                                 timeframe: str = Query("", max_length=8), as_of: str = Query("", max_length=40)):
        result = _with_db(lambda db: patterns_mod.evaluations_html(db, protocol_id=protocol, symbol=symbol,
                                                                   timeframe=timeframe, as_of=as_of))
        return _html(result, "padroes-avaliacoes.html") if isinstance(result, str) else result

    @app.get("/api/patterns/evaluation")
    def pattern_evaluation(protocol: str = Query(..., max_length=64), request_id: str = Query(..., max_length=64),
                           manifest: str = Query(..., max_length=64), as_of: str = Query("", max_length=40),
                           facts: bool = False):
        return _with_db(lambda db: patterns_mod.evaluation(db, protocol, request_id, manifest, as_of=as_of, facts=facts))

    @app.get("/api/patterns/evaluation.html")
    def pattern_evaluation_html(protocol: str = Query(..., max_length=64), request_id: str = Query(..., max_length=64),
                                manifest: str = Query(..., max_length=64), as_of: str = Query("", max_length=40),
                                facts: bool = False):
        result = _with_db(lambda db: patterns_mod.evaluation_html(db, protocol, request_id, manifest, as_of=as_of,
                                                                  facts=facts))
        return _html(result, f"padrao-{request_id[:12]}.html") if isinstance(result, str) else result

    # --- Dados: tabelas, qualidade, resample offline e exportação (mt5x tables/quality/resample/export, Tk) -------
    from . import data_tools as data_mod

    def _download(result, media_type):
        import shutil
        from starlette.background import BackgroundTask
        return FileResponse(result["path"], media_type=media_type, filename=result["filename"],
                            background=BackgroundTask(shutil.rmtree, result["folder"], True))

    MEDIA = {".csv": "text/csv", ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
             ".parquet": "application/vnd.apache.parquet", ".duckdb": "application/octet-stream", ".zip": "application/zip"}

    # --- Dados › Minha base (aba "Minha base" do MT5 Extração) ---------------------------------------------
    from . import base_view as base_mod
    from mt5_extracao.timeframes import Timeframe
    from .incremental import IncrementalJobs, validate_series
    base_batteries = base_mod.Batteries()
    app.state.base_batteries = base_batteries
    incremental = app.state.incremental_jobs = IncrementalJobs()

    @app.get("/api/data/incremental")
    def data_incremental_state():
        return {"job": incremental.latest(), "timeframes": [{"name": tf.name, "label": tf.label} for tf in Timeframe]}

    @app.post("/api/data/incremental")
    async def data_incremental_start(request: Request):
        try:
            body = await _body(request) if await request.body() else {}
            symbols, tf, period = validate_series(body)
            job = await run_in_threadpool(incremental.submit, ctx, symbols, tf, period)
        except studies_mod.StudyError as error:
            return _study_error(error)
        selection = symbols[0] if len(symbols) == 1 else f"{len(symbols)} ativos"
        ctx.events.add("extração", f"Extração de {selection} {tf.name} solicitada.")
        return JSONResponse(job, status_code=202)

    def _forget_base_extras():
        ctx.invalidate_results()

    @app.get("/api/data/base")
    def data_base(sort: str = Query("", max_length=40), reverse: bool = False, selected: str = Query("", max_length=20000),
                  fresh: bool = False):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        if fresh:
            _forget_base_extras()
        try:
            extra = ctx.cached("base_extras", 30, lambda: base_mod.extras(db))
            return base_mod.rows(db, extra, sort or None, reverse, [k for k in selected.split(",") if k])
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.get("/api/data/contracts/history")
    def contract_history(symbol: str = Query(..., min_length=1, max_length=128)):
        from . import instrument_history
        return _preset_call(instrument_history.catalogue, symbol)

    @app.post("/api/data/contracts/history")
    async def contract_history_review(request: Request):
        from . import instrument_history
        data = await _body(request)
        result = await run_in_threadpool(_preset_call, instrument_history.save, data)
        if isinstance(result, dict) and data.get("attested") and result["revision"]:
            _forget_base_extras()
            ctx.events.add("minha base", "Vigência documentada conferida para " + result["symbol"] + ".")
        return result


    @app.post("/api/data/contracts")
    async def data_contracts(request: Request):
        from .contracts_view import update
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, update, ctx.gateway, body)
        if isinstance(result, dict):
            ctx.events.add("minha base", f"Contratos observados no MT5: {result['observed']}.")
        return result

    @app.post("/api/data/favorites")
    async def data_favorite(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, lambda config, db: base_mod.set_favorite(db, body))
        if isinstance(result, dict):
            ctx.events.add("minha base", f"{result['symbol']} {'favoritado' if result['favorite'] else 'desfavoritado'}.")
        return result

    @app.post("/api/data/benchmark")
    async def data_benchmark(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, lambda config, db: base_mod.set_benchmark(db, body))
        if isinstance(result, dict):
            ctx.events.add("minha base", f"Benchmark de {result['symbol']}: {result['benchmark'] or 'nenhum'}.")
        return result

    @app.post("/api/data/battery-review")
    async def data_battery_review(request: Request):
        body = await _body(request)
        try:
            return await run_in_threadpool(base_batteries.submit, ctx, body, review_only=True)
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.post("/api/data/battery")
    async def data_battery(request: Request):
        body = await _body(request)
        try:
            job = await run_in_threadpool(base_batteries.submit, ctx, body, _forget_base_extras)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("backtest", f"Bateria da Minha base: {job['total']} teste(s) na fila (lote {job['batch_id'][:12]}).")
        return JSONResponse(job, status_code=202)

    @app.post("/api/data/battery/{batch_id}/resume")
    async def resume_data_battery(batch_id: str, request: Request):
        body = await _body(request)
        try:
            job = await run_in_threadpool(base_batteries.resume, ctx, batch_id, body, on_finish=_forget_base_extras)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("backtest", f"Retomada da bateria {job['batch_id'][:12]} pela revisão confirmada.")
        return JSONResponse(job, status_code=202)

    @app.get("/api/data/battery")
    def latest_data_battery(offset: int = Query(0, ge=0, le=10**7), limit: int = Query(50, ge=1, le=100)):
        return {"latest": base_batteries.latest(ctx.db, offset=offset, limit=limit)}

    @app.get("/api/data/battery/{job_id}")
    def data_battery_state(job_id: str, offset: int = Query(0, ge=0, le=10**7),
                           limit: Optional[int] = Query(None, ge=1, le=100)):
        job = base_batteries.get(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Bateria não encontrada."}, status_code=404)
        return base_mod.Batteries.public(job, offset=offset, limit=limit)

    @app.delete("/api/data/battery/{job_id}")
    def data_battery_drop(job_id: str):
        job = base_batteries.cancel(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Bateria não encontrada."}, status_code=404)
        return base_mod.Batteries.public(job)

    # --- Laboratório › Características (mt5x analytics features) ------------------------------------------
    from . import features_view as features_mod
    feature_jobs = features_mod.Materializations()
    app.state.feature_materializations = feature_jobs

    @app.get("/api/features/catalog")
    def features_catalog():
        return _preset_call(lambda config, db: features_mod.catalog(db))

    @app.get("/api/features/list")
    def features_list(all_versions: bool = False):
        return _preset_call(lambda config, db: features_mod.listing(db, all_versions))

    @app.get("/api/features/show")
    def features_show(feature_id: str = Query(..., max_length=200), version: str = Query("", max_length=120)):
        return _preset_call(lambda config, db: features_mod.show(db, feature_id, version))

    @app.get("/api/features/affected")
    def features_affected(changed: str = Query(..., max_length=2000)):
        return _preset_call(lambda config, db: features_mod.affected(db, changed))

    @app.get("/api/features/values")
    def features_values(as_of: str = Query(..., max_length=40), symbol: str = Query("", max_length=64),
                        tf: str = Query("", max_length=20), feature: str = Query("", max_length=200),
                        version: str = Query("", max_length=120), date_from: str = Query("", max_length=40),
                        date_to: str = Query("", max_length=40)):
        return _preset_call(lambda config, db: features_mod.values(db, as_of, symbol, tf, feature, version, date_from, date_to))

    @app.get("/api/features/series")
    def features_series(symbol: str = Query(..., max_length=64), tf: str = Query(..., max_length=20),
                        feature: List[str] = Query(...), as_of: str = Query(..., max_length=40),
                        date_from: str = Query("", max_length=40), date_to: str = Query("", max_length=40),
                        version: str = Query("", max_length=120), page_size: int = Query(500, ge=1, le=5000),
                        cursor: str = Query("", max_length=2000)):
        return _preset_call(lambda config, db: features_mod.series(db, symbol, tf, feature, as_of, date_from, date_to,
                                                                   version, page_size, cursor))

    @app.get("/api/features/context")
    def features_context(symbol: str = Query(..., max_length=64), tf: str = Query(..., max_length=20),
                         as_of: str = Query(..., max_length=40), features: str = Query("", max_length=8000),
                         version: str = Query("", max_length=120)):
        return _preset_call(lambda config, db: features_mod.context(db, symbol, tf, as_of, features, version))

    @app.get("/api/features/export")
    def features_export(symbol: str = Query(..., max_length=64), tf: str = Query(..., max_length=20),
                        as_of: str = Query(..., max_length=40), features: str = Query("", max_length=8000),
                        version: str = Query("", max_length=120), date_from: str = Query("", max_length=40),
                        date_to: str = Query("", max_length=40)):
        result = _preset_call(lambda config, db: features_mod.export(db, config, symbol, tf, as_of, features, version,
                                                                     date_from, date_to))
        if not isinstance(result, dict):
            return result
        return _download(result, "text/csv")

    @app.get("/api/features/stored-sources")
    def features_stored_sources():
        return _preset_call(lambda config, db: features_mod.stored_sources(db))

    @app.get("/api/features/stored-observations")
    def features_stored_observations(manifest: str = Query("", max_length=80),
                                     as_of: str = Query("", max_length=64),
                                     mean_period: int = Query(3)):
        return _preset_call(lambda config, db: features_mod.stored_observations(db, manifest, as_of, mean_period))

    @app.get("/api/features/macro-sources")
    def features_macro_sources():
        return features_mod.macro_sources()

    @app.get("/api/features/super-atr-capabilities")
    def features_super_atr_capabilities():
        try:
            return features_mod.super_atr_capabilities(ctx.config)
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.post("/api/features/materialize")
    async def features_materialize(request: Request):
        body = await _body(request)
        try:
            job = await run_in_threadpool(feature_jobs.submit, ctx, body)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("características", f"Materialização de {job['request']['symbol']} {job['request']['timeframe']} iniciada.")
        return JSONResponse(job, status_code=202)

    @app.get("/api/features/materialize/{job_id}")
    def features_materialize_state(job_id: str):
        job = feature_jobs.get(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Materialização não encontrada."}, status_code=404)
        return features_mod.Materializations.public(job)

    @app.delete("/api/features/materialize/{job_id}")
    def features_materialize_drop(job_id: str):
        job = feature_jobs.cancel(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Materialização não encontrada."}, status_code=404)
        return features_mod.Materializations.public(job)

    # --- Laboratório › Consultas da base (mt5x laboratory catalog|inventory|sources|derived|runs|compare-runs|
    #     preset-assets|matrix|target) e Relações salvas (analytics features relation-list|relation-result) ------
    from . import lab_queries as labq

    @app.get("/api/lab/catalog")
    def lab_catalog():
        return ctx.cached("lab_catalog", 300, labq.catalog)

    @app.get("/api/lab/inventory")
    def lab_inventory(query: str = Query("", max_length=200), family: str = Query("", max_length=60),
                      state: str = Query("", max_length=20), symbol: str = Query("", max_length=64),
                      tf: str = Query("", max_length=20), page_size: int = Query(50, ge=1, le=500),
                      cursor: str = Query("", max_length=2000)):
        return _preset_call(lambda config, db: labq.inventory(db, query, family, state, symbol, tf, page_size, cursor))

    @app.get("/api/lab/sources")
    def lab_sources():
        return _preset_call(lambda config, db: labq.sources(db))

    @app.get("/api/lab/derived")
    def lab_derived(symbol: str = Query("", max_length=64), tf: List[str] = Query([]), start: str = Query("", max_length=40),
                    end: str = Query("", max_length=40), head: int = Query(0, ge=0, le=500), relations: bool = False,
                    feature: List[str] = Query([]), strategy: str = Query("", max_length=60),
                    as_of: str = Query("", max_length=40)):
        return _preset_call(lambda config, db: labq.derived(db, symbol, tf, start, end, head, relations, feature or None,
                                                            strategy, as_of))

    @app.get("/api/lab/runs")
    def lab_runs(offset: int = Query(0, ge=0, le=1000000), limit: int = Query(50, ge=1, le=500)):
        return _preset_call(lambda config, db: labq.runs(db, offset, limit))

    @app.get("/api/lab/compare-runs")
    def lab_compare_runs(run: List[str] = Query(...), mode: str = Query(..., pattern="^(same_asset|same_preset)$")):
        return _preset_call(lambda config, db: labq.compare_runs(db, run, mode))

    @app.get("/api/lab/compare-runs.html")
    def lab_compare_runs_html(run: List[str] = Query(...), mode: str = Query(..., pattern="^(same_asset|same_preset)$")):
        result = _preset_call(lambda config, db: labq.compare_runs_html(db, run, mode))
        if not isinstance(result, dict):
            return result
        return _download(result, "text/html")

    @app.get("/api/lab/preset-assets")
    def lab_preset_assets(robot: str = Query(..., max_length=200)):
        return _preset_call(lambda config, db: labq.preset_assets(db, robot))

    @app.get("/api/lab/saved-relations")
    def lab_saved_relations(symbol: str = Query("", max_length=64), tf: str = Query("", max_length=32),
                            analysis_id: str = Query("", max_length=64), page_size: int = Query(25),
                            cursor: str = Query("", max_length=8000)):
        return _preset_call(lambda config, db: labq.saved_relations(db, symbol, tf, analysis_id, page_size, cursor))

    @app.get("/api/lab/saved-relations/{analysis_id}")
    def lab_saved_relation(analysis_id: str):
        return _preset_call(lambda config, db: labq.saved_relation(db, analysis_id))

    @app.get("/api/studies/{study_id}/matrix")
    def lab_matrix(study_id: str, revision: Optional[int] = Query(None, ge=1), lag: int = Query(0, ge=0, le=100)):
        return _preset_call(lambda config, db: labq.matrix(db, study_id, revision, lag))

    @app.get("/api/studies/{study_id}/target")
    def lab_target(study_id: str, revision: Optional[int] = Query(None, ge=1), horizon: int = Query(1, ge=1, le=100)):
        return _preset_call(lambda config, db: labq.target(db, study_id, revision, horizon))

    @app.get("/api/data/tables")
    def data_tables():
        return _with_db(data_mod.tables)

    @app.get("/api/data/quality")
    def data_quality_report(table: str = Query(..., max_length=200), all: bool = False, details: bool = False):
        return _with_db(lambda db: data_mod.quality(db, table, show_all=all, details=details))

    @app.get("/api/data/local-quality")
    def data_local_quality(table: str = Query(..., max_length=200)):
        return _with_db(data_mod.local_quality, table)

    @app.post("/api/data/resample")
    async def data_resample(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, data_mod.resample, body)
        if isinstance(result, dict):
            ctx.events.add("dados", f"Resample: {len(result['resampled'])} série(s) montada(s), "
                                    f"{len(result['failed'])} ativo(s) com falha.")
        return result

    @app.get("/api/data/export")
    def data_export(table: str = Query(..., max_length=200), format: str = Query("csv", max_length=10),
                    start: str = Query("", max_length=10), end: str = Query("", max_length=10)):
        result = _with_db(lambda db: data_mod.export(db, table, format, start=start, end=end))
        if not isinstance(result, dict):
            return result
        return _download(result, MEDIA.get(Path(result["filename"]).suffix, "application/octet-stream"))

    @app.get("/api/data/export-many")
    def data_export_many(table: List[str] = Query(...), format: str = Query("xlsx", max_length=10),
                         start: str = Query("", max_length=10), end: str = Query("", max_length=10)):
        result = _with_db(lambda db: data_mod.export_many(db, table, format, start=start, end=end))
        if not isinstance(result, dict):
            return result
        return _download(result, MEDIA.get(Path(result["filename"]).suffix, "application/octet-stream"))

    # --- Configurações › Recursos (mt5x resources: status, scan, archives, backups, files, history e ações --yes) ---
    from . import resources_view as resources_mod

    @app.get("/api/resources/status")
    def resources_status():
        return _preset_call(resources_mod.status)

    @app.get("/api/resources/scan")
    def resources_scan(rules: str = Query("", max_length=400), selected: str = Query("", max_length=2000)):
        return _preset_call(resources_mod.scan, rules, selected)

    @app.get("/api/resources/archives")
    def resources_archives():
        return _preset_call(resources_mod.archives)

    @app.get("/api/resources/backups")
    def resources_backups():
        return _preset_call(resources_mod.backups)

    @app.get("/api/resources/files")
    def resources_files():
        return _preset_call(resources_mod.old_files)

    @app.get("/api/resources/settings")
    def resources_settings():
        return _preset_call(lambda config, db: resources_mod.settings(config))

    @app.post("/api/resources/limits")
    async def resources_limits(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, lambda config, db: resources_mod.save_limits(ctx, body))
        if isinstance(result, dict):
            ctx.events.add("recursos", f"Limites e retenção por ativo gravados em {result['saved']}.")
        return result

    @app.post("/api/resources/automation")
    async def resources_automation(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, lambda config, db: resources_mod.save_automation(ctx, body))
        if isinstance(result, dict):
            ctx.events.add("recursos", f"Automação gravada em {result['saved']}: "
                                       f"{'ligada' if result['values']['auto_enabled'] == 'true' else 'desligada'}.")
        return result

    @app.post("/api/resources/cycle")
    async def resources_cycle():
        return await run_in_threadpool(_preset_call, lambda config, db: resources_mod.run_cycle(ctx))

    @app.get("/api/resources/folders")
    def resources_folders():
        return _preset_call(resources_mod.folders)

    @app.get("/api/resources/history")
    def resources_history(limit: int = Query(30, ge=1, le=500)):
        return _with_db(resources_mod.history, limit)

    RESOURCE_CONFIRM = {
        "backup": "Fazer agora uma cópia conferida da base? As cópias mais velhas além da retenção são apagadas.",
        "vacuum": "Otimizar a base agora? No SQLite exige disco livre do tamanho da base e bloqueia escritas enquanto roda.",
        "archive": "Arquivar e retirar da base as tabelas escolhidas? O arquivo guarda os dados e Restaurar devolve a tabela.",
        "restore": "Devolver à base a tabela deste arquivo? Nada existente é sobrescrito.",
        "orphans": "Remover os registros de controle que apontam para tabelas que não existem mais? Nenhum dado de série sai.",
        "files": "Apagar os logs e as exportações mais velhos que a retenção de [RESOURCES]? Isto não pode ser desfeito.",
        "restore-backup": "Trocar a BASE INTEIRA por esta cópia? O estado atual é guardado antes numa cópia de segurança; "
                          "tudo o que foi gravado depois da cópia escolhida sai da base.",
    }

    @app.post("/api/resources/backup")
    async def resources_backup(request: Request):
        body = await _body(request) or {}
        if not body.get("confirm"):
            return JSONResponse({"error": RESOURCE_CONFIRM["backup"], "confirm": "backup"}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.backup)
        if isinstance(result, dict):
            ctx.events.add("recursos", f"Cópia da base: {'feita' if result.get('ok') else 'não feita'}.")
        return result

    @app.post("/api/resources/vacuum")
    async def resources_vacuum(request: Request):
        body = await _body(request) or {}
        if not body.get("confirm"):
            return JSONResponse({"error": RESOURCE_CONFIRM["vacuum"], "confirm": "vacuum"}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.vacuum)
        if isinstance(result, dict):
            ctx.events.add("recursos", f"Otimizar base: {'feito' if result.get('ok') else 'não feito'}.")
        return result

    @app.post("/api/resources/archive")
    async def resources_archive(request: Request):
        body = await _body(request) or {}
        if not body.get("confirm"):
            return JSONResponse({"error": RESOURCE_CONFIRM["archive"], "confirm": "archive"}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.archive, body.get("tables"), body.get("rules"))
        if isinstance(result, dict):
            ok = sum(1 for r in result["results"] if r.get("ok"))
            ctx.events.add("recursos", f"Arquivadas {ok} de {len(result['results'])} tabela(s).", "WARNING")
        return result

    @app.post("/api/resources/restore")
    async def resources_restore(request: Request):
        body = await _body(request) or {}
        if not body.get("confirm"):
            return JSONResponse({"error": RESOURCE_CONFIRM["restore"], "confirm": "restore"}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.restore, str(body.get("path", "")))
        if isinstance(result, dict):
            ctx.events.add("recursos", f"Restaurar arquivo: {result.get('table')} {'ok' if result.get('ok') else 'não restaurada'}.")
        return result

    @app.get("/api/resources/orphans")
    def resources_orphans():
        return _preset_call(resources_mod.orphans)

    @app.post("/api/resources/orphans")
    async def resources_clean_orphans(request: Request):
        body = await _body(request) or {}
        if not body.get("confirm"):
            return JSONResponse({"error": RESOURCE_CONFIRM["orphans"], "confirm": "orphans"}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.clean_orphans)
        if isinstance(result, dict):
            ctx.events.add("recursos", f"Registros órfãos removidos: {result.get('removed')}.")
        return result

    @app.post("/api/resources/trim")
    async def resources_trim(request: Request):
        body = await _body(request) or {}
        plan = await run_in_threadpool(_preset_call, resources_mod.trim_plan, body.get("tables"), body.get("days"))
        if not isinstance(plan, dict):
            return plan
        lines = "; ".join(f"{t}: manter os últimos {d} dias" for t, d in plan["would_trim"].items())
        if not body.get("confirm"):
            return JSONResponse({"error": f"Aparar agora? {lines}. As linhas mais velhas vão para o arquivo e saem da "
                                          "base; Restaurar devolve.", "confirm": "trim", **plan}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.trim, plan["would_trim"])
        if isinstance(result, dict):
            ok = sum(1 for r in result["results"] if r.get("ok"))
            ctx.events.add("recursos", f"Aparadas {ok} de {len(result['results'])} tabela(s).", "WARNING")
        return result

    @app.post("/api/resources/files")
    async def resources_clean_files(request: Request):
        body = await _body(request) or {}
        if not body.get("confirm"):
            return JSONResponse({"error": RESOURCE_CONFIRM["files"], "confirm": "files"}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.clean_files)
        if isinstance(result, dict):
            ctx.events.add("recursos", f"Arquivos antigos apagados: {result.get('removed')}.", "WARNING")
        return result

    @app.post("/api/resources/restore-backup")
    async def resources_restore_backup(request: Request):
        body = await _body(request) or {}
        from . import activity_view, backtests_view, campaigns, data_tools, experiments, patterns, robots_view, trades_view
        busy = [j for j in activity_view.jobs(_job_registries()) if j["active"]]
        # Trabalhos síncronos (backtest, resample, prévia, avaliação) seguram um lock do módulo enquanto rodam.
        busy += [name for name, lock in (("backtest de estratégia", backtests_view._RUNNING), ("backtest de robô", robots_view._RUNNING),
                                         ("resample", data_tools._RESAMPLING), ("prévia de campanha", campaigns._PREVIEW),
                                         ("avaliação de experimento", experiments._EVALUATING),
                                         ("avaliação de padrão", patterns._EVALUATING),
                                         ("livro de operações", trades_view._RUNNING),
                                         ("bateria de segurança", robots_view._BATTERY)) if lock.locked()]
        if busy:                                   # o serviço exige extrações e backtests parados
            return JSONResponse({"ok": False, "state": "trabalho_em_andamento",
                                 "message": f"Há {len(busy)} trabalho(s) em andamento (veja Atividade); pare-os antes de "
                                            "voltar a uma cópia."}, status_code=409)
        if not body.get("confirm"):
            return JSONResponse({"error": RESOURCE_CONFIRM["restore-backup"], "confirm": "restore-backup"}, status_code=428)
        result = await run_in_threadpool(_preset_call, resources_mod.restore_backup, str(body.get("path", "")))
        if isinstance(result, dict):
            with ctx._cache_lock:                  # inventário, catálogo e estudos em cache vinham da base anterior
                ctx._cache.clear()
            ctx.events.add("recursos", "Base trocada por uma cópia." if result.get("ok")
                           else f"Voltar à cópia não feito: {result.get('error')}", "WARNING")
        return result

    @app.get("/api/doctor")
    def doctor():
        return resources_mod.doctor()

    # --- Robôs: detalhe, backtest Python, reler e importar (mt5x robots e painel do robô do Tk) ---------------
    from . import robots_view as robots_mod

    @app.post("/api/robots/import")
    async def robots_import(request: Request):
        body = await _body(request) or {}
        result = await run_in_threadpool(_with_db, robots_mod.import_path, body.get("path"))
        if isinstance(result, dict):
            with ctx._cache_lock:
                ctx._cache.pop("robots", None)
            ctx.events.add("robos", f"Importado(s) {len(result['robots'])} robô(s): " + ", ".join(r["name"] for r in result["robots"][:8]))
        return result

    # Um monitor por aplicativo. Um leitor da simulação não precisa carregar o motor de indicadores.
    signal_monitor = None
    signal_lock = threading.Lock()

    @app.get("/api/robots/super-atr/signals")
    def super_atr_live(symbol: str = Query(..., min_length=1, max_length=64), timeframe: str = Query("M15", max_length=3)):
        nonlocal signal_monitor
        with signal_lock:
            if signal_monitor is None:
                from mt5_extracao.robots.super_atr_signals import SuperAtrSignals
                signal_monitor = SuperAtrSignals()
        try:
            return signal_monitor.poll(
                symbol, timeframe, ctx.gateway.account_identity,
                lambda name, count: ctx.gateway.rates(name, Timeframe.M1.mt5, count))
        except ValueError as error:
            raise HTTPException(400, str(error)) from error

    @app.get("/api/robots/policy/launch")
    def robot_launch_policy():
        from mt5_extracao.robots.controls import real_policy
        return dict(real_policy(ctx.config), launch_available=False, source="configuracao_da_sessao")

    @app.get("/api/robots/{key}")
    def robot_detail(key: str, preset: str = Query("", max_length=200)):
        return _preset_call(robots_mod.detail, key, preset)

    @app.post("/api/robots/{key}/battery")
    async def robot_battery(key: str, request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_preset_call, robots_mod.battery, key, body)
        if isinstance(result, dict):
            ctx.invalidate_results()
            report = result["battery"]
            ctx.events.add("robos", f"Bateria de segurança de {key}: {'aprovada' if report['approved'] else 'reprovada'}.",
                           "INFO" if report["approved"] else "WARNING")
        return result

    @app.get("/api/robots/{key}/contract")
    def robot_contract(key: str):
        return _preset_call(robots_mod.contract, key)

    @app.get("/api/robots/{key}/files")
    def robot_files(key: str):
        return _preset_call(robots_mod.files, key)

    from . import individual
    individuals = individual.Individuals()

    def run_one(kind, key, body, ident=None, restart=None):
        robot = kind == "robot"
        args = (robots_mod.backtest, key, body) if robot else (backtests_mod.strategy_backtest, body)
        result = ctx.backtest_monitor.single("Robô" if robot else "Estratégia", key, body,
                                             _preset_call, *args, ident=ident, restart=restart)
        if isinstance(result, dict):
            if robot:
                ctx.invalidate_results()
            run = result["run"] if robot else result
            ctx.events.add("robos" if robot else "backtest",
                           f"Backtest {key or run['strategy']} em {run['symbol']} {run['timeframe']}: "
                           f"{run['metrics']['trades']} operações.",
                           reference={"type": "individual", "id": ident} if ident else None)
        elif restart:
            ctx.events.add("backtest", "Retomada recusada. Confira plano, recursos e revisão.", "WARNING")
        return result

    def restart_one(kind, saved, bid, modes):
        key = saved["key"] if kind == "robot" else None
        return individuals.submit(kind, lambda ident: run_one(kind, key, saved["body"], ident, (saved, modes)),
                                  ident=bid)

    async def individual_request(kind, key, request, background):
        body = await _body(request) or {}
        if not background:
            return await run_in_threadpool(run_one, kind, key, body)
        try:
            return JSONResponse(individuals.submit(kind, lambda ident: run_one(kind, key, body, ident)),
                                status_code=202)
        except ValueError as error:
            return JSONResponse({"error": str(error)}, status_code=409)

    @app.post("/api/robots/{key}/backtest")
    async def robot_backtest(key: str, request: Request, background: bool = False):
        return await individual_request("robot", key, request, background)

    # --- Dossiê: fotografia do Dashboard Contínuo (mt5x dashboard, modo ativo ou robô) e o documento HTML ----------
    from . import dossier_view as dossier_mod

    @app.get("/api/dossier/options")
    def dossier_options():
        return _preset_call(dossier_mod.options)

    @app.get("/api/dossier/runs")
    def dossier_runs(robot: str = Query(..., min_length=1, max_length=256),
                     as_of: str = Query(..., min_length=1, max_length=50)):
        return _with_db(dossier_mod.robot_runs, robot, as_of)

    @app.post("/api/dossier")
    async def dossier_generate(request: Request):
        body = await _body(request)
        result = await run_in_threadpool(_with_db, dossier_mod.generate, body)
        if isinstance(result, dict):
            subject = result["subject"]
            ctx.events.add("dossie", f"Fotografia {result['snapshot_id'][:12]}: "
                                     f"{subject.get('robot_key') or subject.get('symbol')} no corte {result['as_of_utc']}.",
                           reference={"type": "dossier", "id": result["snapshot_id"], "cut": result["as_of_utc"]})
        return result

    @app.get("/api/dossier/{snapshot_id}.html")
    def dossier_document(snapshot_id: str, download: bool = False, plus_layout: bool = False):
        try:
            html, csp, snapshot = dossier_mod.document(snapshot_id, plus_layout=plus_layout and not download)
        except studies_mod.StudyError as error:
            return _study_error(error)
        headers = {"Content-Security-Policy": csp, "Cache-Control": "no-store"}
        if download:
            headers["Content-Disposition"] = f'attachment; filename="{dossier_mod.filename(snapshot)}"'
        return Response(html, media_type="text/html; charset=utf-8", headers=headers)

    # --- Visão geral: carteira com risco até o stop (mt5x portfolio [--guardian]) e a trava PARAR TUDO, em leitura -----
    from . import cockpit_view as cockpit_mod

    @app.get("/api/cockpit")
    def cockpit():
        return _preset_call(lambda config, db: cockpit_mod.cockpit(config, db, ctx.gateway))

    # --- Backtests: mt5x strategies, mt5x backtest e o lote robôs × ativos × TFs (diálogo do Tk e painel) ----------
    from . import backtests_view as backtests_mod
    backtest_batches = backtests_mod.BacktestBatches(peer=base_batteries)
    app.state.backtest_batches = backtest_batches

    from .backtest_resume import Recovery
    recovery = Recovery()

    @app.post("/api/backtests/monitor")
    async def backtest_control(request: Request, offset: int = Query(0, ge=0, le=10**7),
                               limit: Optional[int] = Query(None, ge=1, le=100)):
        action = await _body(request)
        if not isinstance(action, dict):
            return JSONResponse({"error": "Controle inválido."}, status_code=400)
        if action == {"action": "recover"}:
            handlers = {
                "strategy": lambda body, bid, modes: restart_one("strategy", body, bid, modes),
                "robot": lambda body, bid, modes: restart_one("robot", body, bid, modes),
                "batch": lambda body, bid, modes: backtest_batches.submit(ctx, body, recovery_id=bid, controls=modes),
                "base": lambda body, bid, modes: base_batteries.submit(ctx, body, _forget_base_extras,
                                                                     recovery_id=bid, controls=modes),
                "campaign": lambda body, bid, modes: campaign_runs.submit(ctx, body, controls=modes),
            }
            return await run_in_threadpool(recovery.recover, ctx, handlers)
        if set(action) != {"revision", "action", "target"}:
            return JSONResponse({"error": "Informe revisão e escopo do comando."}, status_code=400)
        try:
            return await run_in_threadpool(ctx.backtest_monitor.control, offset=offset, limit=limit, **action)
        except ValueError as error:
            return JSONResponse({"error": str(error)}, status_code=409)

    @app.get("/api/backtests/monitor")
    def backtest_monitor(details: bool = True, offset: int = Query(0, ge=0, le=10**7),
                         limit: Optional[int] = Query(None, ge=1, le=100)):
        return ctx.backtest_monitor.snapshot(details, offset=offset, limit=limit)

    @app.get("/api/backtests/comparison")
    def comparison_catalog():
        from .comparison import catalog
        return _with_db(catalog, ctx.config_path, ctx.config)

    @app.get("/api/backtests/comparison/native")
    def comparison_native(kind: str, day: str = ""):
        from .comparison_native import options
        return _with_db(options, ctx.config, kind, day)

    @app.get("/api/backtests/comparison/series")
    def comparison_results(start: str, end: str, interval: str, run: list[str] = Query(...),
                           side: list[int] = Query(...)):
        from .comparison import compare
        if len(run) != len(side):
            raise HTTPException(422, "Confira o lado de cada série.")
        selection = [dict(id=key, side=direction) for key, direction in zip(run, side)]
        return _with_db(compare, ctx.config_path, dict(start=start, end=end, interval=interval, runs=selection), ctx.config)

    @app.get("/api/backtests/strategies")
    def backtest_strategies():
        return ctx.cached("strategies_info", 3600, backtests_mod.strategies)

    @app.get("/api/backtests/options")
    def backtest_options():
        return _preset_call(backtests_mod.options)

    @app.get("/api/backtests/strategy-review")
    def strategy_review(symbol: str = Query(..., max_length=128), timeframe: str = Query(..., max_length=32),
                        strategy: str = Query(..., max_length=128), params_json: str = Query("{}", max_length=4000),
                        date_from: str = Query("", max_length=10), date_to: str = Query("", max_length=10)):
        try:
            params = json.loads(params_json)
        except (ValueError, TypeError):
            return JSONResponse({"message":"Parâmetros JSON inválidos."},status_code=400)
        return _preset_call(backtests_mod.strategy_review, dict(symbol=symbol,timeframe=timeframe,strategy=strategy,
                              params=params,date_from=date_from,date_to=date_to))

    @app.post("/api/backtests/strategy")
    async def backtest_strategy(request: Request, background: bool = False):
        return await individual_request("strategy", None, request, background)

    @app.get("/api/backtests/individuals")
    def individual_history(offset: int = Query(0, ge=0)):
        return _with_db(individual.history, offset)

    @app.get("/api/backtests/individuals/{ident}")
    def individual_result(ident: str):
        status = individuals.status(ident)
        if status:
            return JSONResponse(status, status_code=202 if status["state"] == "running" else 409)
        try:
            result = _with_db(individual.read, ident)
        except studies_mod.StudyError as error:
            return _study_error(error)
        if result is None:
            return JSONResponse({"error": "Resultado individual ausente."}, status_code=404)
        return result

    @app.get("/api/backtests/book")
    def backtest_books(offset: int = Query(0, ge=0, le=10000000),
                       series_of: Optional[str] = Query(None, min_length=1, max_length=128)):
        from . import run_book
        return _with_db(run_book.history, offset, series_of)

    from .run_book import BookReader
    book_reader = BookReader()

    @app.get("/api/backtests/book/{run_id}")
    def backtest_book(run_id: str, offset: int = Query(0, ge=0, le=10000000)):
        return _with_db(book_reader, run_id, offset)

    @app.get("/api/backtests/ultra/attempts/{plan}")
    def ultra_attempts(plan: str):
        from .ultra_view import attempts
        return _with_db(attempts, plan)

    @app.get("/api/backtests/ultra/files/{attempt}/{kind}")
    def ultra_file(attempt: str,kind: str):
        from .ultra_view import download
        data = _preset_call(download, attempt, kind)
        if not isinstance(data, bytes):
            return data
        return Response(data,media_type="application/json",
                        headers={"Content-Disposition":f'attachment; filename="ultra-{kind}-{attempt}.json"'})


    @app.get("/api/backtests/ultra/groups/{run_id}")
    def ultra_cohort(run_id: str):
        from .ultra_view import options
        return _with_db(options, run_id)

    @app.get("/api/backtests/ultra/plans/{ident}")
    def ultra_plan(ident: str, download: bool = False):
        from .ultra_view import document
        from mt5_extracao.experiments.schema import encoded
        data = _with_db(document, ident, download)
        if download and isinstance(data, dict):
            return Response(encoded(data), media_type="application/json",
                            headers={"Content-Disposition": f'attachment; filename="ultra-{ident[:16]}.json"'})
        return data


    @app.get("/api/backtests/candidates/{run_id}")
    def research_candidate(run_id: str):
        from . import candidate_view
        return _preset_call(candidate_view.overview, run_id)

    @app.get("/api/backtests/candidates/{run_id}/file")
    def research_document(run_id: str, comparison: str = Query("", max_length=64)):
        from . import candidate_view
        result = _with_db(candidate_view.export, run_id, comparison)
        if not isinstance(result, dict):
            return result
        return Response(result["data"], media_type="application/json",
                        headers={"Content-Disposition": f'attachment; filename="{result["filename"]}"'})

    @app.post("/api/backtests/tester")
    async def research_tester(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        try:
            job = await run_in_threadpool(validation_jobs.submit, ctx, body, native=True)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("validacao", "Solicitada sessão exclusiva de pesquisa no Tester DEMO.")
        return JSONResponse(job, status_code=202)

    @app.post("/api/backtests/review")
    async def backtest_batch_review(request: Request):
        body = await _body(request)
        try:
            return await run_in_threadpool(backtest_batches.review, ctx, body)
        except studies_mod.StudyError as error:
            return _study_error(error)

    @app.post("/api/backtests/batches")
    async def backtest_batch_submit(request: Request):
        body = await _body(request)
        try:
            job = await run_in_threadpool(backtest_batches.submit, ctx, body)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("backtest", f"Lote {job['batch_id'][:12]} pedido: {job['total']} teste(s).")
        return JSONResponse(job, status_code=202)

    @app.post("/api/backtests/batches/{batch_id}/resume")
    async def resume_backtest_batch(batch_id: str, request: Request):
        body = await _body(request)
        try:
            job = await run_in_threadpool(backtest_batches.resume, ctx, batch_id, body)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("backtest", f"Retomada do lote {job['batch_id'][:12]} pela revisão confirmada.")
        return JSONResponse(job, status_code=202)

    @app.get("/api/backtests/batches")
    def latest_backtest_batch(offset: int = Query(0, ge=0, le=10**7), limit: Optional[int] = Query(None, ge=1, le=100)):
        return {"latest": backtest_batches.latest(ctx.db, offset=offset, limit=limit)}

    @app.get("/api/backtests/batches/{job_id}")
    def backtest_batch_state(job_id: str, offset: int = Query(0, ge=0, le=10**7),
                             limit: Optional[int] = Query(None, ge=1, le=100)):
        job = backtest_batches.get(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente",
                                 "message": "Lote não encontrado (a prévia foi reiniciada?)."}, status_code=404)
        return backtests_mod.BacktestBatches.public(job, offset=offset, limit=limit)

    @app.delete("/api/backtests/batches/{job_id}")
    def backtest_batch_drop(job_id: str):
        job = backtest_batches.cancel(job_id)
        if job is None:
            return JSONResponse({"ok": False, "state": "trabalho_ausente", "message": "Lote não encontrado."},
                                status_code=404)
        return backtests_mod.BacktestBatches.public(job)

    # --- Performance · livro de operações dos robôs (mt5x trades) ----------------------------------------------
    from . import trades_view as trades_mod

    def _object(body):
        return body if isinstance(body, dict) else {}

    @app.get("/api/trades/runs")
    def trades_runs():
        return _preset_call(lambda config, db: trades_mod.runs(db))

    @app.get("/api/trades/qualification")
    def trades_qualification(run: str = Query(..., min_length=1, max_length=200),
                             preset: Optional[str] = Query(None, max_length=200)):
        return _preset_call(trades_mod.qualification, run, preset)

    @app.get("/api/trades/modes")
    def trades_modes():
        return trades_mod.modes()

    @app.post("/api/trades/import")
    async def trades_import(request: Request):
        body = _object(await _body(request))
        result = await run_in_threadpool(_preset_call, lambda config, db: trades_mod.import_runs(db, body))
        if isinstance(result, dict):
            ctx.events.add("livro de operações", f"{result['runs']} run(s) importado(s), {result['trades']} operação(ões); "
                                                 f"{result['skipped']} já estavam no livro ou são auxiliares.")
        return result

    @app.post("/api/trades/trajectory")
    async def trades_trajectory(request: Request):
        body = _object(await _body(request))
        return await run_in_threadpool(_preset_call, trades_mod.trajectory, body)

    @app.post("/api/trades/report")
    async def trades_report(request: Request):
        body = _object(await _body(request))
        return await run_in_threadpool(_preset_call, trades_mod.report, body)

    @app.post("/api/trades/insights")
    async def trades_insights(request: Request):
        body = _object(await _body(request))
        result = await run_in_threadpool(_preset_call, trades_mod.insights, body)
        if isinstance(result, dict) and body.get("save") is True:
            ctx.events.add("livro de operações", f"Insights de {result['scope']} gravados ({len(result['insights'])}).")
        return result

    @app.post("/api/trades/simulate")
    async def trades_simulate(request: Request):
        body = _object(await _body(request))
        result = await run_in_threadpool(_preset_call, trades_mod.simulate, body)
        if isinstance(result, dict) and result.get("proposal"):
            ctx.events.add("livro de operações", f"Proposta de regras de {result['scope']} gravada em {result['proposal']}.")
        return result

    @app.post("/api/trades/compare")
    async def trades_compare(request: Request):
        body = _object(await _body(request))
        return await run_in_threadpool(_preset_call, trades_mod.compare, body)

    @app.get("/api/trades/calendar")
    def trades_calendar_status():
        return _preset_call(lambda config, db: trades_mod.calendar_status(db))

    @app.post("/api/trades/calendar/import")
    async def trades_calendar_import(request: Request):
        body = _object(await _body(request))
        result = await run_in_threadpool(_preset_call, trades_mod.calendar_import, body)
        if isinstance(result, dict):
            ctx.events.add("calendário econômico", f"{result['events']} evento(s) importado(s) da fonte {result['source']}.")
        return result

    # --- Atividade: fila de trabalhos, mt5x status, mt5x audit e mt5x commands -----------------------------------
    from . import activity_view as activity_mod

    @app.get("/api/activity/jobs")
    def activity_jobs():
        return {"items": activity_mod.jobs(_job_registries())}

    @app.delete("/api/activity/jobs/{kind}/{job_id}")
    def activity_job_cancel(kind: str, job_id: str):
        try:
            row = activity_mod.cancel(_job_registries(), kind, job_id)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("atividade", f"Cancelamento pedido: {row['kind_label']} {row['title']}.",
                       reference={"type": "job", "id": row["job_id"], "kind": row["kind"]})
        return row

    @app.get("/api/activity/status")
    def activity_status():
        return _preset_call(activity_mod.status)

    @app.get("/api/activity/audit")
    def activity_audit(fail_on: str = Query("alto", max_length=10), mt5: bool = False):
        account, note = activity_mod.account_for_audit(ctx.gateway) if mt5 else (None, None)
        try:
            data = activity_mod.audit(ctx.config, ctx.db, fail_on, account, note)
        except studies_mod.StudyError as error:
            return _study_error(error)
        summary = data["summary"]
        ctx.events.add("auditoria", f"Auditoria: {summary['failed']} achado(s) em {summary['total']} verificações; "
                                    f"bloqueiam (≥ {fail_on}): {len(data['blocking'])}.",
                       "WARNING" if data["blocking"] else "INFO")
        return data

    @app.get("/api/activity/commands")
    def activity_commands():
        return ctx.cached("cli_commands", 3600, activity_mod.commands)

    @app.get("/api/studies/{study_id}/protocol-template")
    def study_protocol_template(study_id: str, revision: Optional[int] = Query(None, ge=1)):
        return _with_db(studies_mod.protocol_template, study_id, revision)

    @app.post("/api/studies/{study_id}/protocols")
    async def study_protocol_register(study_id: str, request: Request, revision: Optional[int] = Query(None, ge=1)):
        try:
            body = await request.json()
        except ValueError:
            body = None
        definition = body.get("definition") if isinstance(body, dict) else None
        result = await run_in_threadpool(_with_db, studies_mod.protocol_register, study_id, definition, revision)
        if isinstance(result, dict):
            ctx.events.add("estudo", f"Protocolo {result['protocol_id'][:12]} registrado para {study_id}.")
        return result

    @app.post("/api/studies/{study_id}/protocols/{protocol_id}/evaluate")
    async def study_protocol_evaluate(study_id: str, protocol_id: str, request: Request,
                                      revision: Optional[int] = Query(None, ge=1)):
        try:
            body = await request.json()
        except ValueError:
            body = None
        key = body.get("key") if isinstance(body, dict) else None
        result = await run_in_threadpool(_with_db, studies_mod.protocol_evaluate, study_id, protocol_id, key, revision)
        if isinstance(result, dict):
            ctx.events.add("estudo", f"Protocolo {protocol_id[:12]} avaliado com a chave {key} ({result['tests_counted']} testes).")
        return result

    @app.get("/api/studies/{study_id}/protocols/{protocol_id}/receipts/{key}")
    def study_protocol_receipt(study_id: str, protocol_id: str, key: str, revision: Optional[int] = Query(None, ge=1)):
        return _with_db(studies_mod.protocol_receipt, study_id, protocol_id, key, revision)

    # Recibo de execução recalculado do run (determinístico) e guardado por pouco tempo: o candle e o HTML usam o
    # mesmo recibo sem refazer a conciliação a cada clique.
    def _execution(db, study_id, run_id, revision):
        return ctx.cached(f"execucao:{study_id}:{revision}:{run_id}", 120,
                          lambda: studies_mod.execution_receipt(db, study_id, run_id, revision))

    @app.get("/api/studies/{study_id}/candle/{index}")
    def study_candle(study_id: str, index: int, revision: Optional[int] = Query(None, ge=1),
                     run: str = Query("", max_length=200)):
        def read(db, *args):
            execution = _execution(db, study_id, run, revision) if run else None
            return studies_mod.candle(db, study_id, index, revision, execution=execution)
        return _with_db(read)

    @app.get("/api/studies/{study_id}/execution")
    async def study_execution(study_id: str, run: str = Query(..., min_length=1, max_length=200),
                              revision: Optional[int] = Query(None, ge=1)):
        def read(db):
            return studies_mod.execution_summary(_execution(db, study_id, run, revision))
        return await run_in_threadpool(_with_db, read)

    @app.get("/api/studies/{study_id}/execution.json")
    def study_execution_file(study_id: str, run: str = Query(..., min_length=1, max_length=200),
                             revision: Optional[int] = Query(None, ge=1)):
        def read(db):
            receipt = _execution(db, study_id, run, revision)
            return Response(json.dumps(receipt, ensure_ascii=False, allow_nan=False), media_type="application/json",
                            headers={"Content-Disposition": f'attachment; filename="execucao-{run[:12]}.json"'})
        return _with_db(read)

    @app.post("/api/studies/link-snapshot")
    async def study_link_snapshot(request: Request):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            body = await request.json()
        except ValueError:
            body = None
        text = body.get("snapshot") if isinstance(body, dict) else None
        try:
            result = await run_in_threadpool(studies_mod.import_link_snapshot, db, text)
        except studies_mod.StudyError as error:
            return _study_error(error)
        ctx.events.add("estudo", f"Snapshot {result['manifest_id'][:12]} importado para vínculo ({result['symbol']} {result['timeframe']}).")
        return result

    @app.post("/api/studies/{study_id}/verify")
    async def study_verify(study_id: str, revision: Optional[int] = Query(None, ge=1)):
        db = ctx.db
        if db is None:
            return JSONResponse({"ok": False, "state": "base_indisponivel", "message": ctx.db_error}, status_code=503)
        try:
            result = await run_in_threadpool(studies_mod.verify, db, study_id, revision)
        except studies_mod.StudyError as error:
            return _study_error(error)
        except ValueError as error:
            return JSONResponse({"ok": False, "state": "recusado_pelo_laboratorio", "message": str(error)},
                                status_code=422)
        ctx.events.add("estudo", f"Conferência {study_id} r{result['revision']}: "
                                 f"{'igual' if result['match'] else 'DIVERGENTE'} ao serviço canônico.",
                       "INFO" if result["match"] else "WARNING")
        return result

    # --- encerrar ---------------------------------------------------------------------------------------

    closing = False
    closing_lock = threading.Lock()

    @app.post("/api/shutdown")
    async def stop(request: Request):
        nonlocal closing
        try:
            body = await request.json()
        except ValueError:
            body = {}
        if not isinstance(body, dict) or body.get("confirm") is not True:
            return JSONResponse({"error": "Solicitar o encerramento desta sessão do Plus? As janelas que usam "
                                          "a mesma API perderão a conexão. O MT5 e os robôs não são afetados.",
                                 "confirm": "shutdown"}, status_code=428)
        if shutdown is None:
            return JSONResponse({"error": "Não há controle de encerramento para esta sessão. "
                                          "Feche a aba para sair desta janela."}, status_code=503)
        with closing_lock:
            if not closing:
                asyncio.get_running_loop().call_later(0.3, shutdown)
                closing = True
                ctx.events.add("sessão", "Encerramento pedido pela janela.")
        return JSONResponse({"ok": True, "state": "encerramento_solicitado"}, status_code=202)

    # --- WebSocket -------------------------------------------------------------------------------------

    async def release_market(params):
        if "stream" in params:
            # A aba pode fechar enquanto o ASGI cancela a tarefa. O book
            # obtido pela janela deve ser liberado também neste caso.
            from anyio import CancelScope
            with CancelScope(shield=True):
                await run_in_threadpool(params["stream"].close)

    @app.websocket("/api/ws")
    async def stream(websocket: WebSocket):
        from .market_flow import LIMITS
        await websocket.accept()
        hub.enter()
        subscriptions = {}           # nome completo -> (Topic, parâmetros, digest, leitura, sequência)

        async def publish(name, data, now, read_ms=None):
            topic, params, digest, _, seq = subscriptions[name]
            new = _digest(data)
            if new != digest:
                seq += 1
                if read_ms is not None:
                    data["interval_ms"] = round(topic.interval_s * 1000)
                    data["read_ms"] = read_ms
                    data["sent_at"] = time.time_ns() // 1_000_000
                event = {"type": "state", "topic": name, "class": topic.topic_class,
                         "time": _dt.datetime.now().isoformat(timespec="seconds"),
                         "seq": seq, "snapshot": seq == 1, "data": data}
                if "market_id" in params:
                    event["market_id"] = params["market_id"]
                await websocket.send_json(event)
            subscriptions[name] = (topic, params, new, now, seq)

        try:
            while True:
                # Dorme até a próxima coleta. Só a mesa visível pede a
                # frequência curta e a sessão mantém um único WebSocket.
                now = time.monotonic()
                delay = min((checked + topic.interval_s - now
                             for topic, _, _, checked, _ in subscriptions.values()
                             if topic.name in LIMITS), default=1.0)
                try:
                    message = await asyncio.wait_for(websocket.receive_json(), timeout=max(0.005, delay))
                except asyncio.TimeoutError:
                    message = None
                if message is not None:
                    await _handle(websocket, message, subscriptions)
                now = time.monotonic()
                exposure = None
                # A inscrição tardia de uma metade não pode manter ordens e
                # posições em ciclos distintos. As duas saem do mesmo recorte.
                pair = ("positions:principal", "orders:principal")
                paired = any(n in subscriptions and now - subscriptions[n][3] >= subscriptions[n][0].interval_s
                             for n in pair)
                for name, now in _poll_order(subscriptions, now):
                    topic, params, digest, checked, seq = subscriptions[name]
                    if topic.topic_class == topics_mod.DURABLE:
                        if checked and now - checked < topic.interval_s:
                            continue
                        if topic.name == "intents":
                            from . import simulation
                            import sqlite3
                            try:
                                items, gap, last = await run_in_threadpool(simulation.since, ctx.config_path, seq)
                            except (sqlite3.Error, OSError, ValueError, KeyError, TypeError):
                                await websocket.send_json({"type": "error", "topic": name,
                                                           "message": "Diário simulado indisponível."})
                                subscriptions.pop(name)
                                continue
                        else:
                            items, gap, last = ctx.events.since(seq)
                        if gap and not items:
                            await websocket.send_json({"type": "gap", "topic": name, "seq": last,
                                                       "class": topic.topic_class})
                        for item in items:
                            await websocket.send_json({"type": "event", "topic": name, "seq": item["seq"],
                                                       "class": topic.topic_class, "data": item, "gap": gap})
                            gap = False
                        # No canal de intenções, o campo de controle substitui o
                        # digest usado pelos tópicos de estado. O cursor só avança
                        # pelos recibos. Uma janela antiga não pede pontos de controle.
                        if digest and not items and not gap and now - params.get("checkpoint", -3) >= 3:
                            await websocket.send_json({"type": "checkpoint", "topic": name, "seq": last})
                            params["checkpoint"] = now
                        subscriptions[name] = (topic, params, digest, now, last)
                        continue
                    if now - checked < topic.interval_s and not (name in pair and paired):
                        continue
                    if topic.name in LIMITS:
                        # Não aguardar o livro para começar uma cotação. Se as duas
                        # leituras já venceram, aproveitar a mesma passagem pela ponte.
                        depth_name = None
                        if topic.name == "quote":
                            depth_name = next((key for key, (t, _, _, last, _) in subscriptions.items()
                                               if t.name == "depth" and now - last >= t.interval_s), None)
                        started = time.monotonic()
                        depth = None
                        if depth_name:
                            ladder = subscriptions[depth_name][1]["stream"]
                            data, depth = await run_in_threadpool(params["stream"].quote_with_depth, ladder)
                        else:
                            data = await run_in_threadpool(params["stream"].read)
                        read_ms = round((time.monotonic() - started) * 1000, 2)
                        if topic.name == "tape":
                            data["window_seconds"] = params["stream"].tape.seconds
                        await publish(name, data, now, read_ms)
                        if depth is not None:
                            await publish(depth_name, depth, now, read_ms)
                        continue
                    elif topic.name == "jobs":
                        data = await run_in_threadpool(activity_jobs)
                    elif topic.name in ("positions", "orders") and params["instance"] == "principal":
                        if exposure is None:
                            exposure = await run_in_threadpool(ctx.cached, "current_account_exposure", 0.25,
                                                               lambda: _current_exposure(ctx.gateway))
                        rows = exposure[topic.name]
                        data = {"available": rows is not None, "items": rows or [], "scope": exposure["scope"],
                                "reason": exposure["reason"] if rows is None else None}
                    else:
                        data = await run_in_threadpool(_topic_state, ctx, hub, topic.name, params)
                    if topic.name == "health" or (topic.name == "equity" and params.get("instance") == "principal"):
                        data["collector"] = app.state.sampler.status()
                    await publish(name, data, now)
        except WebSocketDisconnect:
            pass
        except Exception as error:      # falha de uma janela não derruba a API
            log.warning("WebSocket encerrado com erro: %s", error)
        finally:
            hub.leave()
            for _, params, *_ in subscriptions.values():
                await release_market(params)

    async def _handle(websocket, message, subscriptions):
        from .market_flow import LIMITS, MarketStream, valid
        if not isinstance(message, dict) or message.get("op") not in ("subscribe", "unsubscribe"):
            await websocket.send_json({"type": "error", "message": "Mensagem inválida."})
            return
        names = message.get("topics") or []
        if not isinstance(names, list) or len(names) > 30:
            await websocket.send_json({"type": "error", "message": "Lista de tópicos inválida."})
            return
        for name in names:
            try:
                topic, params = topics_mod.resolve(name)
            except topics_mod.UnknownTopic as error:
                await websocket.send_json({"type": "error", "topic": str(name)[:120], "message": str(error)})
                continue
            if message["op"] == "unsubscribe":
                previous = subscriptions.pop(name, None)
                if previous:
                    await release_market(previous[1])
                continue
            if name in subscriptions:
                continue
            if not topic.available or (topic.name == "intents" and name != "intents:simulacao"):
                await websocket.send_json({"type": "unavailable", "topic": name, "phase": topic.phase,
                                           "class": topic.topic_class,
                                           "message": f"Tópico previsto para a fase {topic.phase}."})
                continue
            cursor = 0
            if topic.name in LIMITS:
                used = sum(t.name == topic.name for t, *_ in subscriptions.values())
                try:
                    topic = topics_mod.market_pace(topic, message.get("market_pace", "standard"))
                except ValueError as error:
                    await websocket.send_json({"type": "error", "topic": name, "message": str(error)})
                    continue
                # Uma troca rápida de painel pode reassinar o mesmo tópico
                # com um estado da inscrição anterior ainda em trânsito.
                if "market_id" in message:
                    key = message["market_id"]
                    if type(key) is not int or not 0 < key <= 2**53 - 1:
                        await websocket.send_json({"type": "error", "topic": name,
                                                   "message": "Identificador da leitura inválido."})
                        continue
                    params["market_id"] = key
                if topic.name == "tape" and "tape_seconds" in message:
                    params["window_seconds"] = message["tape_seconds"]
                if used >= LIMITS[topic.name] or not valid(topic.name, params):
                    await websocket.send_json({"type": "error", "topic": name,
                                               "message": "Confira a instância, o ativo, o período e o limite da mesa."})
                    continue
                params["stream"] = MarketStream(ctx, topic.name, params)
            if topic.topic_class == topics_mod.DURABLE:
                cursors = message.get("since", {})
                cursor = cursors.get(name, 0) if isinstance(cursors, dict) else None
                if type(cursor) is not int or not 0 <= cursor <= 2**53 - 1:
                    await websocket.send_json({"type": "error", "topic": name,
                                               "message": "Cursor de eventos inválido."})
                    continue
            report_cursor = topic.name == "intents" and message.get("checkpoint") is True
            subscriptions[name] = (topic, params, True if report_cursor else None, 0.0, cursor)

    return app


def _topic_state(ctx, hub, name, params):
    if name == "health":
        data = ctx.health()
        data["ws_clients"] = hub.clients
        return data
    if name == "terminal":
        return ctx.gateway.status()
    if params.get("instance") != "principal":
        return {"available": False, "message": "Instância desconhecida nesta entrega (só 'principal')."}
    if name == "equity":
        from .equity import read
        return read(ctx, latest=True)
    if name == "account":
        status = ctx.gateway.status()
        return {"state": status["state"], "account": status.get("account")}
    return {"available": False}


def _current_exposure(gateway):
    """A origem acompanha posição e ordem e só é publicada se a conta continuou a mesma."""
    from .market_flow import feed_id
    before = gateway.status(fresh=True).get("account")
    if not before or not before.get("login") or not before.get("server"):
        return {"positions": None, "orders": None, "scope": None, "reason": "conta_indisponivel"}
    positions, orders = gateway.positions(), gateway.orders()
    after = gateway.status(fresh=True)
    current = after.get("account") or {}
    if (before["login"], before["server"]) != (current.get("login"), current.get("server")):
        return {"positions": None, "orders": None, "scope": None, "reason": "identidade_alterada"}
    for rows in (positions, orders):
        for item in rows or ():
            for field in ("ticket", "magic"):
                if type(item.get(field)) is int:
                    item[field + "_text"] = str(item[field])
    ping = (after.get("terminal") or {}).get("ping_last")  # MT5 expõe microssegundos
    scope = {"instance": "principal", "login": current["login"], "server": current["server"],
             "feed": feed_id((current["login"], current["server"])),
             "trade_mode": current.get("trade_mode"), "margin_mode": current.get("margin_mode"),
             "balance": current.get("balance"), "equity": current.get("equity"),
             "margin_free": current.get("margin_free"), "profit": current.get("profit"),
             "ping_ms": ping / 1000 if type(ping) is int and ping > 0 else None,
             "login_text": str(current["login"]), "currency": current.get("currency"),
             "observed_at_utc": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="microseconds")}
    return {"positions": positions, "orders": orders, "scope": scope, "reason": "leitura_indisponivel"}


def _connect(ctx):
    import os
    import subprocess
    import sys
    try:
        if ctx.config.getboolean("BRIDGE", "enabled", fallback=False) and ctx.gateway.status(True)["state"] == "backend_ausente":
            from mt5_extracao.bootstrap import paths
            root = str(paths.PROJECT_ROOT)
            done = subprocess.run([sys.executable, "-m", "mt5_extracao.bootstrap.bridge", "--root", root, "start"],
                                  cwd=root, capture_output=True, text=True, timeout=120,
                                  env={**os.environ, "PYTHONPATH": root})
            if done.returncode != 0:
                return {"connected": False, "error": (done.stderr or done.stdout or "").strip()[-400:]
                        or "A ponte não iniciou.", "status": ctx.gateway.status(True)}
        return ctx.gateway.connect()
    except Exception as error:
        log.warning("Conexão ao terminal falhou: %s", error)
        return {"connected": False, "error": str(error), "status": ctx.gateway.status(True)}


_sync_lock = threading.Lock()
_FACTS_OVERLAP_DAYS = 7
_FACTS_RECHECK_INTERVAL = _dt.timedelta(days=7)


def _facts_lookback(now, requested, mode, confirmed):
    if mode != "recente" or not confirmed:
        return requested
    try:
        observed = _dt.datetime.fromisoformat(confirmed["observed_at_utc"])
    except (ValueError, TypeError):
        return requested
    if observed.tzinfo is not None and _dt.timedelta(0) <= now - observed < _FACTS_RECHECK_INTERVAL:
        return min(requested, _FACTS_OVERLAP_DAYS)
    return requested


def _fact_window(now, days):
    start, end = now - _dt.timedelta(days=days), now + _dt.timedelta(days=1)
    return start, end, {"from": start.isoformat(timespec="seconds"),
                        "to": end.isoformat(timespec="seconds"), "days": days}


def _requested_account(body):
    login, server = body.get("login"), body.get("server")
    if (isinstance(login, str) and 1 <= len(login) <= 19 and login.isascii()
            and login.isdecimal() and not login.startswith("0")):
        login = int(login)
    if (isinstance(login, bool) or not isinstance(login, int) or not 0 < login <= 2**63 - 1
            or not isinstance(server, str) or not server.strip() or len(server) > 128):
        return None
    return login, server


def _sync_facts(ctx, days, include_orders=False, mode="integral", expected=None):
    """Lê o histórico de deals e grava só com proveniência confirmada.

    A identidade (login + servidor) é lida antes e depois da leitura; se mudar ou ficar indeterminada, nada é
    gravado. Estados: ``falha`` (erro na leitura), ``indisponivel`` (terminal sem conexão ou None do MT5),
    ``vazio`` (consulta saudável sem deals), ``parcial`` (há operações incompletas na leitura) e ``ok``.
    Sincronizações simultâneas são serializadas; a gravação é idempotente por login + servidor + ticket.
    Cada fonte tem seu recibo. O modo recente usa sobreposição de sete dias quando já existe leitura integral
    recente da fonte. Na primeira consulta e a cada sete dias, a próxima sincronização relê todo o período.
    """
    from mt5_extracao.collector import account_facts, projection
    db = ctx.db
    if db is None:
        return {"ok": False, "state": "falha", "added": 0, "message": ctx.db_error or "Base indisponível."}
    with _sync_lock:
        before = ctx.gateway.account_identity()
        if before is None:
            return {"ok": False, "state": "indisponivel", "added": 0,
                    "message": "Terminal indisponível ou conta indeterminada: nada foi gravado; os fatos já "
                               "gravados continuam legíveis."}
        if expected is not None and before != expected:
            return {"ok": False, "state": "conta_divergente", "added": 0,
                    "message": "A conta conectada difere da seleção. Confira o login e o servidor. "
                               "Nenhum histórico foi consultado ou gravado."}
        clock = _dt.datetime.now(_dt.timezone.utc)
        now = clock.replace(tzinfo=None)
        confirmed = account_facts.latest_sync(db.engine, *before, min_days=days) if mode == "recente" else None
        deal_days = _facts_lookback(clock, days, mode, confirmed)
        date_from, date_to, window = _fact_window(now, deal_days)
        read = ctx.gateway.deals(date_from, date_to)
        observed_at = _dt.datetime.now(_dt.timezone.utc).isoformat()
        after = ctx.gateway.account_identity()
        history, orders_observed_at, order_window = None, None, None
        if include_orders and after == before and read["state"] in ("ok", "vazio"):
            confirmed_orders = account_facts.latest_order_sync(db.engine, *before, min_days=days) if mode == "recente" else None
            order_days = _facts_lookback(clock, days, mode, confirmed_orders)
            order_from, order_to, order_window = _fact_window(now, order_days)
            history = ctx.gateway.history_orders(order_from, order_to)
            orders_observed_at = _dt.datetime.now(_dt.timezone.utc).isoformat()
            account = ctx.gateway.status(fresh=True).get("account") or {}
            after = (account.get("login"), account.get("server")) if account else None
        base = {"added": 0, "days": deal_days, "requested_days": days, "mode": mode, "window": window,
                "account": {"login": before[0], "server": before[1]}}
        if after != before:
            detail = "indeterminada" if after is None else f"{after[0]}@{after[1]}"
            log.warning("Sincronização recusada: a conta mudou durante a leitura (%s@%s → %s).", *before, detail)
            return {**base, "ok": False, "state": "identidade_alterada",
                    "message": f"A conta mudou ou ficou indeterminada durante a leitura ({before[0]}@{before[1]} → "
                               f"{detail}): nada foi gravado."}
        if read["state"] in ("falha", "indisponivel"):
            return {**base, "ok": False, "state": read["state"], "read": None,
                    "message": ("A leitura do histórico falhou: " if read["state"] == "falha" else
                                "O terminal não devolveu o histórico: ") + str(read["error"]) + ". Nada foi gravado."}
        rows = read["rows"]
        incomplete = [op for op in projection.operations(rows) if op["status"] == projection.INCOMPLETE]
        reasons = {}
        uncovered = []
        for op in incomplete:
            codes = {reason["code"] for reason in op["reasons"]}
            if "entrada_fora_da_janela" in codes:
                uncovered.append(op["position_id"])
            for code in sorted(codes):
                reasons[code] = reasons.get(code, 0) + 1
        state = "parcial" if incomplete else "ok" if rows else "vazio"
        receipt = {"instance": "principal", "observed_at_utc": observed_at,
                   "window_start": window["from"], "window_end": window["to"], "days": deal_days,
                   "state": state, "read": len(rows), "incomplete_count": len(incomplete),
                   "incomplete_reasons": reasons}
        order_receipt = None
        if history is not None:
            order_receipt = {"instance": "principal", "observed_at_utc": orders_observed_at,
                             "account_currency": account.get("currency"),
                             "window_start": order_window["from"], "window_end": order_window["to"],
                             "days": order_window["days"],
                             "state": history["state"], "read": history.get("read", len(history["rows"] or ()))}
        summary = account_facts.ingest(db.engine, before[0], before[1], rows, receipt=receipt,
                                       order_rows=history["rows"] if order_receipt else None,
                                       order_receipt=order_receipt)
        added = summary["added"]
        message = (f"{added} deal(s) novo(s) de {len(rows)} lido(s) em {deal_days} dia(s)." if rows else
                   f"Consulta saudável sem deals em {deal_days} dia(s). A janela foi registrada.")
        if summary["financial"]:
            message += (f" {summary['financial']} deal(s) já gravado(s) chegaram com valores financeiros diferentes: "
                        "as operações afetadas ficam fora dos totais até a decisão em Performance › "
                        "Correções de deals já gravados.")
        if summary["metadata"]:
            message += f" {summary['metadata']} alteração(ões) de metadado registrada(s), sem efeito nos totais."
        if incomplete:
            details = ", ".join(f"{projection.REASONS[code]}: {count}" for code, count in sorted(reasons.items()))
            message += f" Histórico parcial: {len(incomplete)} posição(ões) incompleta(s) na leitura ({details})."
        if uncovered:
            message += " Amplie o período para procurar as entradas fora da janela."
        orders = {"state": "nao_solicitado"}
        if order_receipt is not None:
            if history["state"] in ("ok", "vazio", "parcial"):
                orders = {"state": history["state"], "read": order_receipt["read"], **summary["orders"],
                          "observed_at_utc": orders_observed_at, "window": order_window}
                message += (f" Ordens históricas: {orders['added']} nova(s) de {orders['read']} lida(s) "
                            f"em {order_window['days']} dia(s).")
                if history["state"] == "parcial":
                    orders["error"] = history["error"]
                    message += " A leitura de ordens foi parcial. A cobertura anterior foi preservada."
                if orders["divergent"]:
                    orders["state"] = "divergente"
                    message += (f" {orders['divergent']} ordem(ns) divergente(s). O recibo registra os tickets. "
                                "Registros anteriores foram preservados.")
            else:
                orders = {"state": history["state"], "read": None, "added": 0,
                          "error": history["error"], "window": order_window}
                message += (f" Ordens históricas não gravadas: {history['error']}. A cobertura de ordens continua a "
                            "da última leitura confirmada.")
        pending = account_facts.revision_summary(db.engine, before[0], before[1], limit=0)["pending"]
        return {**base, "ok": True, "state": state, "added": added, "read": len(rows),
                "observed_at_utc": observed_at, "orders": orders,
                "revisions": {**{k: summary[k] for k in ("retransmitted", "metadata", "financial", "known")},
                              "pending_total": pending},
                "uncovered_positions": sorted(uncovered)[:200], "incomplete_count": len(incomplete),
                "incomplete_reasons": reasons, "message": message}


def _facts_for(ctx, login, server):
    from mt5_extracao.collector import account_facts
    resolved = _account_for(ctx, login, server)
    if "error" in resolved:
        return resolved
    db, (login, server) = ctx.db, resolved["account"]
    snapshot = account_facts.account_snapshot(db.engine, login, server)
    if not snapshot["deals"] and snapshot["last_sync"] is None:
        return {"error": "Esta conta ainda não tem fatos gravados. Sincronize o histórico no terminal correspondente.",
                "state": "historico_ausente", "available": False}
    return snapshot


def _account_for(ctx, login, server):
    """Conta explícita (login + servidor juntos), a conectada ou a única gravada; nunca outra por aproximação."""
    from mt5_extracao.collector import account_facts
    db = ctx.db
    if db is None:
        return {"error": ctx.db_error or "Base indisponível.", "available": False}
    explicit = login is not None or server is not None
    if explicit:
        if login is None or not 0 < login <= 2**63 - 1 or not server or not server.strip():
            return {"error": "Informe juntos o login e o servidor da conta.",
                    "state": "conta_invalida", "available": False}
    else:
        current = ctx.gateway.account_identity()
        if current is None:
            known = account_facts.accounts(db.engine)
            if not known:
                return {"error": "Nenhuma conta com fatos gravados. Conecte o terminal e sincronize o histórico.",
                        "state": "conta_indisponivel", "available": False}
            if len(known) > 1:
                return {"error": "Há mais de uma conta gravada. Escolha uma em Performance ou Calendário, "
                                 "ou conecte o terminal da conta desejada.",
                        "state": "conta_ambigua", "available": False}
            current = known[0]["login"], known[0]["server"]
        login, server = current
    return {"account": (login, server)}
