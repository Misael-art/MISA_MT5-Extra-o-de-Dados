"""Leitor histórico das matrizes de campanha e de provas de carteira. Nunca retoma executores."""
from collections import Counter
from datetime import datetime
import hashlib
import json
import re

from sqlalchemy import bindparam, inspect, text

from .. import process_owner
from ..robots import budget, controls

TABLE = "_campaign_matrices"
PASSES = "_champion_portfolio_passes"


def _many(conn, query, values):
    """Evita uma ida ao banco por condição. Campos e tabelas são constantes da aplicação."""
    sql = text(query).bindparams(bindparam("ids",expanding=True))
    keys = sorted(set(values))
    for start in range(0,len(keys),200):
        yield from conn.execute(sql,{"ids":keys[start:start+200]}).mappings()


def _owner(raw):
    if not raw:
        return "unknown"
    return "active_or_unknown" if process_owner.is_alive(raw) else "ended"


def _reason(row):
    message = str(row.get("reason") or "").casefold()
    if any(k in message for k in ("compil","metaeditor","/compile")):
        return "compile"
    if "tick" in message or "interromp" in message:
        return "interruption"
    return "other"


def _signature(doc):
    core = {k: v for k, v in doc.items() if k not in
            {"created_at", "signature", "results_destination", "windows", "common_window",
             "previous_matrix_id", "checkpoint"}}
    core["combinations"] = [{k: v for k, v in combo.items() if k not in {"window", "batch_id", "reused"}}
                            for combo in doc["combinations"]]
    return hashlib.sha256(budget._json(core).encode()).hexdigest()


def _runs(conn, ids):
    if not inspect(conn).has_table("_robot_runs"):
        return {}
    query = ("SELECT run_id, robot_key, source, symbol, timeframe, data_start, data_end, metrics_json "
             "FROM _robot_runs WHERE run_id IN :ids")
    output = {}
    for row in _many(conn, query, ids):
        try:
            metrics = json.loads(row["metrics_json"])
            quality = metrics.get("data_quality") or {}
            tester = metrics.get("tester_configuration") or {}
            output[row["run_id"]] = dict(robot=row["robot_key"], symbol=row["symbol"], timeframe=row["timeframe"],
                start=datetime.fromisoformat(row["data_start"]),end=datetime.fromisoformat(row["data_end"]),
                source=row["source"], model=metrics.get("tester_model_code"), trades=metrics.get("trades"),
                inputs=tester.get("inputs", {}), fingerprint=metrics.get("source_fingerprint"),
                deposit=metrics.get("initial_equity"),
                report=bool(re.fullmatch("[0-9a-f]{64}",quality.get("report_sha256") or "")),
                reported=quality.get("real_tick_coverage_status")=="reported"
                         and quality.get("real_tick_fraction_reported")==1,
                cash=metrics.get("cash_reconciled") is True)
        except (TypeError,ValueError,AttributeError):
            output[row["run_id"]] = {}
    return output


def _match(entry, run, expert, tester):
    return bool(run and run["cash"] and run["report"] and run["source"]=="strategy tester"
                and run["model"] == entry["execution"]["model"] == tester["model"]
                and run["fingerprint"] == expert["fingerprint"] and run["deposit"] == tester["deposit"]
                and all(name in run["inputs"] and controls._canonical(value) == controls._canonical(run["inputs"][name])
                        for name, value in entry["execution"]["params"].items() if name != "InpExportTrades")
                and all(run[k]==entry[k] for k in ("robot","symbol","timeframe"))
                and all(run[k]==datetime.fromisoformat(entry[k]) for k in ("start","end")))


def _pass_history(conn,source):
    if not inspect(conn).has_table(PASSES):
        return []
    raw = conn.execute(text("SELECT pass_id, status, result_json FROM _champion_portfolio_passes "
                            "WHERE source=:s ORDER BY created_at, pass_id"),dict(s=source)).mappings()
    passes, settled = [], {}
    for row in raw:
        item = json.loads(row["result_json"])
        ident = row["pass_id"]
        if item["pass_id"]!=ident or item["status"]!=row["status"] or item["source"]!=source:
            raise ValueError("Atribuição da sessão de carteira divergente.")
        name, suffix, _ = ident.partition("-conclusao-")
        key = name,item["identity"],item["plan_sha256"]
        if suffix and item["status"]=="aprovado":
            settled[key]=ident
        passes.append((key,dict(id=ident,plan=key[2],state=item["status"],binary=item.get("binary_sha256"),
            receipt=item.get("receipt_status"),study=item["study_net"],native=item.get("net"),
            gap=item.get("study_gap"),members=len(item.get("owners",[])))))
    return [dict(item,conclusion=settled.get(key) if item["state"]=="incompleto" else None) for key,item in passes]


def _inspect(conn, ident):
    matrix = conn.execute(text("SELECT signature,manifest_json FROM _campaign_matrices WHERE matrix_id=:id"),
                          dict(id=ident)).mappings().first()
    if not matrix:
        raise ValueError("Matriz ausente.")
    doc = json.loads(matrix["manifest_json"])
    if (doc["schema"]!="mt5x-campaign-matrix/1" or doc["signature"]!=matrix["signature"]
            or doc["signature"][:16] != ident or _signature(doc) != doc["signature"]):
        raise ValueError("A matriz diverge da identificação registrada.")
    combos = doc["combinations"]
    experts = {expert["robot"]: expert for expert in doc["experts"]}
    direct = [combo["batch_id"] for combo in combos]
    if len(set(direct))!=len(direct) or not all(direct):
        raise ValueError("Matriz sem vínculo único com os lotes. Consulte a origem antes de retomar.")
    ids = set(direct)
    ids.update(r["batch_id"] for combo in combos for r in (combo.get("reused") or {}).values())
    batches = {}
    for value in _many(conn,"SELECT batch_id,owner_json,status,plan_json FROM _robot_batch_queue WHERE batch_id IN :ids",ids):
        plan = json.loads(value["plan_json"])
        if (plan.get("context") or {}).get("workflow")!="inventory_campaign":
            raise ValueError("Referência de outra campanha.")
        entries = {job["key"]: job for job in plan["jobs"]}
        if len(entries) != len(plan["jobs"]):
            raise ValueError("Uma combinação aparece mais de uma vez no mesmo lote.")
        batches[value["batch_id"]] = dict(owner=_owner(json.loads(value["owner_json"])), entries=entries)
    if set(batches)!=ids:
        raise ValueError("Faltam planos na base. Não retomar sem conferir os artefatos.")
    jobs = {(j["batch_id"],j["job_key"]):dict(j) for j in _many(conn,
        "SELECT batch_id, job_key, run_id, status, history_json FROM _robot_batch_jobs WHERE batch_id IN :ids",ids)}
    linked_ids = {r["run_id"] for combo in combos for r in (combo.get("reused") or {}).values()}
    records = _runs(conn, linked_ids | {jid["run_id"] for (bid, _), jid in jobs.items() if bid in direct})
    seen, rows, reasons = set(), [], Counter()
    for combo in combos:
        bid = combo["batch_id"]
        plan = batches[bid]
        for key, entry in plan["entries"].items():
            tf, asset = entry["timeframe"], entry["symbol"]
            if (entry["kind"]!="mql5" or entry["robot"]!=combo["robot"] or
                    budget.job_key(entry["robot"], asset, tf) != key or
                    entry["execution"].get("mode") != "native_private" or
                    entry["execution"].get("preset") != combo["preset"] or
                    entry["execution"].get("params") != combo["values"]):
                raise ValueError("A matriz contém uma série ou motor incompatível com o plano original.")
            linked = (combo.get("reused") or {}).get(tf)
            item = jobs.get((bid,key))
            reused = bool(linked and not item)
            inconsistent = False
            if reused:
                item = jobs.get((linked["batch_id"],key))
                prior = batches[linked["batch_id"]]["entries"].get(key, {})
                inconsistent = (not item or linked["job_key"] != key or item["run_id"] != linked["run_id"]
                                or item["status"] != "completed"
                                or any(prior.get(k) != entry[k] for k in ("robot", "symbol", "timeframe", "start", "end")))
            elif linked:
                inconsistent = True
            run_id = item["run_id"] if item else None
            status = item["status"] if item else "pending"
            history = json.loads(item["history_json"]) if item else []
            run = records.get(run_id)
            if item and (not history or history[-1]["status"]!=status or run_id in seen):
                inconsistent=True
            if item:
                seen.add(run_id)
            verdict = "unverified"
            cause = None
            if inconsistent or (status!="completed" and run is not None):
                verdict="conflict"
            elif status=="completed":
                if _match(entry, run, experts[entry["robot"]], doc["tester"]):
                    verdict="reused" if reused else "completed"
            elif status=="running":
                verdict="interrupted" if plan["owner"]=="ended" else "owner_unconfirmed"
            elif status=="failed":
                verdict="failed"
                cause=_reason(history[-1])
                reasons[cause]+=1
            elif status in ("pending","interrupted"):
                verdict="ineligible" if entry.get("preparation_error") else status
            rows.append(dict(robot=entry["robot"],symbol=asset,timeframe=tf,combo=combo["id"],batch_id=bid,
                             job_key=key, start=entry["start"], end=entry["end"], action=_guidance(verdict,cause),
                             run=run_id, result=verdict, cause=cause, original=status, owner=plan["owner"] if
                             status=="running" else None, ticks=run.get("reported") if run else None,
                             trades=run.get("trades") if run else None))
    if len(rows)!=doc["planned"]:
        raise ValueError("A soma dos planos não coincide com o total da matriz.")
    final = [row for row in rows if row["result"] in ("completed","reused")]
    return dict(id=ident,planned=len(rows),results=dict(Counter(r["result"] for r in rows)),reasons=dict(reasons),
                recorded=len(final),empty=sum(r["trades"]==0 for r in final),ticks=sum(r["ticks"] for r in final),
                pending_definitions=len(doc.get("pending") or []),passes=_pass_history(conn,"matrix:"+ident),
                rows=rows,resume_allowed=False,activation_authorized=False)


def _guidance(result, cause):
    if result in ("completed", "reused"):
        return "Conferir o resultado original antes de usá-lo em estudo."
    if result in ("conflict","unverified"):
        return "Preservar os dois registros e conferir a matriz, o trabalho e o recibo original."
    if result == "owner_unconfirmed":
        return "Confirmar o encerramento do executor e da sessão. Não iniciar tentativa concorrente."
    if result == "failed":
        if cause == "compile":
            return "Conferir o log do MetaEditor, a versão do Expert e os includes. Recompilar em ambiente isolado."
        if cause == "interruption":
            return "Verificar a interrupção no diário do Tester e conferir a fita, a cobertura de ticks e o espaço livre."
        return "Identificar no diário o primeiro erro antes de planejar um novo teste."
    if result == "interrupted":
        return "Conferir o perfil e procurar recibo e relatório do passe interrompido antes de repetir o cálculo."
    if result == "ineligible":
        return "Conferir a cobertura do ativo, a amostra e a compatibilidade do Expert neste período."
    return "Revisar a janela, a versão, os custos e a fonte em uma nova seleção para pesquisa."


def tasks(db, ident):
    """Exportação de leitura. Não exportar o comando, credenciais, log ou o caminho do executor."""
    report = review(db, ident, state="all", full=True)
    items = [r for r in report["rows"] if r["result"] not in ("completed", "reused")]
    return dict(matrix_id=ident, total=len(items), results=report["results"], recorded=report["recorded"],
                schema="mt5x-historico-pendencias/1", items=items, resume_allowed=False,
                activation_authorized=False, order="matriz e plano originais",
                fingerprint=hashlib.sha256(budget._json([ident,items]).encode()).hexdigest())


def review(db, ident=None, offset=0, state="attention", *, full=False):
    try:
        with db.consistent_read() as conn:
            if not inspect(conn).has_table(TABLE):
                if ident:
                    raise ValueError("Matriz ausente.")
                return dict(items=[])
            if not ident:
                return dict(items=[dict(x) for x in conn.execute(text("SELECT matrix_id,updated_at FROM "
                            "_campaign_matrices ORDER BY updated_at DESC LIMIT 50")).mappings()])
            for table in ("_robot_batch_queue", "_robot_batch_jobs"):
                if not inspect(conn).has_table(table):
                    raise ValueError("Faltam registros de orçamento.")
            report = _inspect(conn, ident)
            counts=report["results"]
            if state not in ("all","attention",*counts):
                raise ValueError("Filtro de histórico inválido.")
            items=[r for r in report["rows"] if state=="all" or r["result"]==state or
                   (state=="attention" and r["result"] not in ("pending","completed","reused"))]
            return dict(report,rows=items if full else items[offset:offset+50],offset=offset,total=len(items))
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,OverflowError) as error:
        from .studies import StudyError
        raise StudyError("matriz_incompativel","Histórico incompleto ou incompatível. Preserve a fila original.",409) from error
