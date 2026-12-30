"""Pendências do comparador. A leitura de um recibo anterior não certifica paridade."""
from __future__ import annotations

from datetime import date
import json

from sqlalchemy import inspect, text

from ..experiments.schema import digest
from ..laboratory import champion_portfolio, gradient_demo, gradient_study, ultra_diagnostic
from ..presets import candidates, execution
from ..robots import store, ultra_attempts
from . import candidate_view, comparison_sources, presets, ultra_view
from .studies import StudyError

INVALID = comparison_sources.INVALID
BLOCK = "Há uma tentativa sem resultado íntegro. Confira ou recupere a execução no livro antes de continuar."


def _records(db, table, fields, clause="", **params):
    with db.engine.connect() as conn:
        if not inspect(conn).has_table(table):
            return []
        return conn.execute(text(f"SELECT {fields} FROM {table} {clause}"), params).mappings().all()


def _entry(label, scope, *, reason="", ids=None, target=None, prepare=None):
    status = "saved" if ids else "prepare" if prepare else "pending" if target else "blocked"
    return dict(label=label, symbol=scope["symbol"], timeframe=scope["timeframe"], status=status,
                reason=reason, ids=ids or [], target=target, prepare=prepare)


def _tester_result(db, data, match):
    """Consultar todos os passes. Um replay recente nunca encobre um backtest mais antigo."""
    proofs = execution.load_evidence(db, execution_hash=match["execution"], package_hash=match["package"])
    tested = False
    for proof in proofs:
        if proof.get("mode") == "replay":
            continue
        tested = True
        if (proof.get("mode") != "backtest" or proof.get("status") !=
                ("reconciled_backtest" if proof.get("trades") else "contract_only")
                or proof.get("package_hash") != match["package"] or proof.get("execution_hash") != match["execution"]
                or proof.get("history_revision") != data["history"] or not data["history"]
                or proof.get("test_context") != match["tests"] or proof.get("allows_live") is not False
                or proof.get("actual_mode") != dict(tester=True, demo=True, visual=False)
                or proof.get("resources_released") is not True or proof.get("cash_reconciled") is not True):
            continue
        runs = store.load_runs(db, run_id=proof["run_id"])
        if len(runs) != 1:
            continue
        run, = runs
        inputs = run.get("native_inputs") or {}
        metrics = run["metrics"]
        if (run["source"] == "strategy tester" and run["robot_key"] == match["key"]
                and all(run[k] == data["family"][k] for k in ("symbol", "timeframe"))
                and run["data_start"][:10] == match["tests"]["start"] and run["data_end"][:10] == match["tests"]["end"]
                and inputs == proof["inputs"] and inputs.get("session") == proof["session"]
                and all(inputs.get(k) is True for k in ("tester", "demo", "complete", "compared", "preset_verified"))
                and metrics.get("visual") is False and metrics.get("cash_reconciled") is True
                and all(metrics.get(k) == proof[k] for k in ("trades", "currency", "net_profit"))):
            return ["book:" + run["run_id"]]
    if tested:
        raise ValueError(BLOCK)
    # Uma interrupção entre o livro do terminal e o recibo final não libera outro passe.
    for raw in _records(db, "_native_input_receipts", "run_id,receipt_json",
                        "WHERE receipt_json LIKE :part", part="%"+match["package"]+"%"):
        binding = json.loads(raw["receipt_json"]).get("runtime_binding") or {}
        if binding.get("preset_hash") == match["package"]:
            books = store.load_run_summaries(db, run_id=raw["run_id"])
            if not books or books[0]["metrics"].get("visual") is not True:
                raise ValueError(BLOCK)
    return []


def _expert(db, robots, run, expected=None):
    doc = candidate_view.document(db, run)
    data = doc["candidate"]
    family = data["family"]
    matches, reason = candidates.options(robots, doc)
    scope = f' · r{data["revision"]} · {data["start"][:10]} – {data["end"][:10]} · {doc["fingerprint"][:10]}'
    if not matches:
        return _entry(family["robot"] + scope, family, reason=reason)
    match, = matches
    label = match["name"] + scope
    if expected and (expected["fingerprint"] != doc["fingerprint"] or expected["package"] != match["package"]
                     or expected["robot"] != match["key"]):
        raise ValueError("O pacote mudou. Confira o Expert e a revisão.")
    ids = _tester_result(db, data, match)
    if ids:
        return _entry(label, family, ids=ids, reason="Histórico do Tester DEMO")
    if not candidates.reimport_receipt(db, doc):
        return _entry(label, family, reason="Confira o JSON desta revisão antes da sessão.",
                      prepare=dict(action="reimport", run_id=run, fingerprint=doc["fingerprint"]))
    books = store.load_run_summaries(db, run_id=run)
    terms = (books[0]["metrics"].get("financial_evidence") or {}) if books else {}
    if (not terms.get("currency") or terms["currency"] != terms.get("reference_currency")
            or terms.get("margin_model") != "native_reference" or terms.get("blockers")):
        return _entry(label, family, reason="Confira a moeda, o contrato e a margem nativa do livro de origem.")
    return _entry(label, family, target=dict(action="tester_demo", mode="backtest", run_id=run,
                  robot=match["key"], package=match["package"], fingerprint=doc["fingerprint"], acknowledge=True))


def _portfolio(db, config, key):
    plan = champion_portfolio.read(db, key, include_catalogue=True)
    label = "Carteira · " + key[:12]
    if plan.get("executable") is False:
        return _entry(label, plan, reason="Catálogo de participantes. Componha uma carteira no livro.")
    label += " · " + ultra_diagnostic._day(plan["start_msc"]) + " – " + ultra_diagnostic._day(plan["end_msc"]-1)
    label += " · " + ", ".join(dict.fromkeys(r["strategy"] for r in plan["routes"]))
    history = ultra_attempts.for_plan(db, key)
    for item in history:
        if item["state"] == "verified":
            info, _ = comparison_sources.portfolio_series(db, config, item)
            return _entry(label, plan, ids=[info["id"]], reason="Carteira conferida no Tester DEMO")
    if not history:
        return _entry(label, plan, prepare=dict(action="ultra_prepare", plan=key), reason="Preparar a fita local")
    if any(item["state"] != "ready" for item in history):
        return _entry(label, plan, reason=BLOCK)
    item = history[0]
    return _entry(label, plan, target=dict(action="ultra_tester", attempt=item["attempt"],
                                          signature=digest(item), acknowledge=True))


def _diagnostic(db, config, attempt):
    item = ultra_attempts.read(db, attempt)
    receipt = ultra_attempts.evidence(db, config, item)
    report = item["result"].get("cycle_report")
    if (item["state"] != "insufficient" or not report or receipt["status"] != ultra_diagnostic.PURPOSE
            or receipt["comparison"] != item["result"] or receipt["activation_authorized"] is not False):
        raise ValueError(BLOCK)
    ids = [f'ultra:{attempt}:{row["owner"]}' for row in report["rows"]]
    if not ids or len(set(ids)) != len(ids):
        raise ValueError(BLOCK)
    return ids, item, receipt


def _research(db, config, signature, day):
    plan = gradient_study._read(db, signature)
    scope = plan["scope"]
    label = "Pesquisa · " + signature[:12] + " · " + str(len(plan["routes"])) + " participantes"
    label += " · " + ", ".join(dict.fromkeys(r["strategy"] for r in plan["routes"]))
    offer = gradient_demo.offer(plan)
    if not offer["allowed"]:
        return _entry(label, scope, reason=" ".join(offer["issues"]))
    if not day:
        return _entry(label, scope, reason="Escolha um dia de ticks para esta carteira.")
    cell, = ultra_diagnostic.matrix([scope["symbol"]], [scope["timeframe"]], [day])
    for link in _records(db, "_gradient_demo_links", "*", "WHERE signature=:s ORDER BY attempt", s=signature):
        proof = json.loads(link["payload"])
        if proof["cell"] != cell:
            # Um arquivo perdido em outro dia não invalida uma revisão de hoje.
            other = ultra_attempts.read(db, link["attempt"])
            if other["result"]["cycle_report"]["start"] != proof["cell"]["start"]:
                raise ValueError(BLOCK)
            continue
        ids, item, receipt = _diagnostic(db, config, link["attempt"])
        policy = receipt["preset"]["policy"]
        expected = dict(symbol=policy["symbol"], timeframe=policy["timeframe"],
                        start=policy["start_msc"], end=policy["end_msc"])
        pairs = [dict(priority=i, research=r["preset"], native=policy["routes"][i]["gradient_preset"]["signature"])
                 for i, r in enumerate(plan["routes"])]
        if (proof["signature"] != signature or proof["attempt"] != item["attempt"]
                or proof["receipt"] != item["receipt"] or link["receipt"] != item["receipt"]
                or proof["cell"] != expected or len(policy["routes"]) != len(pairs)
                or proof["participants"] != pairs):
            raise ValueError(BLOCK)
        return _entry(label, scope, ids=ids, reason="Diagnóstico DEMO de " + day)
    target = dict(action="ultra_research_tester", signature=signature, day=day, acknowledge=True)
    if "operational_contract" in offer:
        target["operational_contract"] = offer["operational_contract"]
    return _entry(label, scope, target=target, reason="Diagnóstico DEMO de " + day)


def options(db, config, kind, day):
    """Somente leitura. Nenhuma consulta à conta, reprodução ou preparação ao abrir a tela."""
    if kind not in ("tester", "ultra"):
        raise StudyError("parametro_invalido", "Escolha Strategy Tester ou Ultra Preset.")
    if day:
        try:
            if date.fromisoformat(day).isoformat() != day:
                raise ValueError
        except ValueError:
            raise StudyError("parametro_invalido", "Confira o dia do diagnóstico.") from None
    rows = []

    def add(table, column, read):
        for record in _records(db, table, column, "ORDER BY " + column):
            key = record[column]
            try:
                rows.append(read(key))
            except (IndexError, *INVALID):
                rows.append(_entry("Revisão · " + key[:12], dict(symbol="—", timeframe="—"), reason=BLOCK))

    if kind == "tester":
        robots = presets._catalog(config, db)
        add("_preset_candidates", "run_id", lambda key: _expert(db, robots, key))
    else:
        add("_plus_ultra_plans", "plan_sha256", lambda key: _portfolio(db, config, key))
        add("_gradient_research", "signature", lambda key: _research(db, config, key, day))
    rows.sort(key=lambda row: (row["status"] == "blocked", row["symbol"], row["timeframe"], row["label"]))
    return dict(items=rows)


def parse(body, *, native=False):
    target = body.get("target")
    if (not native or set(body) != {"action", "target"} or body["action"] != "comparison_pending"
            or not isinstance(target, dict) or target.get("action") not in
            ("tester_demo", "ultra_tester", "ultra_gradient", "ultra_research_tester")
            or target.get("action") == "tester_demo" and target.get("mode") != "backtest"):
        raise StudyError("parametro_invalido", "Selecione uma pendência de backtest DEMO.")
    parser = candidate_view if target["action"] == "tester_demo" else ultra_view
    return dict(action="comparison_pending", target=parser.parse(target, native=True))


def execute(ctx, request, *, guard, progress, check):
    """Dentro da fila exclusiva, repetir a leitura após o aceite e antes de usar o terminal."""
    target = request["target"]
    action = target["action"]
    db, config = ctx.db, ctx.config
    progress("Conferindo o histórico completo da seleção…")

    def resolve():
        if action == "tester_demo":
            return _expert(db, presets._catalog(config, db), target["run_id"], target)
        if action == "ultra_tester":
            state = ultra_attempts.read(db, target["attempt"])
            return _portfolio(db, config, state["plan"])
        return _research(db, config, target["signature"], target["day"])

    def result(ids, reused):
        if not ids:
            raise ValueError(BLOCK)
        return dict(ids=ids, reused=reused, activation_authorized=False, economic_approval=False)

    if action != "ultra_gradient":
        row = resolve()
        if row["ids"]:
            return result(row["ids"], True)
        if row["target"] != target:
            raise ValueError(row["reason"] or "A revisão mudou. Atualize a seleção.")
    guard.check()
    if action == "tester_demo":
        try:
            outcome = candidate_view.execute(ctx, target, guard=guard, progress=progress, check=check)
        except ValueError:
            # O fluxo de paridade exige atividade. Um relatório íntegro com zero negócios
            # permanece legível no comparador, sem qualificar o Expert nem repetir o teste.
            ids = resolve()["ids"]
            if not ids:
                raise
        else:
            ids = resolve()["ids"]
            if ids != ["book:" + outcome["run_id"]]:
                raise ValueError(BLOCK)
        return result(ids, False)
    if action == "ultra_tester":
        outcome = ultra_view.execute(ctx, target, guard=guard, progress=progress)
        ids = resolve()["ids"]
        if ids != [f'ultra:{outcome["attempt"]}:portfolio']:
            raise ValueError(BLOCK)
        return result(ids, False)
    from . import ultra_gradient
    runner = ultra_gradient if action == "ultra_gradient" else gradient_demo
    outcome = runner.execute(ctx, presets._catalog(config, db), target, guard, progress, only_missing=True)
    ids, _, _ = _diagnostic(db, config, outcome["attempt"])
    return result(ids, bool(outcome.get("reused")))
