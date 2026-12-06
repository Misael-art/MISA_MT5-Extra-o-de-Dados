"""Passe nativo da carteira de campeões no Strategy Tester.

A carteira das visões de presets (`campaign_presets._portfolio`) soma os livros dos líderes por robô.
Aqui os mesmos membros viram rotas do Expert único de carteira (`ultra_market_portfolio`): cada rota leva o
Expert HADOUKEN, o timeframe e os inputs efetivos lidos do relatório do Tester do teste que a elegeu, com o
risco do próprio preset e o teto de risco aberto da carteira. O passe roda na janela comum da matriz, sobre a
fita de ticks DEMO congelada dessa janela, com depósito e alavancagem do grupo comparável.

    plan = champion_portfolio.freeze(report)                    # rotas e identidade, sem efeitos
    result = champion_portfolio.run(config, db, snapshot, report, output)   # Tester, recibo e registro

O Ultra experimental (`variant="experimental"`) usa o mesmo caminho com os membros de `group["experimental"]`:
a carteira de campeões mais os presets ainda sem amostra mínima, com a mesma conta e o mesmo teto de risco.

Para um Expert novo entrar no passe nativo, ele precisa de um motor em `ultra_catalog.MARKET_NATIVE` (e da rota
no Expert de carteira); sem isso o congelamento recusa a carteira e nomeia os Experts que faltam.

O resultado fica em `_champion_portfolio_passes`, ligado à identidade da carteira. As visões só o usam quando a
identidade dos membros, da janela e do capital continua a mesma; se a matriz trocar um membro, o passe antigo
deixa de valer e a confirmação volta a pendente.
"""
from datetime import datetime, timezone
import json
from pathlib import Path

import pandas as pd
from sqlalchemy import inspect, text

from ..experiments.schema import digest
from . import portfolio_context, ultra_market, ultra_market_preset, ultra_market_ultra7
from .ultra_catalog import MARKET_NATIVE

SCHEMA = "mt5x-carteira-campeoes/1"
RESULT_SCHEMA = "mt5x-carteira-campeoes-nativa/1"
TABLE = "_champion_portfolio_passes"
MAGIC_BASE = 9701901
PENDING = "pendente: passe nativo de carteira no Strategy Tester"
# Variante -> chave da carteira no grupo comparável das visões de presets.
VARIANTS = {"campeoes": "portfolio", "experimental": "experimental"}
APPROVED, REPROVED, INCOMPLETE = "aprovado", "reprovado", "incompleto"


def _strategy(robot):
    for key, name in MARKET_NATIVE.items():
        if robot == f"mql5:hdk_{name.lower()}":
            return key
    return None


def _group(report):
    groups = [group for group in report.get("groups", ()) if group.get("engine") == "Strategy Tester"]
    if not groups:
        raise ValueError("A carteira nativa exige um grupo comparável do Strategy Tester.")
    return groups[0]


def _operational_proofs(options, members):
    return {run_id: options[run_id]["operational_proof"] for run_id in members
            if "operational_proof" in options[run_id]}


def robots(report, variant="campeoes"):
    """Experts da carteira, na ordem dos membros e sem repetição: as chaves da régua de risco."""
    group = _group(report)
    options = {item["run_id"]: item for item in group["candidates"]}
    return list(dict.fromkeys(options[run_id]["robot"] for run_id in group[VARIANTS[variant]]["members"]))


def policy_for(db, report, variant="campeoes"):
    """Régua gravada pelo usuário para o ativo, interpretada para os Experts atuais da carteira (None sem régua)."""
    from . import risk_policy
    saved = risk_policy.load(db, report["asset"])
    if saved is None:
        return None
    return risk_policy.interpret(saved["portfolio"], robots(report, variant), saved["experts"])


def identity(source, symbol, group, members, risk, cap, variant="campeoes", policy=None):
    """Identidade da carteira: membros (teste, configuração e relatório), riscos, teto, janela, capital e régua."""
    options = {item["run_id"]: item for item in group["candidates"]}
    extra = {} if variant == "campeoes" else dict(variant=variant)
    if policy is not None:
        extra["risk_policy"] = policy
    if proofs := _operational_proofs(options, members):
        extra["operational_proofs"] = proofs
    return digest(dict(**extra, source=source, symbol=symbol, start=group["start"], end=group["end"],
                       initial_equity=group["initial_equity"], leverage=group.get("leverage"),
                       currency=group["currency"], cap_pct=str(cap),
                       members=[dict(run_id=ident, configuration_id=options[ident]["configuration_id"],
                                     report_sha256=options[ident].get("report_sha256"), risk_pct=str(risk[ident]))
                                for ident in members]))


def source_of(report):
    return f"matrix:{report['matrix_id']}" if report.get("matrix_id") else report["batch_id"]


def _leverage(value):
    try:
        prefix, ratio = str(value).split(":")
        number = int(ratio)
    except ValueError:
        number, prefix = 0, ""
    if prefix != "1" or number < 1:
        raise ValueError("A alavancagem do grupo comparável não foi registrada no relatório do Tester.")
    return number


def _number(value):
    return f"{value:.3f}".rstrip("0").rstrip(".")


def _apply_policy(routes, policy, deposit_cents, robots):
    """A régua define o risco por operação e a parada própria de cada Expert; os limites do HDK_RiskGuard, medidos
    na conta, viram o disjuntor da carteira. Expert com nível 0 sai da carteira."""
    account = policy["portfolio"]
    if account["level"] <= 0:
        raise ValueError("A régua está com a carteira parada (nível 0).")
    kept = []
    for route, robot in zip(routes, robots, strict=True):
        limits = policy["experts"].get(robot)
        if limits is None:
            raise ValueError(f"{robot}: o Expert não está na régua de risco.")
        if limits["level"] <= 0:
            continue
        inputs = dict(route["inputs"])
        for name, value in (("InpDailyLossPct", account["daily_pct"]), ("InpWeeklyLossPct", account["weekly_pct"]),
                            ("InpMaxDrawdownPct", account["drawdown_pct"])):
            if name in inputs:
                inputs[name] = _number(value)
        kept.append(dict(route, inputs=inputs, risk_pct=_number(limits["risk_pct"]), owner_rules=dict(risk=dict(
            daily_loss_cents=int(round(deposit_cents * limits["daily_pct"] / 100)),
            max_drawdown_cents=int(round(deposit_cents * limits["drawdown_pct"] / 100))))))
    for index, route in enumerate(kept):
        route["magic"] = MAGIC_BASE + index
    if len(kept) < 2:
        raise ValueError("A régua deixou menos de dois Experts ativos na carteira.")
    return kept


def freeze(report, variant="campeoes", policy=None, *, spread_stop_max_bps=None, context_policy=None):
    """Rotas da carteira atual: Expert, timeframe e inputs efetivos de cada membro, na janela comum. Com `policy`
    (risk_policy.interpret), o risco e as paradas vêm da régua de risco."""
    if variant not in VARIANTS:
        raise ValueError("Escolha a carteira de campeões ou o Ultra experimental.")
    group = _group(report)
    portfolio = group[VARIANTS[variant]]
    members = portfolio["members"]
    if portfolio["status"] == "sem_carteira" or len(members) < 2:
        raise ValueError("A carteira precisa de pelo menos dois membros com preset para o passe nativo.")
    currency = group["currency"]
    if not isinstance(currency, str) or not currency.isascii() or not currency.isalpha() or len(currency) != 3:
        raise ValueError("A moeda da conta precisa estar declarada com um código de três letras.")
    options = {item["run_id"]: item for item in group["candidates"]}
    missing = sorted({options[run_id]["robot"] for run_id in members if _strategy(options[run_id]["robot"]) is None})
    if missing:
        raise ValueError("Sem motor nativo na carteira para " + ", ".join(missing) + ". Registre o Expert em "
                         "ultra_catalog.MARKET_NATIVE e no Expert de carteira antes do passe.")
    routes = []
    for index, run_id in enumerate(members):
        item = options[run_id]
        inputs = dict(item["parameters"])
        if "entry_calendar" in inputs:
            raise ValueError(f"{item['robot']}/{item['timeframe']}: o calendário de entradas ainda não tem rota nativa.")
        if not inputs or any(not isinstance(value, str) for value in inputs.values()):
            raise ValueError(f"{item['robot']}/{item['timeframe']}: faltam os inputs efetivos do relatório do Tester.")
        routes.append(dict(strategy=_strategy(item["robot"]), timeframe=item["timeframe"], run_id=run_id,
                           magic=MAGIC_BASE + index, risk_pct=str(portfolio["risk_pct"][run_id]), inputs=inputs,
                           configuration=item["configuration"], report_sha256=item.get("report_sha256")))
    start, end = (pd.Timestamp(group[name]) for name in ("start", "end"))
    deposit_cents = int(round(float(group["initial_equity"]) * 100))
    if policy is not None:
        routes = _apply_policy(routes, policy, deposit_cents, [options[route["run_id"]]["robot"] for route in routes])
    cap = str(portfolio["cap_pct"])
    plan = dict(schema=SCHEMA, symbol=report["asset"], clock="mt5_raw_clock", source=source_of(report),
                routes=routes, hours=[], max_spread_points=0, cap_pct=cap,
                risk_pct=max((route["risk_pct"] for route in routes), key=float),
                start_msc=ultra_market._axis(start.isoformat()) * 1000,
                end_msc=ultra_market._axis(end.isoformat()) * 1000,
                deposit_cents=deposit_cents,
                leverage=_leverage(group.get("leverage")),
                variant=variant,
                identity=identity(source_of(report), report["asset"], group, [route["run_id"] for route in routes],
                                  {route["run_id"]: route["risk_pct"] for route in routes}, cap, variant, policy),
                study=dict(status=portfolio["status"], full=portfolio["full"], measures=portfolio["measures"],
                           undersampled=portfolio.get("undersampled", [])))
    proofs = _operational_proofs(options, members)
    if proofs:
        plan["study"]["operational_proofs"] = proofs
    if policy is not None:
        plan["risk_policy"] = policy
    elif portfolio.get("identity") not in (None, plan["identity"]):
        raise ValueError("A identidade da carteira diverge do relatório das visões; refaça o relatório.")
    if spread_stop_max_bps is not None:
        plan["spread_stop_max_bps"] = ultra_market_ultra7.spread_stop_limit(spread_stop_max_bps)
        plan["identity"] = digest({"portfolio_identity": plan["identity"], "spread_stop_max_bps": spread_stop_max_bps})
    if currency != "USD":
        plan["account_currency"] = currency
    if context := portfolio_context.normalize(context_policy):
        portfolio_context.check_routes(context, routes)
        if context.get("pause_days"):
            if policy is None:
                raise ValueError("pause_days exige a régua de risco por Expert.")
            for route in routes:
                route["owner_rules"]["risk"]["pause_seconds"] = context["pause_days"] * 86400
        plan["context_policy"] = context
        plan["identity"] = digest({"portfolio_identity": plan["identity"], "context_policy": context})
    return dict(plan, plan_sha256=digest(plan))


def check_window(plan, manifest):
    """A fita precisa ser a janela comum da matriz, no mesmo ativo, relógio, conta e alavancagem."""
    if plan["schema"] != SCHEMA or plan["symbol"] != manifest["symbol"] or plan["clock"] != manifest["time"]["basis"]:
        raise ValueError("A fita deve ser do mesmo ativo e do relógio bruto do servidor MT5.")
    if (manifest["time"]["start_msc"], manifest["time"]["end_msc"]) != (plan["start_msc"], plan["end_msc"]):
        raise ValueError("A fita precisa cobrir exatamente a janela comum da matriz.")
    if (manifest["account"]["leverage"] != plan["leverage"]
            or manifest["account"]["currency"] != plan.get("account_currency", "USD")):
        raise ValueError("A conta DEMO da fita tem moeda ou alavancagem diferente da matriz.")
    if manifest["coverage"]["off_grid"]:
        raise ValueError("A fita contém preços fora da grade congelada do símbolo.")
    if "spread_stop_max_bps" in plan:
        ultra_market_ultra7.spread_stop_limit(plan["spread_stop_max_bps"])
    routes = plan["routes"]
    context = portfolio_context.normalize(plan.get("context_policy"))
    if context != plan.get("context_policy"):
        raise ValueError("context_policy: política fora da forma congelada.")
    portfolio_context.check_routes(context, routes)
    experiment = (portfolio_context.trajectory_binding(plan["trajectory_experiment"])
                  if "trajectory_experiment" in plan else None)
    if trajectory := (context or {}).get("trajectory") or experiment:
        if (trajectory["training_end_msc"] > plan["start_msc"]
                or trajectory["evaluation_manifest_sha256"] != manifest["manifest_hash"]):
            raise ValueError("Trajetória: a fita precisa ser a avaliação congelada após o treino.")
        if experiment and any(trajectory.get(key) != value for key, value in experiment.items()):
            raise ValueError("Trajetória: a política diverge da identidade do par.")
    if (len(routes) < 2 or [route["magic"] for route in routes] != list(range(MAGIC_BASE, MAGIC_BASE + len(routes)))
            or any(float(route["risk_pct"]) > float(plan["cap_pct"]) for route in routes)):
        raise ValueError("Rotas, prioridades ou risco da carteira mudaram depois de congeladas.")


def _schema(db):
    with db.engine.begin() as conn:
        conn.execute(text(f"CREATE TABLE IF NOT EXISTS {TABLE} (pass_id TEXT PRIMARY KEY, source TEXT NOT NULL, "
                          "symbol TEXT NOT NULL, identity TEXT NOT NULL, status TEXT NOT NULL, "
                          "result_json TEXT NOT NULL, created_at TEXT NOT NULL)"))


def record(db, result):
    _schema(db)
    with db.engine.begin() as conn:
        conn.execute(text(f"INSERT INTO {TABLE} (pass_id, source, symbol, identity, status, result_json, created_at) "
                          "VALUES (:p,:s,:y,:i,:t,:j,:c)"),
                     dict(p=result["pass_id"], s=result["source"], y=result["symbol"], i=result["identity"],
                          t=result["status"], j=json.dumps(result, sort_keys=True, ensure_ascii=False),
                          c=result["finished_at"]))


def lookup(db, source, symbol, ident):
    """Passe nativo mais recente para a mesma carteira; None quando a identidade mudou ou nunca rodou."""
    if db is None or not inspect(db.engine).has_table(TABLE):
        return None
    with db.engine.connect() as conn:
        row = conn.execute(text(f"SELECT result_json FROM {TABLE} WHERE source=:s AND symbol=:y AND identity=:i "
                                "ORDER BY created_at DESC LIMIT 1"), dict(s=source, y=symbol, i=ident)).fetchone()
    return json.loads(row[0]) if row else None


def confirmation(result):
    """Resumo gravado no relatório no lugar do aviso de pendência."""
    keys = ("status", "pass_id", "variant", "reasons", "net", "return_pct", "equity_drawdown_pct", "filled_entries",
            "blocked_entries", "peak_simultaneous_positions", "study_net", "study_gap", "receipt_path", "report_path",
            "report_sha256", "result_path", "finished_at")
    summary = {key: result.get(key) for key in keys}
    if "operational_proofs" in result:
        summary["operational_proofs"] = result["operational_proofs"]
    return summary


def approved(value):
    return isinstance(value, dict) and value.get("status") == APPROVED


def _verdict(receipt, measures, plan):
    reasons = []
    if receipt["status"] not in ultra_market_ultra7.ACCEPTED:
        reasons.append("O Tester não conciliou o passe: " + str(receipt.get("reason") or
                                                                 receipt.get("comparison", {}).get("issues")))
        return INCOMPLETE, reasons
    if plan.get("trajectory_experiment"):
        return "estudo_pareado", ["O passe integra um estudo comparativo de trajetória."]
    if measures["net_cents"] <= 0:
        reasons.append("O passe nativo da carteira não teve resultado líquido positivo.")
    if plan["study"]["full"]["n"] and not measures["filled_entries"]:
        reasons.append("O passe nativo não abriu posições, embora o estudo tenha operado.")
    unobserved = [f"{proof['arm']} ({', '.join(proof['pending'])})"
                  for proof in plan["study"].get("operational_proofs", {}).values() if proof["pending"]]
    if unobserved:
        reasons.append("Falta evidência de aplicação por método em " + "; ".join(unobserved) + ".")
        return INCOMPLETE, reasons
    return (APPROVED if not reasons else REPROVED), reasons


def frozen(path):
    """Plano congelado de um passe anterior, conferido pela própria assinatura: repete a mesma carteira mesmo depois
    que a matriz avançou e mudou os membros (comparação limpa entre versões do código)."""
    plan = json.loads(Path(path).read_text(encoding="utf-8"))
    body = {key: value for key, value in plan.items() if key != "plan_sha256"}
    if plan.get("schema") != SCHEMA or digest(body) != plan.get("plan_sha256"):
        raise ValueError("O plano congelado não confere com a própria assinatura.")
    if "spread_stop_max_bps" in plan:
        ultra_market_ultra7.spread_stop_limit(plan["spread_stop_max_bps"])
    return plan


def run(config, db, snapshot, report, output, *, timeout=1800, variant="campeoes", private_root=None, plan=None,
        policy=None, spread_stop_max_bps=None, context_policy=None):
    """Roda o passe nativo na fita DEMO da janela comum e grava o resultado conciliado.

    Com `private_root`, o Tester roda numa cópia privada do terminal (como as sessões da campanha), sem depender
    do terminal configurado estar fechado.
    """
    from ..robots.ultra_market_runner import run as run_native

    if plan is not None and (spread_stop_max_bps is not None or context_policy is not None):
        raise ValueError("O limite de spread/stop e o contexto pertencem ao plano congelado.")
    plan = plan if plan is not None else freeze(report, variant, policy, spread_stop_max_bps=spread_stop_max_bps,
                                                context_policy=context_policy)
    variant = plan.get("variant", variant)
    manifest = ultra_market.verify(snapshot)
    check_window(plan, manifest)
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=False, mode=0o700)
    ultra_market_preset.write(output / "carteira-plano.json", plan)
    terminal = None
    if private_root is not None:
        from uuid import uuid4
        from ..robots import sessions
        terminal = Path(private_root) / f"carteira-{uuid4().hex[:16]}"
        config = sessions.private_terminal(config, terminal, plan["symbol"])
    alerts = tape_quality(snapshot, output)
    receipt = run_native(config, snapshot, output / "tester", mode="portfolio", timeout=timeout, ultra7=plan,
                         filter_hours=False, control=None)
    return _settle(db, plan, manifest["manifest_hash"], receipt, output, variant, terminal, tape_alerts=alerts)


def conclude(db, output):
    """Refaz as medidas de um passe já executado a partir do plano e do recibo gravados (sem rodar o Tester)."""
    output = Path(output).resolve()
    plan = json.loads((output / "carteira-plano.json").read_text(encoding="utf-8"))
    previous = json.loads((output / "carteira-nativa.json").read_text(encoding="utf-8"))
    path = Path(previous["receipt_path"]).resolve()
    if not path.is_relative_to(output / "tester"):
        raise ValueError("O recibo do Tester precisa estar dentro do passe.")
    # A retomada (ultra-market-tester-resume) grava a conciliação refeita ao lado do recibo original.
    if (path.parent / "reconciled" / "receipt.json").is_file():
        path = path.parent / "reconciled" / "receipt.json"
    receipt = json.loads(path.read_text(encoding="utf-8"))
    if previous.get("plan_sha256") != plan["plan_sha256"]:
        raise ValueError("O resultado gravado não pertence a este plano.")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    # O resultado anterior fica como evidência; a conclusão vira outro arquivo e outro registro.
    return _settle(db, plan, previous["snapshot_sha256"], receipt, output, plan.get("variant", "campeoes"),
                   previous.get("private_terminal"), name=f"carteira-nativa-conclusao-{stamp}.json",
                   suffix=f"-conclusao-{stamp}", tape_alerts=previous.get("tape_alerts"))


def tape_quality(snapshot, output):
    """Perfil diário da fita (ticks e spread por dia) e os dias anômalos, gravados em `output`; o passe usa a fita
    como ela é, e o alerta explica custos que vêm do feed do servidor (ex.: spread fixo de 20 pts em 27–28/10)."""
    coverage = ultra_market.diagnostics(snapshot)["coverage"]
    quality = dict(daily=coverage["daily"], anomalous_days=coverage["anomalous_days"],
                   rule=f"spread mediano > {ultra_market.SPREAD_FACTOR} × p90 típico ou ticks < "
                        f"{ultra_market.TICKS_SHARE:.0%} de um dia típico")
    ultra_market_preset.write(Path(output) / "qualidade-da-fita.json", quality)
    return quality["anomalous_days"]


def _settle(db, plan, manifest_hash, receipt, output, variant, terminal, name="carteira-nativa.json", suffix="",
            tape_alerts=None):
    result = dict(schema=RESULT_SCHEMA,
                  pass_id=(receipt.get("attempt") or digest([plan["plan_sha256"], str(output)])) + suffix,
                  source=plan["source"], symbol=plan["symbol"], identity=plan["identity"], variant=variant,
                  plan_sha256=plan["plan_sha256"], snapshot_sha256=manifest_hash,
                  receipt_status=receipt["status"], receipt_path=receipt["receipt_path"],
                  study_net=plan["study"]["full"]["net"], result_path=str(output / name),
                  private_terminal=str(terminal) if terminal else None)
    if proofs := plan["study"].get("operational_proofs"):
        result["operational_proofs"] = proofs
    if "spread_stop_max_bps" in plan:
        result["spread_stop_max_bps"] = plan["spread_stop_max_bps"]
    if "context_policy" in plan:
        result["context_policy_sha256"] = digest(plan["context_policy"])
    if "account_currency" in plan:
        result["currency"] = plan["account_currency"]
    measures = None
    if receipt["status"] in ultra_market_ultra7.ACCEPTED:
        if (receipt["manifest_hash"] != manifest_hash
                or receipt["ultra7"]["plan_sha256"] != digest(plan) or receipt["ultra7"]["filter_hours"]
                or receipt["ultra7"].get("spread_stop_max_bps") != plan.get("spread_stop_max_bps")
                or receipt["ultra7"].get("context_policy_sha256") != result.get("context_policy_sha256")):
            receipt = dict(receipt, status="diverged", reason="O recibo não corresponde ao plano ou à fita.")
        else:
            try:
                measures = ultra_market_ultra7.measurements(receipt)
            except (OSError, ValueError) as error:
                receipt = dict(receipt, status="incomplete", reason=str(error))
    status, reasons = _verdict(receipt, measures or {}, plan)
    if tape_alerts:
        result["tape_alerts"] = tape_alerts
        reasons = [*reasons, "A fita tem dias anômalos (" + ", ".join(row["day"] for row in tape_alerts)
                   + "); o resultado inclui o custo desses dias como o MT5 o executou."]
    if measures:
        result.update(net=measures["net_cents"] / 100, return_pct=measures["return_pct"],
                      equity_drawdown_pct=measures["equity_drawdown_pct"],
                      filled_entries=measures["filled_entries"], blocked_entries=measures["blocked_entries"],
                      peak_simultaneous_positions=measures["peak_simultaneous_positions"], owners=measures["owners"],
                      report_path=str(Path(receipt["receipt_path"]).with_name("report.htm")),
                      report_sha256=receipt["report_sha256"], binary_sha256=receipt.get("binary_sha256"),
                      source_sha256=receipt.get("source_sha256"),
                      # Projeção do estudo (livros somados) × passe nativo no MT5, na mesma janela e conta.
                      study_gap=(None if plan.get("trajectory_experiment") else
                                 round(measures["net_cents"] / 100 - float(plan["study"]["full"]["net"]), 2)))
    result.update(status=status, reasons=reasons, finished_at=datetime.now(timezone.utc).isoformat())
    ultra_market_preset.write(output / name, result)
    if db is not None and not plan.get("trajectory_experiment"):
        record(db, result)
    return result
