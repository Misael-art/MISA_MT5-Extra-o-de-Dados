"""Extensão de um preset para o ciclo do Ultra. Nunca altera o .set de uma revisão anterior."""
from copy import deepcopy
from decimal import Decimal

from ..composition.ultra_gradients import require, validate
from ..experiments.schema import digest, encoded

SCHEMA = "mt5x-ultra-gradient-preset/1"


def freeze(route, method, risk_bp, *, revision=1, operational=None):
    """Identifica sinal, parâmetros, janela operacional, ativo, fonte, teto e método em conjunto."""
    require(type(revision) is int and revision>0 and type(risk_bp) is int and
            1<=risk_bp<=50 and Decimal(risk_bp)<=Decimal(str(route["risk_pct"]))*100)
    identity = {k:route[k] for k in ("strategy","parameters","orientation","operations","symbol",
                "timeframe","source","units","inputs","robot","source_fingerprint","package","revision","risk_pct")}
    body = dict(schema=SCHEMA,revision=revision,source=digest(identity),method=deepcopy(validate(method)),
                risk_bp=risk_bp,activation_authorized=False,economic_approval=False)
    if operational is not None:
        from ..composition import gradient_native
        body["operational"] = gradient_native.check(route, body["method"], risk_bp, operational)
    return dict(body,signature=digest(body))


def apply(route, preset):
    require(isinstance(preset,dict) and "gradient" not in route and "gradient_preset" not in route)
    expected = freeze(route,preset.get("method"),preset.get("risk_bp"),revision=preset.get("revision"),
                      operational=preset.get("operational"))
    require(encoded(expected)==encoded(preset),"A revisão do Gradiente diverge da estratégia ou do preset.")
    return dict(route,gradient=deepcopy(expected["method"]),gradient_preset=expected)


def check(route):
    if "gradient" not in route and "gradient_preset" not in route:
        return
    base = {k:v for k,v in route.items() if k not in ("gradient","gradient_preset")}
    rebuilt = apply(base,route.get("gradient_preset"))
    require(digest(rebuilt)==digest(route),"O método do Gradiente mudou depois da revisão.")


def bind(owners, selection, magic_base):
    """Uma lista explícita por estratégia. Cada alternativa recebe seu próprio responsável."""
    require(type(selection) is dict and selection and set(selection)<={r["strategy"] for r in owners})
    rows, priorities = [], []
    for base in owners:
        variants = selection.get(base["strategy"],[None])
        require(type(variants) is list and 0<len(variants)<=32)
        for variant in variants:
            row = base
            if variant is not None:
                require(type(variant) is dict)
                if set(variant) == {"priority", "preset"}:
                    require(type(variant["priority"]) is int)
                    priorities.append(variant["priority"])
                    row = apply(base, variant["preset"])
                elif variant.get("schema")==SCHEMA:
                    row = apply(base,variant)
                else:
                    require(set(variant)=={"method","risk_bp"})
                    row = apply(base,freeze(base,**variant))
            rows.append(dict(row,priority=len(rows),magic=magic_base+len(rows)))
    require(len(rows)<=32 and any("gradient" in row for row in rows))
    if priorities:
        require(sorted(priorities) == list(range(len(rows))), "Prioridade repetida ou incompleta na carteira.")
        rows = [dict(item,priority=i,magic=magic_base+i) for i,item in sorted(zip(priorities,rows))]
    return rows


def replay_selection(db, config, attempt):
    """Recupera do recibo íntegro a seleção para repetir o diagnóstico, sem herdar o resultado."""
    from ..robots import ultra_attempts

    record=ultra_attempts.read(db,attempt)
    require(record["state"]=="insufficient")
    receipt=ultra_attempts.evidence(db,config,record)
    policy=receipt["preset"]["policy"]
    require(receipt["status"]==policy["purpose"]=="diagnostic_only" and "study" not in policy and
            all(obj.get(key) is False for obj in (receipt,policy)
                for key in ("activation_authorized","economic_approval")))
    require(policy["plan_sha256"]==digest({k:v for k,v in policy.items() if k!="plan_sha256"}))
    selection={}
    ordered = policy.get("shared", {}).get("rule") == "selected_only"
    for i, route in enumerate(policy["routes"]):
        check(route)
        preset = deepcopy(route.get("gradient_preset"))
        if ordered:
            require(preset and route["priority"] == i, "Prioridade da seleção diverge do recibo.")
            preset = dict(priority=i, preset=preset)
        selection.setdefault(route["strategy"],[]).append(preset)
    variants={k:v for k,v in selection.items() if any(v)}
    require(variants)
    return variants
