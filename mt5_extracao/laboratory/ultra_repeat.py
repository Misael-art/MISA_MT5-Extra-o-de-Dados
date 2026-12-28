"""Conferência de duas sessões de diagnóstico. A CPU pode variar entre os passes."""
from ..experiments.schema import digest
from ..robots import ultra_attempts as attempts
from .ultra_diagnostic import PURPOSE


def _samples(result):
    p = result["performance"]
    report = {}
    for kind in ("bar","tick"):
        values = p.get("latency",{}).get(kind,{})
        expected = p["bars"] if kind=="bar" else p["ticks"]-p["bars"]
        bounds = [values.get("p"+str(n)+"_upper_us") for n in (50,95,99)]
        maximum = p[kind+"_max_us"]
        if (not expected or expected!=values.get("samples") or any(type(n)!=int for n in bounds)
                or not 0<=bounds[0]<=bounds[1]<=bounds[2]<=maximum):
            raise ValueError("Distribuição incompleta ou incompatível com a contagem de ciclos.")
        limit = p["limits"][kind]
        late = p["late_"+kind+"s"]
        if not (0<=late<=expected and (maximum>limit)==bool(late)):
            raise ValueError("Inconsistência entre atrasos e pior tempo do ciclo.")
        report[kind] = dict(values,max_us=maximum,limit_us=limit,late=late)
    return report


def _compare(left, right):
    if any(left[k]==right[k] for k in ("attempt","session","binding")):
        raise ValueError("Use dois passes distintos, cada um em seu perfil.")
    for r in (left,right):
        p = r["preset"]["policy"]
        m = r["comparison"]
        if (r["status"]!=PURPOSE or "study" in p or
                any(doc.get("activation_authorized") is not False or doc.get("economic_approval") is not False
                    for doc in (r,p,m)) or p["purpose"]!=PURPOSE or m["purpose"]!=PURPOSE or
                p["plan_sha256"]!=digest({k:v for k,v in p.items() if k!="plan_sha256"}) or
                m["conditions"]!=p["shared"]["origins"] or m["owners"]!=len(p["routes"])):
            raise ValueError("A comparação exige provas técnicas sem promoção econômica.")
    if any(left[key]!=right[key] for key in ("manifest_hash","package_sha256","source_closure_sha256",
                                             "preset_sha256","preset","window")):
        raise ValueError("Os passes não reproduzem o mesmo plano, código, dados e pacote.")
    a,b = left["comparison"],right["comparison"]
    differences = [key for key in ("build","ticks","owners","conditions","tape","orders","deals","peak",
                                    "costs","equity_cents","margin","quotes_exact","stream") if a[key]!=b[key]]
    if any("gradient" in r for r in left["preset"]["policy"]["routes"] if isinstance(r,dict)):
        if not a.get("gradient_audit") or a.get("gradient_audit")!=b.get("gradient_audit"):
            differences.append("gradient_audit")
    if a.get("tick_audit")!=b.get("tick_audit"):
        differences.append("tick_audit")
    for group in ("trace","performance"):
        keys = set(a[group]) | set(b[group])
        if group=="performance":
            if "journal" in keys:
                keys.remove("journal")
                def history(result):
                    return {k:v for k,v in result[group].get("journal",{}).items()
                            if k not in ("load_us","save_us")}
                if history(a)!=history(b):
                    differences.append("performance.journal")
            keys -= {"latency","max_us","total_us","bar_max_us","tick_max_us","late_bars","late_ticks"}
        differences.extend(group+"."+k for k in sorted(keys) if a[group].get(k)!=b[group].get(k))
    times = [_samples(m) for m in (a,b)]
    issues = sorted(set(a["issues"]) | set(b["issues"]))
    if any(t["late"] for r in times for t in r.values()) and "deadline" not in issues:
        issues.append("deadline")
    if any(m["stream"]!="tick_stream_matches" or not m["quotes_exact"] for m in (a,b)) and "tick_stream" not in issues:
        issues.append("tick_stream")
    if any(m["ticks"]!=left["window"]["ticks"] or not m["deals"] or not m["orders"] for m in (a,b)):
        issues.append("coverage")
    result = dict(plan=left["preset"]["policy"]["plan_sha256"],receipts=[digest(left),digest(right)],
                  conditions=a["conditions"],owners=a["owners"],cycles=times,issues=issues,
                  differences=differences,same_trajectory=not differences,repeatable=not differences and not issues,
                  activation_authorized=False,economic_approval=False)
    return dict(result,signature=digest(result))


def compare(db, config, first, second):
    def read(key):
        item = attempts.read(db,key)
        attempts.require(item["state"]=="insufficient")
        receipt = attempts.evidence(db,config,item)
        attempts.require(receipt["session"]==item["session"] and receipt["comparison"]==item["result"]
                         and receipt["package_sha256"]==item["package"] and receipt["binary_sha256"]==item["binary"])
        return receipt
    return _compare(read(first),read(second))
