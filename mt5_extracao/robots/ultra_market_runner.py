"""Passe explícito da carteira no Tester DEMO, com a Session e o lease do projeto."""
from datetime import datetime,timedelta
from pathlib import Path
import socket

from ..analytics.data_eligibility import tester_report
from ..experiments.schema import digest,encoded
from ..laboratory import (champion_portfolio as portfolio, portfolio_attribution,
                          portfolio_journal, ultra_market as market, ultra_market_decisions,
                          ultra_market_portfolio_audit as audit)
from ..resources.files import _session_manifest,_session_path
from . import mt5_tools as mt5, sessions, ultra_attempts as attempts, ultra_market_portfolio as generator
from .ultra_attempts import require

NAME = "UltraPlus"


def _regular(path):
    require(path.is_file() and not path.is_symlink(),"Arquivo da tentativa ausente ou substituído por link.")
    return path


def _hash(path):
    return market._sha(_regular(path))


def _verify(directory,bundle):
    for name,sha in bundle["source_files"].items():
        file=directory/name
        require(file.resolve().is_relative_to(directory.resolve()) and _hash(file)==sha,
                "Um fonte do Ultra foi alterado. Preserve a tentativa para conferência.")


def _load(db,config,state,plan,robots,guard):
    root=attempts.folder(db,config,state)
    manifest=market.verify(root/"market",ident=state["manifest"],check=guard.check)
    require(manifest["plan"]==plan["plan_sha256"]==state["plan"])
    bundle=generator.export(robots,plan,manifest,root/"package"/(NAME+".mq5"),
                            attempt=state["attempt"],check_only=True)
    require(digest(bundle)==state["bundle"] and bundle["package_sha256"]==state["package"]
            and _hash(root/"Ultra.json")==state["package"],"O pacote ou o gerador mudou desde a preparação.")
    _verify(root/"package",bundle)
    return root,manifest,bundle


def _observe(ctx,plan,owner=None):
    return ctx.gateway.portfolio_observation(plan["symbol"],plan["basis"]["terms"],expected_owner=owner)


def _verified_owner(ctx,plan,item):
    """O login permanece fora do Ultra, da fita, dos dados da API e do recibo baixável."""
    owner, _ = _observe(ctx,plan)
    require(item.get("demo_context") == digest([item["attempt"],plan["plan_sha256"],owner]),
            "A conta DEMO foi alterada desde a preparação. Prepare uma nova tentativa na conta desejada.")
    return owner


def _same_market(ctx,plan,manifest,owner):
    _,current=_observe(ctx,plan,owner)
    require(all(manifest[k]==current[k] for k in ("contract","source","account")),
            "Propriedades atuais divergentes da conferência da carteira.")


def prepare(ctx,robots,plan,*,guard,progress):
    db,config=ctx.db,ctx.config
    owner,observed=_observe(ctx,plan)
    estimate=market.estimate(db,plan)
    state=attempts.create(db,plan["plan_sha256"])
    try:
        root=attempts.folder(db,config,state)
        root.mkdir(exist_ok=False,parents=True,mode=0o700)
        copies=3 if plan.get("purpose")=="diagnostic_only" else 2
        guard.check(path=root,reserve_bytes=estimate["per_tape"]*copies+(estimate["rows"] if copies==3 else 0))
        manifest=market.capture(db,plan,observed,root/"market",check=guard.check,progress=progress)
        _same_market(ctx,plan,manifest,owner)
        progress("Conferindo o motor de cada participante e gerando o Ultra de pesquisa…")
        bundle=generator.export(robots,plan,manifest,root/"package"/(NAME+".mq5"),attempt=state["attempt"])
        attempts.write(root/"Ultra.json",generator.package_bytes(bundle))
        _verify(root/"package",bundle)
        guard.check()
        state=attempts.move(db,state,"ready",manifest=manifest["manifest_hash"],rows=manifest["coverage"]["rows"],
                            bytes=manifest["bytes"],package=bundle["package_sha256"],bundle=digest(bundle),
                            demo_context=digest([state["attempt"],plan["plan_sha256"],owner]))
        return attempts.summary(state)
    except Exception:
        attempts.interrupted(db,state)
        raise


class PortfolioPass:
    """O binário privado é executável apenas no Tester. Nunca usa a instalação operacional como destino."""
    def __init__(self, ctx, robots, plan, root, manifest, bundle, owner, progress):
        self.ctx,self.robots,self.plan=ctx,robots,plan
        self.root,self.manifest,self.bundle=root,manifest,bundle
        self.owner,self.progress=owner,progress
        self.state=None

    def run(self,session):
        require(self.state and self.state["state"]=="reserved" and self.state["session"]==session.id)
        config,directory=session.child_config,session.directory
        check=session._check_cancel
        plan,bundle=self.plan,self.bundle
        require(session.db is self.ctx.db and session.mode=="backtest" and
                directory.resolve()==_session_path(self.ctx.config,session.id).resolve() and
                mt5.install_dir(config).resolve()==directory.resolve()!=mt5.install_dir(self.ctx.config).resolve()
                and mt5.data_dir(config).resolve()==directory.resolve())
        common=mt5.common_files_dir(config)
        require(common is not None,"Falta a pasta comum do Tester nesta instalação.")
        common_package=common/bundle["package_name"]
        common_tape=common/bundle["tape"]
        outputs=[common_tape]
        if "history_tape" in bundle:
            outputs.append(common/bundle["history_tape"])
        require(not any(p.exists() or p.is_symlink() for p in (common_package,*outputs)),
                "Já há arquivos desta tentativa. Use a conferência, sem repetir o passe.")
        check(path=common,reserve_bytes=self.state["bytes"]*len(outputs)+bundle["package_size"])
        _same_market(self.ctx,plan,self.manifest,self.owner)
        self.state=attempts.move(session.db,self.state,"compiling")
        self.progress("Compilando o Expert da carteira em perfil privado…")
        target=directory/"MQL5"/"Experts"/"MT5XUltra"
        target.mkdir(parents=True,exist_ok=False)
        for relative, expected in bundle["source_files"].items():
            original=self.root/"package"/relative
            require(_hash(original)==expected and (target/relative).resolve().is_relative_to(target.resolve()))
            sessions._copy_file(original,target/relative,check=check)
        _verify(target,bundle)
        source=target/(NAME+".mq5")
        editor=mt5.find_metaeditor(config)
        require(editor.resolve().parent==directory.resolve() and _hash(editor))
        def compile_private(line, cwd, prefix, timeout):
            include=mt5._windows_path(directory/"MQL5",prefix)
            return session._run_command(line+' /include:"'+include+'"',cwd,prefix,timeout,compiling=True)

        result=mt5.compile_source(source,editor,mt5.wine_prefix(config),run=compile_private,timeout=900)
        if not result.ok or result.errors or result.warnings:
            raise ValueError("A compilação do Ultra precisa terminar sem erros nem avisos. "+result.summary)
        installed=source.with_suffix(".ex5")
        require(Path(result.compiled).resolve()==installed.resolve())
        binary=_hash(installed)
        self.progress("Vinculando os bytes do pacote ao binário privado do Tester…")
        key="mt5x_ultra_"+session.id
        parameters=mt5.write_tester_set(directory,key,dict(UltraBinarySha=binary,UltraBinding=bundle["binding"]))
        params_path=directory/"MQL5"/"Profiles"/"Tester"/parameters
        with socket.socket() as listener:
            listener.bind(("127.0.0.1",0))
            port=listener.getsockname()[1]
        first,until=(datetime(1970,1,1)+timedelta(milliseconds=plan[k]) for k in ("start_msc","end_msc"))
        ini=mt5.tester_ini(mt5.expert_name(installed,directory),plan["symbol"],plan["timeframe"],first,until,
                           plan["deposit_cents"]/100,key,model="4",visual=False,port=port,
                           parameters=parameters,currency=plan["basis"]["currency"],leverage=plan["leverage"])
        ini+="ExecutionMode=0\r\n"
        # run_tester remove o .ini de lançamento no finally. A tentativa guarda os bytes
        # comparados antes de iniciar o processo, inclusive quando não há retorno do lançador.
        archived=self.root/"Tester.request"
        attempts.write(archived,ini.encode("utf-16"))
        attempts.write(common_package,generator.package_bytes(bundle))
        require(_hash(common_package)==self.state["package"])
        self.state=attempts.move(session.db,self.state,"testing",port=port,binary=binary,
                                set_sha256=_hash(params_path),ini=_hash(archived))
        self.progress("Tester DEMO em andamento. Apenas o histórico da sessão privada será simulado…")

        def launch(*args):
            check()
            _same_market(self.ctx,plan,self.manifest,self.owner)
            _verify(target,bundle)
            require(_hash(installed)==binary and _hash(params_path)==self.state["set_sha256"]
                    and _hash(common_package)==bundle["package_sha256"] and not any(p.exists() or p.is_symlink() for p in outputs)
                    and _hash(archived)==self.state["ini"] and
                    _regular(directory/(key+".ini")).read_bytes()==_regular(archived).read_bytes()==ini.encode("utf-16"))
            return session._run_command(*args)

        html=mt5.run_tester(config,directory,ini,key,run=launch,timeout=6*3600,
                            is_running=lambda:bool(sessions.owned_processes(config,strict=True)))
        require(_hash(installed)==binary and _hash(common_package)==bundle["package_sha256"])
        return dict(attempt=self.state["attempt"],plan=self.state["plan"],binary_sha256=binary,
                    report_sha256=_hash(html),package_sha256=bundle["package_sha256"],activation_authorized=False)


class AgentLogs:
    """Arquivos diários do mesmo agente privado, sem carregar o histórico inteiro em memória."""
    def __init__(self, data, port, check):
        self.check=check
        root=data/"Tester"/f"Agent-127.0.0.1-{port}"/"logs"
        self.root=root
        self.files=sorted(root.glob("[0-9]"*8+".log"))
        require(self.files and root.resolve().is_relative_to(data.resolve()),
                "O diário do agente privado não foi encontrado. Preserve a sessão.")
        self.hashes={file.name:_hash(file) for file in self.files}

    def splitlines(self):
        for file in self.files:
            self.check()
            with file.open("rb") as source:
                head=source.read(64)
            encoding=("utf-16" if head.startswith((b"\xff\xfe",b"\xfe\xff")) else
                      "utf-16-le" if b"\0" in head else "utf-8-sig")
            with file.open("r",encoding=encoding) as stream:
                for i,line in enumerate(stream):
                    if i%8192==0:
                        self.check()
                    yield line.rstrip("\r\n")

    def unchanged(self):
        return (sorted(self.root.glob("[0-9]"*8+".log")) == self.files and
                all(self.hashes[file.name]==_hash(file) for file in self.files))


def _report_proof(path,expected=None):
    """Uma interrupção pode deixar fita e log sem relatório final. Nunca relançar."""
    require(path.is_file() and not path.is_symlink() and path.stat().st_size>0,
            "Passe sem relatório final íntegro. Preserve a sessão. A conferência não repete o teste.")
    require(path.stat().st_size<=64*1024**2,"O relatório ultrapassa o limite de leitura. Preserve a sessão.")
    result=_hash(path)
    if expected is not None:
        require(result==expected,"O relatório do Tester mudou após a execução. Preserve a tentativa.")
    return result


def _artifacts(ctx,item,root,bundle,check):
    data=_session_path(ctx.config,item["session"])
    require(data.is_dir() and not data.is_symlink())
    private=sessions._private_config(ctx.config,data)
    require(not sessions.owned_processes(private,("terminal64.exe","MetaEditor64.exe","metatester64.exe"),
                                        strict=True,launchers=True),"Ainda há um processo da sessão. Aguarde o encerramento.")
    # Após uma queda o processo já pode ter saído antes da gravação do manifesto final.
    # O vínculo pré-lançamento ainda exige todos os arquivos da mesma sessão.
    target=data/"MQL5"/"Experts"/"MT5XUltra"
    _verify(target,bundle)
    require(_hash(target/(NAME+".ex5"))==item["binary"])
    key="mt5x_ultra_"+item["session"]
    require(_hash(data/"MQL5"/"Profiles"/"Tester"/(key+".set"))==item["set_sha256"]
            and _hash(root/"Tester.request")==item["ini"],
            "A configuração do Tester diverge do arquivo conferido no lançamento.")
    transient=data/(key+".ini")
    if transient.exists() or transient.is_symlink():
        require(_hash(transient)==item["ini"], "O arquivo temporário do Tester diverge da tentativa.")
    html=data/(key+".htm")
    report_sha=_report_proof(html,item.get("report_sha256"))
    journal=AgentLogs(data,item["port"],check)
    common=mt5.common_files_dir(private)
    require(common is not None)
    packet=_regular(common/bundle["package_name"])
    require(_hash(packet)==item["package"])
    tape=_regular(common/bundle["tape"])
    require(tape.resolve().parent==packet.resolve().parent==common.resolve())
    return data,common,journal,html,tape,report_sha


def _measure(ctx,plan,item,root,bundle,book,guard,progress):
    data,common,journal,html,tape,report_hash=_artifacts(ctx,item,root,bundle,guard.check)
    progress("Conferindo cada tick e a ordem dentro de cada milissegundo…")
    ticks=market.compare_probe(root/"market",tape,binding=bundle["binding"],agent_journal=journal,
                               manifest_hash=bundle["manifest_hash"],check=guard.check)
    progress("Confrontando sinais, ordens, negócios, reservas e custos com o relatório do Tester…")
    content=mt5.read_log_text(html)
    quality=tester_report(content,"4")
    receipt=dict(bundle,attempt=item["attempt"],mode="portfolio",binary_sha256=item["binary"],
                 session=item["session"],report_sha256=report_hash,journals=journal.hashes,
                 tester_request_sha256=item["ini"],parameters_sha256=item["set_sha256"],
                 tester_data_quality=quality,activation_authorized=False,economic_approval=False)
    decisions=ultra_market_decisions.reference(ctx.db,plan,check=guard.check)
    comparison=audit.compare(receipt,ticks,journal,content,common,root,reference=decisions,poll=guard.check)
    issues=comparison["issues"]
    if quality["real_tick_fraction_reported"]!=1 or quality["real_tick_coverage_status"]!="reported":
        issues.append("real_ticks_report")
    receipt["comparison"]=comparison
    comparison["ultra7"]=dict(peak_margin_cents=comparison["exposure"]["peak_cents"],
                              lowest_free_margin_cents=comparison["exposure"]["lowest_free_cents"])
    gap=None
    if comparison["deals"]:
        try:
            gap=portfolio_attribution.attribute(receipt,{},verified_rows=book)
            portfolio_journal.associate(receipt,gap,journal.splitlines())
            gap["differences"]=portfolio_attribution.differences(gap)
            if not portfolio_attribution.condition_links(plan, comparison["filled_conditions"], gap["positions"]):
                issues.append("condition_ticket")
            receipt["attribution"]=gap
            if gap["differences"]:
                issues.append("projection_mismatch")
        except (ValueError,KeyError,TypeError,ArithmeticError):
            gap=None
            issues.append("portfolio_attribution")
    elif plan["study"]["full"]["n"]:
        issues.append("projection_mismatch")
    if issues:
        comparison["status"]="portfolio_diverged"
    receipt["status"]=comparison["status"]
    require(journal.unchanged() and _hash(html)==report_hash and _hash(tape)==ticks["tape_sha256"],
            "O relatório ou o diário mudou durante a conferência.")
    guard.check()
    result=dict(status=receipt["status"],issues=issues,sync=comparison["synchronization"],
                performance=comparison["performance"],margin=comparison["exposure"],
                orders=comparison["totals"]["orders"],deals=comparison["totals"]["deals"],
                peak=comparison["peak"]["chronological"],cash=comparison["final"]["cash"],
                currency=bundle["account_currency"],native_ticks=ticks,real_pct=quality["real_tick_fraction_reported"],
                reservations=comparison["reservations"],attribution=None if not gap else
                {k:gap[k] for k in ("study","native","delta","components","matched","study_only","native_only","by_owner","differences")})
    state="diverged" if issues else "verified" if receipt["status"]=="portfolio_matches" else "insufficient"
    key=digest(receipt)
    out=root/("receipt-"+key+".json")
    raw=encoded(receipt).encode("utf-8")
    guard.check(path=root,reserve_bytes=len(raw))
    if out.exists():
        require(_hash(out)==key)
    else:
        attempts.write(out,raw)
    require(_hash(out)==key)
    return attempts.move(ctx.db,item,state,result=result,receipt=key)


def _launch(ctx,robots,plan,state,root,manifest,bundle,guard,progress):
    """Mesma reserva atômica e mesmo perfil privado para as medições do Tester."""
    db, config = ctx.db, ctx.config
    owner=_verified_owner(ctx,plan,state)
    _same_market(ctx,plan,manifest,owner)
    job=PortfolioPass(ctx,robots,plan,root,manifest,bundle,owner,progress)
    lead,=[r for r in robots if r.key==plan["routes"][0]["robot"]]
    session=sessions.Session(db,config,lead,plan["symbol"],plan["timeframe"],mode="backtest",
                              native_options=dict(control=guard,portfolio=job),visible=False)
    job.state=attempts.move(db,state,"reserved",session=session.id)
    try:
        session.run()
        if session.exception:
            raise session.exception
        require(session.state=="completed","O Tester não concluiu o passe privado.")
        evidence=_session_manifest(session.directory)
        require(evidence["run"]==session.record and evidence["owner_store"]==job.state["store"])
        return attempts.move(db,job.state,"collecting",report_sha256=session.record["report_sha256"])
    except Exception:
        attempts.interrupted(db,job.state)
        raise


def evaluate(ctx,robots,request,*,guard,progress):
    db,config=ctx.db,ctx.config
    action=request["action"]
    preparing=action=="ultra_prepare"
    if preparing:
        key=request["plan"]
    else:
        state=attempts.read(db,request["attempt"])
        require(request["signature"]==digest(state))
        if action=="ultra_tester":
            require(request.get("acknowledge") is True and state["state"]=="ready")
        else:
            require(action=="ultra_recover" and attempts.summary(state)["can_recover"],
                    "A tentativa ainda está ativa ou já teve seu resultado conferido.")
        key=state["plan"]
    collected=[]
    plan=portfolio.reproduce(db,robots,key,guard=guard,progress=progress,collected=collected)
    if preparing:
        return prepare(ctx,robots,plan,guard=guard,progress=progress)
    count=len(plan["routes"])
    require(not guard.limits.max_jobs or guard.limits.max_jobs >= 2*count+2+len(plan["index"]["groups"]),
            "Reserve orçamento para o teste conjunto e a conferência de sinais de todos os participantes.")
    root,manifest,bundle=_load(db,config,state,plan,robots,guard)
    progress("Aguardando uso exclusivo do Tester…")
    with mt5.tester_lease(guard.check):
        if action=="ultra_tester":
            state=_launch(ctx,robots,plan,state,root,manifest,bundle,guard,progress)
        else:
            # Um perfil ainda em uso impede a leitura no lease. Nunca compilar ou lançar na recuperação.
            if state["state"]=="collecting":
                state=attempts.interrupted(db,state)
            state=attempts.move(db,state,"collecting")
        try:
            final=_measure(ctx,plan,state,root,bundle,collected,guard,progress)
            return attempts.summary(final)
        except Exception:
            attempts.interrupted(db,state)
            raise


def diagnostic(ctx, robots, window, count, *, acknowledge, guard, progress, gradients=None, timeframe="M5", only_missing=False, selected_only=False):
    """Um único passe técnico com relógio e dados observados. Sem livro econômico."""
    from ..laboratory import ultra_diagnostic
    require(acknowledge is True, "Confirme um passe técnico exclusivo no Tester DEMO.")
    db, config = ctx.db, ctx.config
    terms = dict(server=window["source"]["server"], currency=window["account"]["currency"],
                 leverage=window["account"]["leverage"])
    _, observed = ctx.gateway.portfolio_observation(window["symbol"],terms)
    guard.check()
    plan = ultra_diagnostic.benchmark(robots,window,observed,count,gradients=gradients,timeframe=timeframe,selected_only=selected_only)
    require(plan.get("purpose")==ultra_diagnostic.PURPOSE and "study" not in plan)
    require(not guard.limits.max_jobs or guard.limits.max_jobs >= count+2,
            "Orçamento insuficiente para a grade do ensaio.")
    if only_missing:
        # A chave inclui o contrato observado, a origem dos ticks e todos os participantes em ordem.
        previous = attempts.for_plan(db, plan["plan_sha256"])
        for item in previous:
            guard.check()
            if item["state"] == "insufficient" and (item.get("result") or {}).get("cycle_report"):
                receipt = attempts.evidence(db, config, item)
                require(receipt["status"] == ultra_diagnostic.PURPOSE and receipt["comparison"] == item["result"])
                return dict(attempts.summary(item), reused=True)
        require(not previous, "Já existe uma tentativa sem ciclos conferidos. Revise ou recupere o passe no livro.")
    ready = prepare(ctx,robots,plan,guard=guard,progress=progress)
    state = attempts.read(db,ready["attempt"])
    root,manifest,bundle = _load(db,config,state,plan,robots,guard)
    require(state["state"]=="ready" and ready["signature"]==digest(state)
            and manifest["coverage"]["rows"]==window["rows"] and manifest["tick_sha256"]==window["tick_sha256"],
            "A fita importada foi alterada. Prepare uma nova base de diagnóstico.")
    with mt5.tester_lease(guard.check):
        state = _launch(ctx,robots,plan,state,root,manifest,bundle,guard,progress)
        try:
            return diagnostic_readback(ctx,state,root,bundle,guard)
        except Exception:
            attempts.interrupted(db,state)
            raise


def diagnostic_readback(ctx, state, root, bundle, guard):
    """A prova desta grade nunca recebe o estado verified, mesmo com cobertura perfeita."""
    from ..laboratory import ultra_diagnostic
    plan=bundle["preset"]["policy"]
    require(plan.get("purpose")==ultra_diagnostic.PURPOSE and "study" not in plan
            and state["plan"]==plan["plan_sha256"] and state["state"]=="collecting")
    _,common,journal,html,tape,report_hash=_artifacts(ctx,state,root,bundle,guard.check)
    ticks=market.compare_probe(root/"market",tape,binding=bundle["binding"],agent_journal=journal,
                               manifest_hash=bundle["manifest_hash"],check=guard.check)
    source=mt5.read_log_text(html)
    quality=tester_report(source,"4")
    metrics=ultra_diagnostic.measure(dict(bundle,binary_sha256=state["binary"]),ticks,journal,quality,guard.check,common,root,source)
    if "history_tape" in bundle:
        history=_regular(common/bundle["history_tape"])
        require(history.resolve().parent==common.resolve() and history!=tape)
        proof=market.compare_probe(root/"market",history,binding=bundle["binding"],agent_journal=journal,
                                   manifest_hash=bundle["manifest_hash"],check=guard.check,history=True)
        require(_hash(history)==proof["tape_sha256"])
        metrics["tick_audit"]=market.diagnose_history(ticks,proof)
        ticks["history"]=proof
        if proof["status"]!="tick_stream_matches":
            metrics["issues"].append("history_stream")
    require(journal.unchanged() and _hash(html)==report_hash and _hash(tape)==ticks["tape_sha256"])
    receipt=dict(bundle,attempt=state["attempt"],session=state["session"],binary_sha256=state["binary"],
                 report_sha256=report_hash,journals=journal.hashes,status="diagnostic_only",
                 tester_data_quality=quality,native_ticks=ticks,comparison=metrics,activation_authorized=False,economic_approval=False)
    key=digest(receipt)
    output=root/("receipt-"+key+".json")
    if not output.exists():
        attempts.write(output,encoded(receipt).encode())
    require(_hash(output)==key)
    item=attempts.move(ctx.db,state,"insufficient",result=metrics,receipt=key)
    return attempts.summary(item)


def recover_diagnostic(ctx, robots, key, *, signature, guard):
    """Lê um resultado interrompido sem conectar, reservar, compilar ou chamar o terminal."""
    import json
    from ..laboratory.ultra_diagnostic import PURPOSE

    db, config = ctx.db, ctx.config
    with mt5.tester_lease(guard.check):
        state = attempts.read(db,key)
        view = attempts.summary(state)
        require(view["signature"] == signature and view["can_recover"],
                "Tentativa ativa, finalizada ou alterada. Releia o estado.")
        package = _regular(attempts.folder(db,config,state)/"Ultra.json")
        require(0 < package.stat().st_size <= 8388608 and _hash(package)==state["package"])
        plan = json.loads(package.read_text(encoding="utf-8"))["policy"]
        require(plan.get("purpose")==PURPOSE and "study" not in plan)
        root, _, bundle = _load(db,config,state,plan,robots,guard)
        if state["state"] in ("testing","collecting"):
            state = attempts.interrupted(db,state)
        state = attempts.move(db,state,"collecting")
        try:
            return diagnostic_readback(ctx,state,root,bundle,guard)
        except Exception:
            attempts.interrupted(db,state)
            raise
