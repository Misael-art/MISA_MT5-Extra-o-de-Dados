"""Presets candidatos com trilha de origem. O único modo nativo oferecido aqui é o Tester privado."""
import json
import re

from mt5_extracao.experiments.schema import encoded
from mt5_extracao.presets import candidates, candidate_parity, execution
from mt5_extracao.strategies import verdicts
from . import presets
from .studies import StudyError

ACTIONS = ("candidate", "reimport", "parity", "save_qualified")
MAX_BYTES = 512 * 1024


def parse(body, *, native=False):
    if not isinstance(body, dict):
        raise StudyError("parametro_invalido", "Informe a revisão do livro.")
    action = body.get("action")
    fields = {"action", "run_id"}
    if not isinstance(body.get("run_id"), str) or not re.fullmatch("[a-zA-Z0-9_-]{1,80}", body["run_id"]):
        raise StudyError("parametro_invalido", "Informe o ensaio salvo.")
    if native:
        fields.update(("mode", "acknowledge"))
        if (action != "tester_demo" or body.get("mode") not in ("backtest", "replay") or
                body.get("acknowledge") is not True):
            raise StudyError("parametro_invalido", "Confirme uma sessão exclusiva de teste em DEMO.")
    elif action not in ACTIONS:
        raise StudyError("parametro_invalido", "Escolha uma ação de pesquisa existente.")
    if action == "reimport":
        fields.add("document")
        raw = body.get("document")
        if not isinstance(raw, str) or not raw or len(raw.encode("utf-8")) > MAX_BYTES:
            raise StudyError("parametro_invalido", "Escolha o JSON exportado com até 512 KiB.")
    if native or action in ("parity", "save_qualified"):
        fields.update(("robot", "package", "fingerprint"))
        if (not isinstance(body.get("robot"), str) or not 1 <= len(body["robot"]) <= 200 or
                not all(isinstance(body.get(k), str) and re.fullmatch("[a-f0-9]{64}", body[k])
                        for k in ("package", "fingerprint"))):
            raise StudyError("parametro_invalido", "Selecione uma correspondência do catálogo e o pacote exato.")
    if fields != set(body):
        raise StudyError("parametro_invalido", "A ação não aceita ajustes nem caminhos externos.")
    return dict(body)


def read_document(raw):
    def unique(pairs):
        item = dict(pairs)
        if len(pairs) != len(item):
            raise ValueError("Chave duplicada.")
        return item

    try:
        doc = json.loads(raw, object_pairs_hook=unique)
        encoded(doc).encode("utf-8")
        return doc
    except (ValueError, RecursionError, TypeError, OverflowError):
        raise ValueError("Arquivo inválido. Selecione o JSON exportado nesta revisão.") from None


def document(db, run_id):
    doc = candidates.get(db, run_id=run_id)
    if not doc:
        raise StudyError("ausente", "Gere primeiro a revisão a partir do livro.", 404)
    return doc


def export(db, run_id, comparison=None):
    try:
        doc = document(db, run_id)
        if comparison:
            found = verdicts.get(db, comparison)
            if (found["kind"] != "parity" or found["run_id"] != run_id or
                    found["payload"]["candidate"] != doc["fingerprint"]):
                raise ValueError("Comparação não pertence à revisão selecionada.")
            doc = found
        return dict(data=encoded(doc), filename=("paridade-" if comparison else "pesquisa-") +
                    (comparison or doc["fingerprint"])[:16]+".json")
    except StudyError:
        raise
    except ValueError as error:
        raise StudyError("incompativel", str(error)) from error


def _short(row):
    item = row["payload"]
    return dict(id=row["id"], package=item["package"], robot=item["robot"], native_runs=item["native_runs"],
                issues=item["issues"], eligible=item["portfolio_eligible"], ticks=item["complete_real_ticks"],
                holdout=item["holdout"], passes=[dict(mode=mode, summary=item[mode]["summary"],
                first=(item[mode]["intent_differences"] or item[mode]["fills"] or
                       [r for r in item[mode]["positions"] if not r["identical"]] or [None])[0],
                fills=len(item[mode]["fills"]), intents=len(item[mode]["intent_differences"]),
                difference=item[mode]["net_difference"], passed=item[mode]["passed"]) for mode in ("backtest","replay")])


def overview(config, db, run_id):
    try:
        doc = candidates.get(db, run_id=run_id)
        if not doc:
            return dict(candidate=None)
        data = doc["candidate"]
        robots = [] if data["mapping_error"] else presets._catalog(config, db)
        matches, mapping_error = candidates.options(robots, doc)
        for match in matches:
            proof = execution.load_evidence(db, execution_hash=match.pop("execution"),
                                            package_hash=match["package"], limit=4)
            match["sessions"] = [dict(id=v["run_id"], mode=v["mode"], status=v["status"],
                                  trades=v["trades"], history=v.get("history_revision")==data["history"])
                                  for v in proof if v.get("package_hash")==match["package"]][:4]
        results = verdicts.latest(db, run_id=run_id, kind="parity", limit=5)
        short = {k:data[k] for k in ("candidate_id", "revision", "parent", "source", "history",
                                      "start", "end", "parity_policy")}
        extra = {}
        if (data["composition"] or {}).get("bar_policy", {}).get("gradient"):
            from ..laboratory import gradient_study
            extra["gradient_cohort"] = gradient_study.options(db, run_id)
        return dict(candidate=dict(short, mapping_error=mapping_error), fingerprint=doc["fingerprint"], **extra,
                    reimport=candidates.reimport_receipt(db, doc), matches=matches,
                    comparisons=[_short(r) for r in results if r["subject"] == data["subject"]
                                  and r["payload"]["candidate"] == doc["fingerprint"]])
    except ValueError as exc:
        raise StudyError("revisao_invalida", str(exc)) from exc


def _account(ctx, trial):
    account = ctx.gateway.status(fresh=True).get("account") or {}
    terms = trial.snapshot.spec.execution_profile
    evidence = trial.evidence["financial"]
    if (not terms.get("reference") or evidence["blockers"] or not evidence.get("currency") or
            evidence["currency"] != terms.get("currency")):
        raise ValueError("O Tester DEMO exige contrato conferido nos dois sentidos e moeda da simulação declarada.")
    if (account.get("trade_mode") != "DEMO" or not account.get("login") or
            not all(account.get(field) and account[field] == terms.get(field)
                    for field in ("currency", "server", "leverage"))):
        raise ValueError("O Tester exige instância DEMO conectada com o servidor, moeda e alavancagem da revisão.")
    return account["login"]


def execute(ctx, request, *, guard, progress, check):
    from mt5_extracao.robots import catalog
    db, config = ctx.db, ctx.config
    key = request["run_id"]
    action = request["action"]
    if action == "candidate":
        progress("Reproduzindo o ensaio e preparando a revisão de pesquisa…")
        return dict(fingerprint=candidates.create(db, key, check=guard.check)["fingerprint"])
    if action == "reimport":
        progress("Conferindo o JSON contra o registro, os sinais e as operações…")
        doc = read_document(request["document"])
        return dict(receipt=candidates.reimport(db, doc, run_id=key, check=guard.check)["id"])
    doc = document(db, key)
    robot = presets._robot(config, db, request["robot"])
    if (robot.kind != catalog.MQL5 or doc["fingerprint"] != request["fingerprint"] or
            not candidates.reimport_receipt(db, doc)):
        raise ValueError("Escolha o Expert reconhecido e reimporte a revisão exata antes da conferência nativa.")
    package = candidates.native(doc, robot)
    if package.package_hash != request["package"]:
        raise ValueError("O pacote mudou. Confira a fonte e os dados da revisão.")
    if action == "parity":
        progress("Conferindo os dois livros do Tester, sinais, custos e preenchimentos…")
        return _short(candidate_parity.audit(db, doc, robot, check=guard.check))
    if action == "save_qualified":
        from mt5_extracao.presets import manual
        progress("Revalidando as provas antes de adicionar ao catálogo Manual…")
        qualification = candidate_parity.qualification(db, doc, robot, check=guard.check)
        path = candidates.materialize(config, package)
        guard.check()
        record = manual.import_manual(db, robot, path)
        if record.package(robot, canonical_filename=True).package_hash != package.package_hash:
            raise ValueError("A revisão Manual preservada não reproduz integralmente o pacote.")
        return dict(id=record.identity.id, revision=record.identity.revision, label=record.label,
                    proof=qualification["id"], activation_authorized=False)
    if action != "tester_demo":
        raise ValueError("Ação inválida.")
    if guard.limits.max_jobs and guard.limits.max_jobs < 2:
        raise ValueError("Reserve orçamento para a reprodução Python e o passe nativo.")
    progress("Reproduzindo o ensaio antes da sessão exclusiva do Tester DEMO…")
    trial = candidates.verify(db, doc, run_id=key, check=guard.check)
    diagnostic = candidate_parity.exploratory(trial)
    owner = _account(ctx, trial)
    terms = {field:trial.snapshot.spec.execution_profile[field] for field in ("currency", "leverage")}

    def recheck():
        guard.check()
        if _account(ctx,trial) != owner:
            raise ValueError("Conta DEMO alterada durante a preparação do Tester. Revise a sessão.")
    if request["mode"] == "replay":
        previous = execution.load_evidence(db, execution_hash=package.execution_hash, package_hash=package.package_hash,
                                           limit=1)
        if (not previous or previous[0].get("package_hash") != package.package_hash or
                previous[0].get("status") != "reconciled_backtest"):
            raise ValueError("O replay requer um backtest nativo conciliado deste pacote imediatamente antes.")
    guard.check()
    manifest = candidates.materialize(config, package)
    progress("Executando uma sessão de pesquisa no Tester DEMO. Aguarde a liberação dos recursos…")
    native = execution.PresetExecution(db, config, robot, manifest, mode=request["mode"],
                                       actor="plus-research", owned_budget=guard, tester_terms=terms,
                                       recheck=recheck, reference_bars=trial.snapshot.bars)
    if native.package.package_hash != package.package_hash:
        raise ValueError("Pacote divergente depois da gravação. Preserve os arquivos.")
    native.run()
    check()
    if not native.evidence or native.status not in ("reconciled_backtest", "reconciled_replay"):
        raise ValueError(native.error or "Passe nativo sem conciliação. Consulte a evidência da sessão.")
    return dict(status=native.status, run_id=native.evidence["run_id"], diagnostic_only=diagnostic,
                activation_authorized=False)
