"""Executa a sonda, o controle S09 ou a carteira no Tester local."""
from datetime import datetime, timedelta
import json
from pathlib import Path
import shutil
import socket
from uuid import uuid4

from ..analytics.data_eligibility import tester_report
from ..laboratory import ultra_market, ultra_market_cycle, ultra_market_preset
from . import mt5_tools as mt5, safety_lib, ultra_hadouken, ultra_market_portfolio, ultra_runner


def _headers(config, expert, terminal):
    deps = {f"HADOUKEN/{name}": path for name, path in ultra_hadouken.headers(config).items()}
    lib = safety_lib.lib_dir(config)
    if lib is None:
        raise ValueError("Configure a biblioteca Safety fixada antes do controle S09.")
    contract = safety_lib.read_manifest(lib)
    name = "HDK_ExecutionResult.mqh"
    header = lib / "Include" / contract["include_dir"] / name
    if ultra_runner._sha(header) != contract["sha256"].get(name):
        raise ValueError("O contrato de resultado do Safety diverge do manifesto da biblioteca.")
    deps[name] = header
    for name, path in deps.items():
        ultra_runner._install(path, expert.parent / name, terminal)
    return {name: ultra_runner._sha(path) for name, path in deps.items()}


PORTFOLIO_TIMEOUT = 6 * 3600


def _join_daily(paths):
    """O agente do Tester troca de arquivo à meia-noite: os arquivos diários da mesma pasta formam um só journal.
    Sem juntar, um passe que atravessa a meia-noite parecia ter dois journals divergentes."""
    by_folder = {}
    for path in sorted(paths):
        by_folder.setdefault(path.parent, []).append(path)
    joined = []
    for parent, files in by_folder.items():
        if len(files) == 1:
            joined.extend(files)
            continue
        target = parent / "journal-completo.log"
        with target.open("x", encoding="utf-8") as output:
            for path in files:
                output.write(mt5.read_log_text(path))
                output.write("\n")
        joined.append(target)
    return joined


def run(config, snapshot, output, *, mode="ticks", timeout=300, strategies=None, pattern=None, preset=None,
        successor=None, switch_at=None, restore_at=None, policy_inbox=False, progress=None,
        ultra7=None, filter_hours=False, control=None):
    # Um passe de carteira cobre a janela inteira da matriz (meses de ticks); os demais modos seguem curtos.
    limit = PORTFOLIO_TIMEOUT if mode == "portfolio" else 1800
    if mode not in ("ticks", "s09_cycle", "portfolio") or type(timeout) is not int or not 10 <= timeout <= limit:
        raise ValueError(f"Use ticks, s09_cycle ou portfolio no Tester e um prazo de 10 a {limit} segundos.")
    state = ultra_market.verify(snapshot)
    dates = [datetime.fromisoformat(state["time"][k]) for k in ("start_inclusive", "end_exclusive")]
    portfolio = mode == "portfolio"
    if type(filter_hours) is not bool or (ultra7 is not None and not portfolio) or (filter_hours and ultra7 is None):
        raise ValueError("O filtro horário pareado exige o plano Ultra 7 no modo portfolio.")
    if control is not None and not filter_hours:
        raise ValueError("O binário de controle pertence ao passe com filtro do Ultra 7.")
    if not portfolio and any(arg is not None for arg in (strategies, pattern, preset, successor, switch_at, restore_at)):
        raise ValueError("Seleção, hipótese, preset e troca de versão exigem o modo portfolio.")
    if policy_inbox and not portfolio:
        raise ValueError("A entrega posterior exige o modo portfolio.")
    data = mt5.data_dir(config).resolve()
    if data != mt5.install_dir(config).resolve():
        raise ValueError("Use um perfil portátil autorizado do MT5 para a reprodução da fita.")
    attempt = uuid4().hex
    folder = Path(output).resolve() / attempt
    folder.mkdir(parents=True, mode=0o700)
    target = folder / "receipt.json"
    receipt = dict(attempt=attempt, mode=mode, manifest_hash=state["manifest_hash"], receipt_path=str(target))

    def save(status, **details):
        receipt.update(details, status=status)
        stage = target.with_suffix(".tmp")
        stage.write_text(json.dumps(receipt, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
        stage.replace(target)
        if progress is not None:
            progress(status, target)
        return receipt.copy()

    save("preparing")
    cycle = mode == "s09_cycle"
    name = {"ticks": "UltraMarketProbe", "s09_cycle": "UltraMarketCycle", "portfolio": "UltraMarketPortfolio"}[mode]
    source = folder / f"{name}.mq5"
    export = ultra_market_cycle.export if cycle else ultra_market.export_probe
    try:
        rotation = {} if successor is None and switch_at is None and restore_at is None else dict(
            successor=successor, switch_at=switch_at, restore_at=restore_at)
        if policy_inbox:
            rotation["policy_inbox"] = True
        if ultra7 is not None:
            rotation.update(ultra7=ultra7, filter_hours=filter_hours)
        bundle = (ultra_market_portfolio.export(config, snapshot, source, attempt=attempt, strategies=strategies,
                                                pattern=pattern, preset=preset, manifest=state, **rotation) if portfolio
                  else export(snapshot, source, attempt=attempt))
        if portfolio:
            ultra_market_preset.write(folder / "preset-frozen.json", bundle["preset"])
            if "rotation" in bundle:
                ultra_market_preset.write(folder / "successor-frozen.json", bundle["rotation"]["successor"])
        key = "UltraMarket_" + attempt[:16]
        expert = data / "MQL5" / "Experts" / "MT5XUltra" / key / source.name
        save("exported", last_completed="exported", **bundle)
        startup = ultra_runner._demo_startup()
        with mt5.tester_lease():
            if mt5.terminal_running(config):
                return save("terminal_busy")
            ultra_runner._install(source, expert, data)
            if cycle:
                save("compiling", headers=_headers(config, expert, data))
            if portfolio:
                for relative in bundle["source_files"]:
                    ultra_runner._install(folder / relative, expert.parent / relative, data)
                save("compiling")
            binary = folder / f"{name}.ex5"
            if control is None:
                result = mt5.compile_source(expert, mt5.find_metaeditor(config), mt5.wine_prefix(config), timeout=timeout)
                if result.log_path and Path(result.log_path).is_file():
                    shutil.copyfile(result.log_path, folder / "compile.log")
                if not result.ok or result.warnings:
                    return save("compile_failed", reason=result.summary)
                installed = Path(result.compiled)
                shutil.copyfile(installed, binary)
            else:
                baseline = Path(control["receipt_path"]).parent / binary.name
                fields = ("manifest_hash", "preset_sha256", "source_sha256", "source_closure_sha256")
                if (any(bundle[field] != control.get(field) for field in fields)
                        or ultra_runner._sha(baseline) != control["binary_sha256"]):
                    return save("binary_diverged", reason="O binário ou as fontes divergem do passe sem filtro.")
                installed = ultra_runner._install(baseline, expert.with_suffix(".ex5"), data)
                shutil.copyfile(installed, binary)
            binary_sha = ultra_runner._sha(binary)
            parameters, port = "", None
            if portfolio:
                inputs = {"UltraBinarySha": binary_sha}
                if ultra7 is not None:
                    inputs.update(Ultra7FilterHours=str(filter_hours).lower(), UltraBinding=bundle["binding"])
                parameters = mt5.write_tester_set(data, key, inputs)
                shutil.copyfile(data / "MQL5" / "Profiles" / "Tester" / parameters, folder / "portfolio.set")
                with socket.socket() as listener:
                    listener.bind(("127.0.0.1", 0))
                    port = listener.getsockname()[1]
            ini = mt5.tester_ini(mt5.expert_name(installed, data), bundle["symbol"], "M1",
                dates[0], dates[1] + timedelta(days=1), bundle.get("ultra7", {}).get("deposit_cents", 100000) / 100,
                key, model="4", visual=False,
                currency=state["account"]["currency"], parameters=parameters, port=port)
            leverage = state["account"]["leverage"]
            if type(leverage) is not int or leverage < 1:
                return save("account_contract_missing", reason="Alavancagem da conta indisponível.")
            ini += f"ExecutionMode=0\r\nLeverage=1:{leverage}\r\n"
            (folder / "tester.ini").write_bytes(ini.encode("utf-16"))
            save("compiled", last_completed="compiled", binary_sha256=binary_sha, tester_ini="tester.ini", tester_port=port)
            before = ultra_runner._offsets(data, "Tester")
            error = None
            expired = False
            try:
                save("testing")
                html = mt5.run_tester(config, data, startup + ini, key, timeout=timeout)
                shutil.copyfile(html, folder / "report.htm")
                report_text = mt5.read_log_text(folder / "report.htm")
                save("report_saved", last_completed="report_saved",
                     report_sha256=ultra_runner._sha(folder / "report.htm"),
                     tester_data_quality=tester_report(report_text, "4"))
            except RuntimeError as exc:
                error = str(exc)
                expired = isinstance(exc, mt5.TesterTimeout)
            finally:
                logs = ultra_runner._collect(data, "Tester", before, folder / "logs")
            agent_logs = _join_daily([p for p in logs if any(part.casefold().startswith("agent-")
                                     for part in p.relative_to(folder / "logs").parts[:-1])])
            marker = (ultra_market_portfolio.MARKER if portfolio else
                      ultra_market_cycle.MARKER if cycle else ultra_market.PROBE_MARKER)
            journal, _ = ultra_runner._marked(agent_logs, marker)
            if expired and portfolio:
                saved = (dict(journal=journal.relative_to(folder).as_posix(), journal_sha256=ultra_runner._sha(journal))
                         if journal else {})
                return save("tester_timeout", reason=f"A espera de {timeout} s terminou. Acompanhe o passe pelo recibo.", **saved)
            if journal is None:
                return save("journal_missing", reason=error or "Sem os marcadores do agente local.")
            save("journal_saved", last_completed="journal_saved", journal=journal.relative_to(folder).as_posix(),
                 journal_sha256=ultra_runner._sha(journal))
            raw = mt5.read_log_text(journal)
            if cycle:
                if error:
                    return save("report_missing", reason=error)
                data_result = ultra_market_cycle.compare(snapshot, binding=bundle["binding"], agent_journal=raw,
                                                         tester_html=report_text)
            else:
                common = mt5.common_files_dir(config)
                if common is None:
                    return save("tape_missing")
                tape = folder / "ticks-on-tick.bin"
                if portfolio and not (common / bundle["tape"]).is_file():
                    return save("tape_missing", reason=error or "O Expert não abriu a fita no agente local.")
                shutil.copyfile(common / bundle["tape"], tape)
                data_result = ultra_market.compare_probe(snapshot, tape, binding=bundle["binding"], agent_journal=raw)
                if portfolio:
                    if error:
                        return save("report_missing", reason=error, tick_comparison=data_result)
                    from ..laboratory import ultra_market_portfolio_audit
                    from ..laboratory.ultra_cycle_report import write_market_report
                    data_result = ultra_market_portfolio_audit.compare(dict(bundle, binary_sha256=binary_sha),
                                                                      data_result, raw, report_text, common, folder,
                                                                      snapshot=Path(snapshot), manifest=state)
                    checked = save(data_result["status"], comparison=data_result, report_error=error)
                    write_market_report(checked, folder / "carteira.html")
                    return save(data_result["status"], portfolio_report="carteira.html", last_completed="report_compared")
            return save(data_result["status"], comparison=data_result, report_error=error)
    except (OSError, ValueError, RuntimeError) as exc:
        return save("failed", reason=str(exc))


def settle_saved(config, snapshot, receipt_path):
    """Refaz a conciliação de um passe de carteira cujo Tester terminou e gravou relatório e logs, mas cuja
    conciliação falhou depois (ex.: journal dividido à meia-noite antes de _join_daily). Não roda o Tester: lê o
    relatório e os logs guardados no passe e a fita gravada pelo Expert. O recibo original fica intacto; o
    resultado vai para `reconciled/` ao lado dele."""
    from ..laboratory import ultra_market_portfolio_audit
    from ..laboratory.ultra_cycle_report import write_market_report

    source = Path(receipt_path).resolve(strict=True)
    folder = source.parent
    receipt = json.loads(source.read_text(encoding="utf-8"))
    if (receipt.get("mode") != "portfolio" or receipt.get("last_completed") != "report_saved"
            or receipt.get("status") in ("portfolio_matches",) or not (folder / "report.htm").is_file()):
        raise ValueError("A conciliação refeita exige um passe de carteira com relatório salvo e conciliação pendente.")
    if ultra_runner._sha(folder / "report.htm") != receipt.get("report_sha256"):
        raise ValueError("O relatório do Tester mudou depois do recibo.")
    state = ultra_market.verify(snapshot)
    if state["manifest_hash"] != receipt["manifest_hash"]:
        raise ValueError("A fita diverge do passe original.")
    common = mt5.common_files_dir(config)
    if common is None or not (common / receipt["tape"]).is_file():
        raise ValueError("A fita gravada pelo Expert não está mais na pasta comum do MT5.")
    target = folder / "reconciled"
    target.mkdir(exist_ok=False)
    logs = [p for p in sorted((folder / "logs").rglob("*.log")) if p.name != "journal-completo.log"]
    agent = [p for p in logs if any(part.casefold().startswith("agent-") for part in p.relative_to(folder / "logs").parts[:-1])]
    joined = []
    for path in _join_daily(agent):
        if path.name == "journal-completo.log":   # o arquivo juntado vai para reconciled/, não para os logs originais
            moved = target / "journal-completo.log"
            path.replace(moved)
            path = moved
        joined.append(path)
    journal, _ = ultra_runner._marked(joined, ultra_market_portfolio.MARKER)
    if journal is None:
        raise ValueError("Sem os marcadores do agente local nos logs guardados.")
    raw = mt5.read_log_text(journal)
    report_text = mt5.read_log_text(folder / "report.htm")
    tape = target / "ticks-on-tick.bin"
    shutil.copyfile(common / receipt["tape"], tape)
    shutil.copyfile(folder / "report.htm", target / "report.htm")
    ticks = ultra_market.compare_probe(snapshot, tape, binding=receipt["binding"], agent_journal=raw)
    result = ultra_market_portfolio_audit.compare(receipt, ticks, raw, report_text, common, target,
                                                  snapshot=Path(snapshot), manifest=state)
    checked = dict(receipt, receipt_path=str(target / "receipt.json"), comparison=result, status=result["status"],
                   last_completed="report_compared", original_receipt=str(source),
                   original_receipt_sha256=ultra_runner._sha(source), report_sha256=ultra_runner._sha(target / "report.htm"),
                   journal=str(journal), journal_sha256=ultra_runner._sha(journal), portfolio_report="carteira.html")
    checked.pop("reason", None)
    write_market_report(checked, target / "carteira.html")
    (target / "receipt.json").write_text(json.dumps(checked, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                                         encoding="utf-8")
    return checked
