"""Sessões portáteis próprias dos cards. O terminal do usuário e a ponte continuam abertos.

Sem envio de ordens Python ou encerramento global. O EA MQL5 continua responsável por
ordens e Safety; a instrumentação só publica posições do próprio magic/símbolo.
"""
import configparser
from contextlib import ExitStack
import hashlib
import json
import logging
import os
import shutil
from functools import partial
import subprocess
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path

from mt5_extracao.bootstrap import display, paths
from . import backtest, battery, budget, catalog, contract, controls, live, mql, mt5_tools

log = logging.getLogger(__name__)


def _copy_market_data(copy):
    """Cópia do histórico do terminal principal para o perfil privado.

    No Windows o terminal aberto bloqueia os arquivos de histórico/ticks em uso; a cópia falha com
    erro de permissão. Nada é forçado: a sessão para com a ação correta para o usuário."""
    try:
        copy()
    except (shutil.Error, PermissionError) as error:
        raise RuntimeError("O MetaTrader 5 principal está aberto e bloqueia o histórico que a sessão copia. "
                           "Feche o terminal (ou repita com --close-terminal) e rode de novo.") from error


class Cancelled(RuntimeError):
    pass


def chart_visible(robot, mode, requested=None):
    """Replay sempre visual; PLAY automático discreto e painel manual visível."""
    if requested is not None and type(requested) is not bool:
        raise ValueError("A opção de exibir o gráfico deve ser booleana.")
    if mode != "play":
        return mode == "replay"
    if requested is not None:
        return requested
    from . import manual_panel
    return manual_panel.recognized(robot)


def native_interrupted(directory):
    """Cancelamento explícito no Tester, sem confundir stop de uma posição com parada do teste."""
    import re
    pattern = re.compile(r"(?:testing|test|downloading)[^\r\n]{0,150}(?:canceled|cancelled|stopped by user|terminated by user)", re.I)
    tester = Path(directory) / "Tester"
    logs = list((tester / "logs").glob("*.log"))
    logs.extend(tester.glob("Agent-*/logs/*.log"))  # STOP visual é registrado pelo agente local no build 6272
    for path in logs:
        try:
            with path.open("rb") as handle:
                handle.seek(max(0, path.stat().st_size - 65536))
                tail = handle.read()
            # Logs diários UTF-16, cauda sem BOM; UTF-8 também ocorre em alguns builds.
            content = tail.decode("utf-16-le", errors="replace") if b"\x00" in tail[:100] else tail.decode("utf-8", errors="replace")
            if pattern.search(content):
                return True
        except OSError:
            continue
    return False


def owned_processes(config, names=(paths.MT5_TERMINAL_EXE,), *, strict=False, launchers=False):
    """Mesmo prefixo Wine não significa mesma instalação. Exigir também o executável exato."""
    expected_paths = [mt5_tools.install_dir(config) / name for name in names]
    prefix = mt5_tools.wine_prefix(config)
    expected_paths = {mt5_tools._windows_path(p, prefix).replace("\\", "/").rstrip("/").lower() for p in expected_paths}
    found = []
    import psutil
    expected_names = {name.lower() for name in names}
    launch_path = mt5_tools._windows_path(mt5_tools.install_dir(config) / "launch.bat", prefix).replace("\\", "/").lower()
    desktop_arg = "/desktop=mt5x_" + mt5_tools.install_dir(config).name.lower() + ","
    if launchers:
        expected_names.update(("cmd.exe", "wine", "wine64", "explorer.exe", "explorer"))
    for process in psutil.process_iter():
        candidate = False
        try:
            arguments = None
            if paths.is_windows():
                executable = process.exe()
            else:
                arguments = process.cmdline()
                if not arguments:
                    # Linux deixa cmdline vazio após sair. Só dispensar com evidência
                    # de término; um processo vivo/ilegível continua bloqueando strict.
                    if process.status() == psutil.STATUS_ZOMBIE or not process.is_running():
                        continue
                    raise IndexError("linha de comando vazia em processo ativo")
                executable = arguments[0]
            candidate = str(executable).replace("\\", "/").rstrip("/").lower() in expected_paths
            if not candidate and launchers:
                candidate = any(str(arg).strip('"').replace("\\", "/").lower() == launch_path
                                for arg in (process.cmdline() if arguments is None else arguments))
                if not candidate and not paths.is_windows():
                    candidate = any(str(arg).strip('"').lower().startswith(desktop_arg)
                                    for arg in arguments)
            if not candidate:
                continue
            if not paths.is_windows():
                theirs = process.environ().get("WINEPREFIX") or str(Path.home() / ".wine")
                if Path(theirs).expanduser().resolve() != prefix.resolve():
                    continue
            found.append(process)
        except psutil.NoSuchProcess:
            continue
        except (OSError, IndexError, psutil.Error) as error:
            if strict:
                if not candidate:
                    try:
                        candidate = process.name().lower() in expected_names
                    except psutil.NoSuchProcess:
                        continue
                    except (OSError, psutil.Error):
                        candidate = True
                if candidate:
                    raise RuntimeError(f"Não foi possível conferir um processo nativo (PID {getattr(process, 'pid', 'desconhecido')}); mantenha a sessão, aguarde o encerramento ou confira as permissões antes de liberar seus arquivos.") from error
    return found


def _copy_file(source, target, *, check=None):
    source, target = Path(source), Path(target)
    if not source.is_file():
        return
    if check is not None:
        check(path=target, reserve_bytes=source.stat().st_size)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)
    target.chmod(0o600)


def _private_config(config, directory):
    child = configparser.ConfigParser(interpolation=None)
    child.read_dict({s: dict(config[s]) for s in config.sections()})
    if not child.has_section("MT5"):
        child.add_section("MT5")
    child["MT5"]["path"] = str(directory / "terminal64.exe")
    # A configuração da cópia nunca aponta o compilador para a instância operacional.
    if child.has_option("ROBOTS", "metaeditor_path"):
        child["ROBOTS"]["metaeditor_path"] = ""
    return child


def visual_tester_ini(config):
    """metatester.ini do visualizador. `ROBOTS.replay_visual_speed` (1 lento … 100 sem espera) só muda a
    reprodução na tela, nunca ticks, ordens ou resultado; vazio mantém o padrão nativo."""
    speed = (config.get("ROBOTS", "replay_visual_speed", fallback="").strip()
             if isinstance(config, configparser.ConfigParser) else "")
    if speed and not (speed.isdigit() and 1 <= int(speed) <= 100):
        raise ValueError("replay_visual_speed deve ser inteiro de 1 a 100 ou vazio.")
    return ("[Visualization]\r\nchartmode=1\r\n" + (f"speed={int(speed)}\r\n" if speed else "") +
            (Path(__file__).parent / "templates" / "visual_tester.ini.tmpl").read_text(encoding="utf-8"))


def prepare(config, robot, directory, symbol, *, require_source=True, check=None, _child=None):
    """Cópias privadas, sem links graváveis, senhas em INI ou argumentos de login."""
    if require_source and not robot.has_source:
        raise ValueError("Estes comandos precisam do fonte para conferir segurança e acompanhar o Expert.")
    _copy_terminal(config, directory, symbol, check)
    return _install_robot(config, robot, Path(directory), check, _child)


def private_terminal(config, directory, symbol, *, check=None):
    """Cópia privada do terminal (binários, conta DEMO salva, histórico do ativo e includes) sem Expert do
    catálogo, para passes que instalam o próprio Expert. Devolve a configuração que aponta para a cópia."""
    directory = Path(directory)
    _copy_terminal(config, directory, symbol, check)
    includes = mt5_tools.data_dir(config) / "MQL5" / "Include"
    if includes.is_dir():
        shutil.copytree(includes, directory / "MQL5" / "Include", dirs_exist_ok=True,
                        copy_function=partial(_copy_file, check=check))
    return _private_config(config, directory)


def _copy_terminal(config, directory, symbol, check=None):
    from pathlib import PurePosixPath, PureWindowsPath
    symbol = str(symbol)
    components = (PurePosixPath(symbol), PureWindowsPath(symbol))
    if (not symbol or any(char in symbol for char in "\r\n\0") or
            any(part.is_absolute() or part.drive or ".." in part.parts for part in components)):
        raise ValueError("Símbolo inválido para preparar o perfil privado; escolha um ativo do catálogo.")
    directory = Path(directory)
    if check is not None:
        check(path=directory, reserve_bytes=1024)
    copy_file = partial(_copy_file, check=check)
    directory.mkdir(parents=True, exist_ok=False, mode=0o700)
    (directory / "relatorio.json").write_text(json.dumps({"artifact_owner": "mt5x-session", "artifact_version": 1,
        "session": directory.name, "state": "preparing"}, ensure_ascii=False), encoding="utf-8")
    source = mt5_tools.install_dir(config)
    data = mt5_tools.data_dir(config)
    for name in ("terminal64.exe", "metatester64.exe", "MetaEditor64.exe", "metaeditor64.exe"):
        copy_file(source / name, directory / name)
    for file in source.glob("*.dll"):
        copy_file(file, directory / file.name)
    # Cache nativo cifrado; nunca convertido em credenciais de texto.
    for folder in ("config", "Config"):
        for file in (data / folder).glob("*"):
            if file.is_file() and file.suffix.lower() in (".dat", ".srv"):
                copy_file(file, directory / folder / file.name)
        common_ini = data / folder / "common.ini"
        if common_ini.is_file():
            # Somente identidade do último login, nunca copiar opções de Expert ou senhas.
            native = configparser.ConfigParser(interpolation=None, strict=False)
            native.read_string(mql.read_text(common_ini))
            text = "[Common]\r\n" + "".join(f"{key}={native.get('Common', key)}\r\n"
                                              for key in ("Login", "Server") if native.has_option("Common", key))
            destination = directory / folder / "common.ini"
            destination.parent.mkdir(parents=True, exist_ok=True)
            if check is not None:
                check(path=destination, reserve_bytes=len(text.encode("utf-16")))
            destination.write_bytes(text.encode("utf-16"))
            destination.chmod(0o600)
    bases = next((p for p in data.iterdir() if p.is_dir() and p.name.lower() == "bases"), data / "Bases")
    for server in bases.glob("*"):
        if not server.is_dir():
            continue
        for folder in ("history", "ticks"):
            actual = next((p for p in server.iterdir() if p.is_dir() and p.name.lower() == folder), server / folder)
            selected = actual / symbol
            if selected.is_dir():
                _copy_market_data(lambda: shutil.copytree(
                    selected, directory / bases.name / server.name / actual.name / symbol, copy_function=copy_file))
        for file in server.glob("*"):
            if file.is_file():
                _copy_market_data(lambda file=file: copy_file(file, directory / bases.name / server.name / file.name))


def _install_robot(config, robot, directory, check, _child):
    copy_file = partial(_copy_file, check=check)
    data = mt5_tools.data_dir(config)
    target = mt5_tools.install_plan(robot, directory)
    for item in target:
        if not item.target.resolve().is_relative_to(directory.resolve()):
            raise ValueError("O plano de instalação alcança arquivos fora do perfil privado; revise o catálogo.")
        copy_file(item.source, item.target)
    # Includes do compilador são somente cópias, inclusive a biblioteca padrão.
    includes = data / "MQL5" / "Include"
    if includes.is_dir():
        shutil.copytree(includes, directory / "MQL5" / "Include", dirs_exist_ok=True,
                        copy_function=copy_file)
    child = _child if _child is not None else _private_config(config, directory)
    from . import safety_lib
    if check is not None:
        check(path=directory)
    safety_lib.ensure(child, robot, directory)
    # O catálogo resolve includes locais antes da biblioteca instalada. A cópia
    # avaliada precisa conservar exatamente esses bytes, inclusive WIP do dono.
    for item in target:
        if not item.target.resolve().is_relative_to(directory.resolve()):
            raise ValueError("O plano de instalação alcança arquivos fora do perfil privado; revise o catálogo.")
        copy_file(item.source, item.target)
    # Formato observado no visualizador nativo: panes secundários recolhidos,
    # barra de reprodução preservada. A pessoa pode reabri-los pelo menu View.
    visual = directory / "Tester" / "config" / "metatester.ini"
    visual.parent.mkdir(parents=True, exist_ok=True)
    # IsVisible isolado é ignorado pelo build nativo: preservar também o
    # grafo de docking, sem preferências, identidades ou caminhos do host.
    text = visual_tester_ini(config)
    if check is not None:
        check(path=visual, reserve_bytes=len(text.encode("utf-16")))
    visual.write_bytes(text.encode("utf-16"))
    return child


def telemetry_source(robot, filename, account=None, trades_filename=None, lease_filename=None, common_namespace=None,
                     input_receipt=None, chart_control=None, runtime_binding=None, session_control=None,
                     control_queue_once=False, entry_calendar=None):
    """Preserva timers da estratégia; em conta, cria heartbeat próprio quando ela não usa timer.

    `session_control` (id da sessão) acrescenta o canal de pausa/liquidação por arquivo de `session_control`.
    """
    import re
    sources = {Path(p): mql.read_text(Path(p)) for p in dict.fromkeys([robot.path] + robot.files)
               if Path(p).suffix.lower() in (".mq5", ".mqh")}
    source_graph = "\n".join(sources.values())
    magic = battery.magic_number(robot, controls.effective_values(robot))
    magic_input = contract.input_name(robot, "magic")
    if not magic_input:
        magic_input = next((i.name for i in robot.inputs if "magic" in i.name.lower()), "")
    magic_expr = magic_input or (magic if str(magic).isdigit() else "0")
    events = []
    for name, args, call in (("OnTick", "", ""), ("OnTimer", "", ""),
                              ("OnTrade", "", ""), ("OnBookEvent", "const string &symbol", "symbol"),
                              ("OnTradeTransaction", "const MqlTradeTransaction &trans,const MqlTradeRequest &request,const MqlTradeResult &result",
                               "trans,request,result"),
                              ("OnChartEvent", "const int id,const long &lparam,const double &dparam,const string &sparam",
                               "id,lparam,dparam,sparam")):
        if re.search(r"\bvoid\s+" + name + r"\s*\(", source_graph):
            events.append((name, args, call))
    init = re.search(r"\b(int|void)\s+OnInit\s*\(", source_graph)
    if not events or not init:
        raise ValueError("Não foi possível instrumentar os eventos deste Expert; seu código original foi preservado.")
    definitions = "#define OnInit MT5X_OnInit\n" + "\n".join(f"#define {name} MT5X_{name}" for name, _, _ in events)
    undefs = "#undef OnInit\n" + "\n".join(f"#undef {name}" for name, _, _ in events)
    tester = bool(re.search(r"\bdouble\s+OnTester\s*\(", source_graph))
    deinit = bool(re.search(r"\bvoid\s+OnDeinit\s*\(", source_graph))
    own_timer = (bool(account) or chart_control is not None) and not re.search(r"\bEventSet(?:Millisecond)?Timer\s*\(", source_graph) and not any(name == "OnTimer" for name, _, _ in events)
    if deinit:
        definitions += "\n#define OnDeinit MT5X_OnDeinit"
        undefs += "\n#undef OnDeinit"
    if trades_filename and tester:
        definitions += "\n#define OnTester MT5X_OnTester"
        undefs += "\n#undef OnTester"
    common_code = ""
    if common_namespace:
        # Todas as trocas Common do código testado ficam numa pasta desta
        # passagem. O observador abaixo escreve só seus nomes UUID próprios.
        namespace = common_namespace.replace("\\", "\\\\")
        common_code = f'''string MT5X_CommonPath(const string name) {{
  if(StringFind(name,"..")>=0 || StringFind(name,":")>=0) return "{namespace}invalid_path";
  return "{namespace}"+name;
}}
int MT5X_CommonOpen(const string name,const int flags,const short delimiter=9,const uint codepage=CP_ACP) {{
  return FileOpen((flags&FILE_COMMON)!=0 ? MT5X_CommonPath(name) : name,flags,delimiter,codepage);
}}
bool MT5X_CommonExists(const string name,const int flags=0) {{
  return FileIsExist((flags&FILE_COMMON)!=0 ? MT5X_CommonPath(name) : name,flags);
}}
bool MT5X_CommonDelete(const string name,const int flags=0) {{
  return FileDelete((flags&FILE_COMMON)!=0 ? MT5X_CommonPath(name) : name,flags);
}}
bool MT5X_CommonCopy(const string src,const int common,const string dst,const int flags) {{
  return FileCopy((common&FILE_COMMON)!=0 ? MT5X_CommonPath(src) : src,common,
                  (flags&FILE_COMMON)!=0 ? MT5X_CommonPath(dst) : dst,flags);
}}
bool MT5X_CommonMove(const string src,const int common,const string dst,const int flags) {{
  return FileMove((common&FILE_COMMON)!=0 ? MT5X_CommonPath(src) : src,common,
                  (flags&FILE_COMMON)!=0 ? MT5X_CommonPath(dst) : dst,flags);
}}
bool MT5X_CommonFolderCreate(const string name,const int flags=0) {{ return FolderCreate((flags&FILE_COMMON)!=0 ? MT5X_CommonPath(name) : name,flags); }}
bool MT5X_CommonFolderDelete(const string name,const int flags=0) {{ return FolderDelete((flags&FILE_COMMON)!=0 ? MT5X_CommonPath(name) : name,flags); }}
bool MT5X_CommonFolderClean(const string name,const int flags=0) {{ return FolderClean((flags&FILE_COMMON)!=0 ? MT5X_CommonPath(name) : name,flags); }}
long MT5X_CommonProperty(const int handle,const ENUM_FILE_PROPERTY_INTEGER prop) {{ return FileGetInteger(handle,prop); }}
long MT5X_CommonProperty(const string name,const ENUM_FILE_PROPERTY_INTEGER prop,const bool common=false) {{
  return FileGetInteger(common ? MT5X_CommonPath(name) : name,prop,common);
}}
long MT5X_CommonFind(const string filter,string &name,const int flags=0) {{
  return FileFindFirst((flags&FILE_COMMON)!=0 ? MT5X_CommonPath(filter) : filter,name,flags);
}}
'''
        file_functions = {"FileOpen": "Open", "FileIsExist": "Exists", "FileDelete": "Delete", "FileCopy": "Copy",
                          "FileMove": "Move", "FolderCreate": "FolderCreate", "FolderDelete": "FolderDelete",
                          "FolderClean": "FolderClean", "FileGetInteger": "Property", "FileFindFirst": "Find"}
        definitions += "\n" + "\n".join(f"#define {name} MT5X_Common{suffix}" for name, suffix in file_functions.items())
        undefs += "\n" + "\n".join(f"#undef {name}" for name in file_functions)
    guard = "MQLInfoInteger(MQL_TESTER)"  # wrapper histórico nunca inicializa como Expert de conta
    lease_code = ""
    if account:
        # No código só há identidade não secreta; a conta e o tipo são conferidos a cada evento.
        server = str(account["server"]).replace("\\", "\\\\").replace('"', '\\"')
        mode = "ACCOUNT_TRADE_MODE_DEMO" if account["demo"] else "ACCOUNT_TRADE_MODE_REAL"
        guard = f'!MQLInfoInteger(MQL_TESTER) && AccountInfoInteger(ACCOUNT_LOGIN)=={int(account["login"])} && AccountInfoString(ACCOUNT_SERVER)=="{server}" && AccountInfoInteger(ACCOUNT_TRADE_MODE)=={mode}'
        if lease_filename:
            guard += " && MT5X_Lease()"
            lease_code = f'''bool MT5X_Lease() {{
  int f=FileOpen("{lease_filename}",FILE_READ|FILE_TXT|FILE_ANSI|FILE_COMMON|FILE_SHARE_READ|FILE_SHARE_WRITE);
  if(f==INVALID_HANDLE) return false;
  long stamp=StringToInteger(FileReadString(f)); FileClose(f);
  long age=(long)TimeGMT()-stamp;
  return stamp>0 && age>=-2 && age<=15;
}}
'''
    poll = "MT5X_CtlPoll(); " if session_control else ""
    wrappers = "\n".join(f"void {name}({args}) {{ if(!({guard})) {{ ExpertRemove(); return; }} "
                           f"{poll}MT5X_{name}({call}); MT5X_Publish(); }}" for name, args, call in events)
    if session_control or entry_calendar is not None:
        from . import session_control as control
        common_code += control.prelude(entry_calendar)
        control_code = control.source(session_control, magic_expr, tester_queue=control_queue_once) if session_control else ""
        undefs += "\n#undef OrderSend\n#undef OrderSendAsync\n#undef OrderCheck"
    else:
        control_code = ""
    receipt_source = ""
    if input_receipt is not None:
        from . import native_inputs
        if account is not None and not account.get("demo"):
            raise ValueError("Conferência de inputs exige Tester DEMO ou conta DEMO.")
        receipt_source = native_inputs.source(robot, **input_receipt, tester=account is None)
        guard += " && AccountInfoInteger(ACCOUNT_TRADE_MODE)==ACCOUNT_TRADE_MODE_DEMO"
    if runtime_binding is not None:
        from . import native_inputs
        if (account is not None or input_receipt is None or not isinstance(runtime_binding,dict)
                or set(runtime_binding) != {"session_id", "source_hash"}
                or runtime_binding["session_id"] != input_receipt["session_id"]
                or not re.fullmatch(r"[0-9a-f]{32}", runtime_binding["session_id"])
                or not re.fullmatch(r"[0-9a-f]{64}", runtime_binding["source_hash"])
                or common_namespace != "mt5x_sessions\\" + runtime_binding["session_id"] + "\\"):
            raise ValueError("Vínculo exige o wrapper/namespace da sessão Tester e recibo público completo.")
        definitions += ('\n#define MT5X_RUNTIME_BINDING 1\n'
                        f'#define MT5X_SESSION_ID "{runtime_binding["session_id"]}"\n'
                        f'#define MT5X_SOURCE_CLOSURE_HASH "{runtime_binding["source_hash"]}"\n'
                        'string MT5X_RuntimeInputs();')
        receipt_source += native_inputs.binding_source(robot, input_receipt["fields"])
    timer_start = "EventSetTimer(1);" if own_timer else ""
    init_call = "int result=MT5X_OnInit();" if init.group(1) == "int" else "MT5X_OnInit(); int result=INIT_SUCCEEDED;"
    if input_receipt is not None:
        init_call += " if(result==INIT_SUCCEEDED && !MT5X_RecordInputs()) return INIT_FAILED;"
    init_call += f" if(result==INIT_SUCCEEDED) {{ {timer_start} MT5X_Chart(); MT5X_Publish(); }} return result;"
    wrappers += f"\nint OnInit() {{ if(!({guard})) return INIT_FAILED; {'MT5X_CtlInit(); ' if session_control else ''}{init_call} }}"
    if own_timer:
        wrappers += f"\nvoid OnTimer() {{ if(!({guard})) {{ ExpertRemove(); return; }} {poll}MT5X_Publish(); }}"
    if deinit or own_timer:
        wrappers += f"\nvoid OnDeinit(const int reason) {{ " + ("EventKillTimer(); " if own_timer else "") + (f"if({guard}) MT5X_OnDeinit(reason); " if deinit else "") + "}"
    observer = operation_hook = ""
    if trades_filename:
        templates = Path(__file__).parent / "templates"
        operation_hook, complete = _trailing_observer(sources)
        definitions += ("\n#define MT5X_OPERATION_OBSERVER 1"
                        "\nvoid MT5X_RecordTrailing(const ulong ticket,const string method);"
                        "\nvoid MT5X_RecordLinearGradientFill(const ulong deal);"
                        "\nbool MT5X_IsGradientDeal(const ulong deal);")
        if complete and not re.search(r"^\s*#define\s+MT5X_OPERATION_TRAILING_COMPLETE\b", source_graph, re.M):
            definitions += "\n#define MT5X_OPERATION_TRAILING_COMPLETE 1"
        observer = ((templates / "session_operations.mqh.tmpl").read_text(encoding="utf-8").replace("$magic", magic_expr)
                    + "\n" + (templates / "session_export.mqh.tmpl").read_text(encoding="utf-8"))
        wrappers += f'\ndouble OnTester() {{ double result={"MT5X_OnTester()" if tester else "0"}; MT5X_Export("{trades_filename}",{magic_expr}); return result; }}'
    lease_code += receipt_source + control_code
    # Atualização de estado limitada a ~4Hz de parede, sem importar o relógio histórico.
    source = f'''{common_code}
{definitions}
{operation_hook}
#include "{Path(robot.path).name}"
{undefs}
{observer}
{lease_code}
ulong MT5X_Last=0;
void MT5X_Chart() {{
  if(MQLInfoInteger(MQL_TESTER) && !MQLInfoInteger(MQL_VISUAL_MODE)) return;
  ChartSetInteger(0,CHART_MODE,CHART_CANDLES); ChartSetInteger(0,CHART_SHOW_GRID,false);
  ChartSetInteger(0,CHART_COLOR_BACKGROUND,clrWhiteSmoke); ChartSetInteger(0,CHART_COLOR_FOREGROUND,clrDarkSlateGray);
  ChartSetInteger(0,CHART_COLOR_CHART_UP,clrSeaGreen); ChartSetInteger(0,CHART_COLOR_CHART_DOWN,clrIndianRed);
  ChartSetInteger(0,CHART_COLOR_CANDLE_BULL,clrSeaGreen); ChartSetInteger(0,CHART_COLOR_CANDLE_BEAR,clrIndianRed);
  ChartSetInteger(0,CHART_SHOW_TRADE_LEVELS,true); ChartSetInteger(0,CHART_AUTOSCROLL,true);
  ChartRedraw();
}}
void MT5X_Publish() {{
  ulong now=GetTickCount64(); if(now-MT5X_Last<250) return; MT5X_Last=now;
  int count=0; double profit=0;
  for(int i=PositionsTotal()-1;i>=0;i--) {{
    if(PositionGetTicket(i)>0 && PositionGetInteger(POSITION_MAGIC)=={magic_expr} && PositionGetString(POSITION_SYMBOL)==_Symbol) {{
      count++; profit+=PositionGetDouble(POSITION_PROFIT)+PositionGetDouble(POSITION_SWAP);
    }}
  }}
  int f=FileOpen("{filename}",FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_COMMON|FILE_SHARE_READ);
  bool allowed=MQLInfoInteger(MQL_TESTER) || (MQLInfoInteger(MQL_TRADE_ALLOWED) && TerminalInfoInteger(TERMINAL_TRADE_ALLOWED));
  if(f!=INVALID_HANDLE) {{ FileWriteString(f,IntegerToString(count)+";"+DoubleToString(profit,8)+";"+IntegerToString(allowed)+";"+IntegerToString(TerminalInfoInteger(TERMINAL_CONNECTED))+";"+AccountInfoString(ACCOUNT_CURRENCY)); FileClose(f); }}
}}
{wrappers}
'''
    if chart_control is not None:
        from ..automation.charts import source as chart_source
        supported = any(Path(p).name == "HDK_SuperATR.mq5" for p in robot.files)
        study_headers = {Path(p).resolve() for p in robot.files if Path(p).name == "HDK_StudyCatalog.mqh"}
        study_hash = None
        if len(study_headers) == 1:
            import hashlib
            study_hash = hashlib.sha256(next(iter(study_headers)).read_bytes()).hexdigest()
        # Depois do include do Expert: a API visual dele é opt-in por macro.
        native = chart_source(chart_control, super_atr=supported, study_catalog_sha256=study_hash)
        source = source.replace("ulong MT5X_Last=0;", native + "\nulong MT5X_Last=0;")
        source = source.replace("MT5X_Last=now;", "MT5X_Last=now; MT5X_AgentPoll();")
    return source


def _trailing_observer(sources):
    """Sobrepõe só a chamada de observação no wrapper; os fontes originais ficam intactos."""
    signature = "void HDKVisualStop(const ulong ticket, const string method)\n{"
    engine = "if(g_exec.ModifySL(ticket, moved))\n               HDKVisualStop(ticket, \"Trailing\");"
    headers = [source.replace("\r\n", "\n") for path, source in sources.items()
               if path.name == "HDK_VisualContext.mqh"]
    if len(headers) != 1 or headers[0].count(signature) != 1 or "#define HDK_VISUAL_CONTEXT_MQH" not in headers[0]:
        return "", False
    standard = any(path.name == "HDK_StrategyRobot.mqh" and engine in source.replace("\r\n", "\n")
                   for path, source in sources.items())
    if not standard:
        return "", False
    return headers[0].replace(signature, signature + "\n   MT5X_RecordTrailing(ticket,method);", 1), True


COMPILE_CACHE = ".compile-cache"   # binários de indicadores por chave de fontes; regenerável, fora das sessões


def session_root(config):
    """Raiz dos perfis privados do executor; a retenção usa a mesma origem."""
    prefix = mt5_tools.wine_prefix(config)
    return prefix / "drive_c" / "mt5x_sessions" if prefix else paths.PROJECT_ROOT / "exports" / "robot_sessions"


class Session:
    """Uma execução, controlada fora da thread Tk; STOP nunca alcança outros terminais."""
    def __init__(self, db, config, robot, symbol, timeframe, preset=None, mode="backtest", start=None, end=None,
                 account=None, consent=None, root=None, native_options=None,
                 input_receipt_fields=None, expected_native_inputs=None, *, visible=None, window_anchor=None, chart_control=False,
                 runtime_binding=None):
        if mode not in ("play", "replay", "backtest"):
            raise ValueError("Modo de execução inválido.")
        self.db, self.config, self.robot = db, config, robot
        if type(chart_control) is not bool:
            raise ValueError("chart_control exige booleano explícito.")
        self.chart_control = chart_control
        from mt5_extracao.resources.files import session_owner_key
        self.owner_store = session_owner_key(db)
        from . import native_inputs
        if (input_receipt_fields is not None or expected_native_inputs is not None) and mode == "play" and not (account or {}).get("demo"):
            raise ValueError("Conferência de inputs exige Tester DEMO ou conta DEMO.")
        if expected_native_inputs is not None and input_receipt_fields is None:
            raise ValueError("Informe os inputs públicos do perfil antes de conferir o preset.")
        self.input_fields = (native_inputs.fields_for(robot, input_receipt_fields)
                             if input_receipt_fields is not None else None)
        self.expected_inputs = (native_inputs.expected_values(expected_native_inputs, self.input_fields)
                                if self.input_fields is not None else None)
        self.native_input_receipt = None
        self.runtime_binding_request = native_inputs.runtime_request(runtime_binding) if runtime_binding is not None else None
        self.runtime_binding_manifest = self.runtime_binding_receipt = self.expert_wrapper = None
        if self.runtime_binding_request is None:
            from ..composition.native import runtime_binding_required
            if runtime_binding_required(robot):
                raise ValueError("Este perfil exige pacote de preset revisado; use a execução do preset no Tester.")
        if self.runtime_binding_request is not None:
            if mode == "play" or self.input_fields is None:
                raise ValueError("Vínculo inicial exige Tester e inputs públicos completos; PLAY não habilitado.")
            if (self.runtime_binding_request["symbol"]!=symbol or self.runtime_binding_request["timeframe"]!=timeframe):
                raise ValueError("Ativo/timeframe do vínculo divergem da sessão solicitada.")
            native_inputs.binding_payload(robot, self.expected_inputs, self.input_fields)
        self.native_options, self.exception = native_options, None
        self.instrumented = False
        self.symbol, self.timeframe, self.preset, self.mode = symbol, timeframe, preset, mode
        self.visible = chart_visible(robot, mode, visible)
        self.window_anchor = window_anchor
        self.window_monitor = None
        self.visual_runtime = None
        self.start, self.end, self.account, self.consent = start, end, account, consent
        self.id = uuid.uuid4().hex
        self.directory = Path(root or session_root(config)) / self.id
        self.cancelled = threading.Event()
        self.state, self.error, self.record = "created", "", None
        self.process = None
        self.child_config = None
        self.started = time.time()
        self.finished = None
        self.telemetry_file = f"mt5x_session_{self.id}.txt"
        self.trades_file = f"mt5x_session_{self.id}_trades.csv"
        self.input_receipt_file = f"mt5x_session_{self.id}_inputs.csv"
        self.lease_file = f"mt5x_session_{self.id}_lease.txt"
        self.report = self.directory / "relatorio.json"
        self.observed_seconds = 0.0
        self.currency = str((account or {}).get("currency") or "")
        self._retain_budget_artifacts()

    def _retain_budget_artifacts(self):
        """Mesmo vínculo na construção ou quando o Budget é admitido no worker."""
        control = (self.native_options or {}).get("control")
        retain = getattr(control, "retain_artifacts", None)
        if retain is not None:
            common = mt5_tools.common_files_dir(self.config)
            files = [str((common / name).absolute()) for name in
                     (self.telemetry_file, self.trades_file, self.input_receipt_file, self.lease_file)] if common is not None else []
            retain(files=files, directories=[str(self.directory.absolute())])

    @property
    def active(self):
        return self.state in ("queued", "preparing", "running", "stopping")

    def cancel(self):
        self.cancelled.set()
        if self.active:
            self.state = "stopping"

    def _check_cancel(self, **kwargs):
        if self.native_options is not None and self.native_options.get("control") is not None:
            if kwargs.get("path") is not None:
                parent = Path(kwargs["path"])
                while not parent.exists() and parent.parent != parent:
                    parent = parent.parent
                kwargs["path"] = parent
            self.native_options["control"].check(**kwargs)
        if self.cancelled.is_set():
            raise Cancelled("Execução interrompida pelo usuário.")

    def _stop_owned(self):
        if self.mode == "play":
            try:
                self._write_lease("0")
            except (OSError, ValueError):
                log.exception("Não foi possível revogar a presença da sessão; encerrando seu terminal.")
        import psutil
        targets = []
        for proc in owned_processes(self.child_config, ("terminal64.exe", "MetaEditor64.exe", "metatester64.exe"), launchers=True):
            try:
                if proc.create_time() >= self.started - 2:
                    proc.terminate()
                    targets.append(proc)
            except psutil.NoSuchProcess:
                continue
        if self.process and self.process.poll() is None:
            self.process.terminate()
            targets.append(self.process)
        deadline = time.monotonic() + 15
        for proc in targets:
            try:
                proc.wait(timeout=max(.01, deadline - time.monotonic()))
            except (psutil.NoSuchProcess, ProcessLookupError):
                continue
            except (psutil.TimeoutExpired, subprocess.TimeoutExpired):
                log.warning("Um processo próprio ainda não encerrou; a sessão permanece protegida contra limpeza e nova execução.")

    def _write_lease(self, value=None):
        common = mt5_tools.common_files_dir(self.config)
        if common is None:
            raise ValueError("Pasta comum indisponível para acompanhar a sessão.")
        path = common / self.lease_file
        temp = path.with_suffix(".tmp")
        temp.write_text(value if value is not None else str(int(time.time())), encoding="ascii")
        os.replace(temp, path)

    def _run_command(self, command, cwd, prefix, timeout, compiling=False):
        if not compiling and "/config:" in command.lower() and self.runtime_binding_request is not None:
            self._verify_runtime_artifacts()
        with ExitStack() as cleanup:
            return self._launch_command(command, cwd, prefix, timeout, compiling, cleanup)

    def _launch_command(self, command, cwd, prefix, timeout, compiling, cleanup):
        self._check_cancel()
        placement = None
        if self.visible:
            from .session_window import Placement
            try:
                placement = Placement(self.window_anchor)
                cleanup.callback(placement.close)
                self.window_monitor = placement.monitor
                if not paths.is_windows():
                    m = placement.monitor
                    if self.visual_runtime is not None:
                        self.visual_runtime.configure_desktop(m.width, m.height)
                    self._window_ini(m.width, m.height)
            except (OSError, AttributeError) as error:
                raise RuntimeError("Não foi possível detectar um monitor para a sessão. Confira as telas conectadas e tente novamente.") from error
        env = dict(os.environ)
        if prefix:
            env.update(WINEPREFIX=str(prefix), WINEDEBUG="-all")
        hidden = not self.visible or (compiling and paths.is_windows())
        if not paths.is_windows():
            # Compilação e sessão interativa usam o mesmo DISPLAY/driver Wine.
            # Alternar Xvfb e desktop durante o replay pode deixar o visualizador
            # sem janela utilizável. O backtest continua na tela virtual.
            env.pop("WAYLAND_DISPLAY", None)
            env[display.ENV_SWITCH] = "1" if hidden else "0"
            env = display.child_env(self.child_config, env)
        # Replay é sempre visual. PLAY respeita a escolha deste lançamento.
        if paths.is_windows():
            args = command
            startup = display.windows_startup(hidden)
        else:
            bat = self.directory / "launch.bat"
            bat.write_bytes(("@echo off\r\n" + command.replace("%", "%%") + "\r\n").encode("cp1252"))
            args = ["wine", "cmd", "/c", paths.linux_to_wine_path(bat, prefix)]
            if placement is not None and self.visual_runtime is not None:
                m = placement.monitor
                # Explorer deve ser o primeiro processo Wine: um cmd anterior
                # criaria o desktop com o tamanho global/virtual errado.
                args = ["wine", "explorer", f"/desktop=MT5X_{self.id},{m.width}x{m.height}",
                        "cmd", "/c", paths.linux_to_wine_path(bat, prefix)]
            startup = None
        from .. import launch_policy
        launch_policy.require_mt5("rodar uma sessão do MetaTrader 5")
        with (self.directory / ("compile-process.log" if compiling else "process.log")).open("wb") as output:
            if self.mode == "play" and not compiling:
                self._write_lease()
            self.process = subprocess.Popen(args, cwd=str(cwd), env=env, stdout=output, stderr=subprocess.STDOUT,
                                            **({"startupinfo": startup} if startup else {}))
            bounded = compiling or self.mode == "backtest"
            deadline = time.monotonic() + timeout if bounded and timeout is not None else None
            observed_at = time.monotonic()
            parent_seen, last_process_check = False, 0.0
            last_window_check = 0.0
            self.state = "preparing" if compiling else "running"
            while self.process.poll() is None:
                self._check_cancel()
                if self.cancelled.wait(.2):
                    self._stop_owned()
                    self.process.wait(timeout=15)
                    raise Cancelled("Execução interrompida pelo usuário.")
                if deadline is not None and time.monotonic() >= deadline:
                    self._stop_owned()
                    self.process.wait(timeout=15)
                    if compiling:
                        raise subprocess.TimeoutExpired(command, timeout)
                    raise RuntimeError("A sessão excedeu o tempo previsto; o terminal desta sessão foi encerrado.")
                now = time.monotonic()
                if placement is not None and now - last_window_check >= 1:
                    last_window_check = now
                    try:
                        placement.poll(p.pid for p in owned_processes(self.child_config,
                                       ("terminal64.exe", "metatester64.exe"), launchers=True))
                    except (OSError, AttributeError) as error:
                        log.warning("Não foi possível ajustar a janela própria da sessão: %s", error)
                if self.mode == "replay" and not compiling and now - last_process_check >= 1:
                    last_process_check = now
                    if native_interrupted(self.directory):
                        self._stop_owned()
                        self.process.wait(timeout=15)
                        raise Cancelled("O teste ou download de ticks foi interrompido no MT5. Não há resultado final aprovado.")
                    parents = owned_processes(self.child_config)
                    parent_seen = parent_seen or bool(parents)
                    # No Wine o cmd pode esperar o visualizador depois de o
                    # terminal já ter concluído e gravado o relatório. Encerrar
                    # somente o visualizador concluído entrega o relatório à UI.
                    if parent_seen and not parents:
                        html = list(self.directory.glob("mt5x_*.htm"))
                        common = mt5_tools.common_files_dir(self.config)
                        csv_ready = common is not None and (common / self.trades_file).is_file()
                        if html and csv_ready:
                            for viewer in owned_processes(self.child_config, ("metatester64.exe",)):
                                viewer.terminate()
                if self.mode == "play" and not compiling:
                    self._write_lease()
                status, _, _ = self.telemetry()
                if not compiling and self.mode == "play" and self.account.get("demo") and status[0] not in ("idle", "unknown", "disabled"):
                    self.observed_seconds += min(1, max(0, now - observed_at))
                observed_at = now
            if not compiling and self.mode != "play" and native_interrupted(self.directory):
                raise Cancelled("O teste ou download de ticks foi interrompido no MT5. Não há resultado final aprovado.")
            return self.process.returncode

    def _window_ini(self, width, height):
        """Apenas os dois INIs da cópia privada fechada, nunca os do terminal original."""
        for target in (self.directory / "Config" / "terminal.ini",
                       self.directory / "Tester" / "config" / "metatester.ini"):
            ini = configparser.ConfigParser(interpolation=None, strict=False)
            if target.exists():
                ini.read_string(mql.read_text(target))
            if not ini.has_section("Window"):
                ini.add_section("Window")
            for key, value in {"Type": 3, "Fullscreen": 0, "Left": 0, "Top": 0,
                               "Right": width, "Bottom": height}.items():
                ini.set("Window", key, str(value))
            import io
            content = io.StringIO()
            ini.write(content)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content.getvalue().encode("utf-16"))

    def telemetry(self):
        common = mt5_tools.common_files_dir(self.config)
        path = common / self.telemetry_file if common else None
        try:
            fields = path.read_text(encoding="cp1252").strip().split(";")
            count, profit = int(fields[0]), float(fields[1])
            if len(fields) > 4:
                self.currency = fields[4]
            fresh = self.active and time.time() - path.stat().st_mtime < 5
            if self.mode == "play" and fresh and (len(fields) < 4 or fields[2:4] != ["1", "1"]):
                return ("disabled", "Expert carregado · negociação ou conexão desligada"), count, profit
            return controls.activity_state(self.active, count, profit, fresh), count, profit
        except (OSError, ValueError, TypeError, AttributeError, IndexError):
            return controls.activity_state(self.active), None, None

    def _prepare_visual_runtime(self):
        # Runner externo possui seu ambiente. O interceptador de presets só
        # confere INI/inputs e delega à Session, que continua dona do launcher.
        own_launcher = (self.native_options is None or self.native_options.get("run") is None
                        or self.native_options.get("run_uses_session_launcher") is True)
        if (self.visible or self.mode == "play") and not paths.is_windows() and own_launcher:
            # O compilador trabalha nos arquivos privados do SDK, pelo prefixo
            # já disponível. Só o terminal interativo inicia o Wine visual.
            # Não trocar de escopo enquanto restar processo próprio de compilação.
            if owned_processes(self.child_config, ("terminal64.exe", "MetaEditor64.exe", "metatester64.exe"),
                               strict=True, launchers=True):
                raise RuntimeError("O compilador próprio ainda não encerrou; preserve a sessão antes de abrir o terminal visual.")
            self._check_cancel()
            from functools import partial
            from .session_wine import Runtime
            self.visual_runtime = Runtime(mt5_tools.wine_prefix(self.config), self.directory)
            self.visual_runtime.prepare(partial(_copy_file, check=self._check_cancel))
            self.child_config["MT5"]["wine_prefix"] = str(self.visual_runtime.prefix)
            if self.mode != "play":
                mt5_tools.register_native_context(self)

    def _prepare_expert(self, *, allow_binary=False, compiled_override=None):
        """Preparação única dos executores existentes; o binário legado não ganha observador fictício."""
        from .input_presets import calendar_for
        entry_calendar = calendar_for(self.robot, self.preset)
        if entry_calendar is not None and (not self.robot.has_source or compiled_override is not None):
            raise ValueError("O calendário de entradas exige o fonte do Expert compilado na sessão.")
        self._check_cancel()
        if not allow_binary and not self.robot.has_source:
            raise ValueError("Estes comandos precisam do fonte para conferir segurança e acompanhar o Expert.")
        # Registrar a posse antes de copiar: uma preparação recusada pelo orçamento
        # ainda é nossa e pode comprovar que nenhum processo foi iniciado.
        self.child_config = _private_config(self.config, self.directory)
        if self.mode != "play":
            mt5_tools.register_native_context(self)
        self.child_config = prepare(self.config, self.robot, self.directory, self.symbol,
                                    require_source=not allow_binary, check=self._check_cancel,
                                    _child=self.child_config)
        self.child_config._mt5x_session = self
        self._check_cancel()
        dependency_run = (self.native_options.get("run") if self.native_options is not None and self.native_options.get("run") is not None else
                          lambda command, cwd, prefix, timeout: self._run_command(command, cwd, prefix, timeout, compiling=True))
        dependency_plan = mt5_tools.install_plan(self.robot, self.directory)
        dependency_plan.extend(mt5_tools.safety_indicator_items(self.child_config, self.robot, self.directory))
        failed = None
        if mt5_tools.indicator_dependencies(dependency_plan):
            failed = mt5_tools.compile_indicator_dependencies(dependency_plan, mt5_tools.find_metaeditor(self.child_config),
                                                              mt5_tools.wine_prefix(self.child_config), dependency_run,
                                                              cache=Path(session_root(self.config)) / COMPILE_CACHE)
        if failed is not None:
            raise RuntimeError(failed.summary)
        if self.input_fields is not None and (not self.robot.has_source or compiled_override is not None):
            raise ValueError("Conferência dos inputs exige fonte instrumentável; remova o binário externo ou forneça a fonte revisada.")
        if not self.robot.has_source or compiled_override is not None:
            if self.runtime_binding_request is not None:
                raise ValueError("Vínculo exige compilar as fontes atuais; binário externo não é permitido.")
            origin = Path(compiled_override) if compiled_override is not None else mt5_tools.install_plan(
                self.robot, mt5_tools.data_dir(self.config))[0].target.with_suffix(".ex5")
            if not origin.is_file():
                raise ValueError("Binário instalado indisponível; instale/compile antes de iniciar o teste isolado.")
            target = mt5_tools.install_plan(self.robot, self.directory)[0].target.with_suffix(".ex5")
            _copy_file(origin, target, check=self._check_cancel)
            self.instrumented = False
            self._prepare_visual_runtime()
            return target
        plan = mt5_tools.install_plan(self.robot, self.directory)
        wrapper = plan[0].target.with_name("mt5x_session.mq5")
        runtime = None
        if self.runtime_binding_request is not None:
            sources = self._runtime_source_hashes()
            from . import native_inputs
            source_hash = native_inputs.project_sources_hash(sources)
            if source_hash != self.runtime_binding_request["source_hash"]:
                raise ValueError("Fontes diferem do pacote selecionado; abrir revisão nova antes de executar.")
            runtime = dict(session_id=self.id, source_hash=source_hash)
        wrapper.write_text(telemetry_source(self.robot, self.telemetry_file,
                                          self.account if self.mode == "play" else None,
                                          self.trades_file if self.mode != "play" else None,
                                          self.lease_file if self.mode == "play" else None,
                                          "mt5x_sessions\\" + self.id + "\\" if self.mode != "play" else None,
                                          input_receipt=({"filename": self.input_receipt_file, "session_id": self.id,
                                                          "fields": self.input_fields} if self.input_fields is not None else None),
                                          chart_control=self.id if self.chart_control else None,
                                          runtime_binding=runtime,
                                          session_control=(self.id if self.mode == "play" or
                                                           (self.native_options or {}).get("session_control") else None),
                                          control_queue_once=self.mode != "play", entry_calendar=entry_calendar), encoding="utf-8")
        result = mt5_tools.compile_source(wrapper, mt5_tools.find_metaeditor(self.child_config),
                                          mt5_tools.wine_prefix(self.child_config),
                                          run=(self.native_options.get("run") if self.native_options is not None and self.native_options.get("run") is not None else
                                               lambda command, cwd, prefix, timeout: self._run_command(command, cwd, prefix, timeout, compiling=True)),
                                          timeout=mt5_tools.compile_timeout(self.child_config))
        if not result.ok:
            raise RuntimeError(result.summary)
        self.expert_wrapper = wrapper
        if runtime is not None:
            if result.warnings:
                raise RuntimeError("Vínculo exige compilação sem avisos; revise o log desta sessão.")
            from . import native_inputs
            common = mt5_tools.common_files_dir(self.config)
            if common is None:
                raise ValueError("Common/Files indisponível para conferir o vínculo da sessão.")
            scoped = common / "mt5x_sessions" / self.id
            scoped.mkdir(parents=True,exist_ok=True)
            manifest, data = native_inputs.runtime_manifest(self.runtime_binding_request,session_id=self.id,
                source_hash=runtime["source_hash"], binary_hash=hashlib.sha256(wrapper.with_suffix(".ex5").read_bytes()).hexdigest(),
                wrapper_hash=hashlib.sha256(wrapper.read_bytes()).hexdigest(),
                inputs_hash=hashlib.sha256(native_inputs.binding_payload(self.robot,self.expected_inputs,self.input_fields).encode("ascii")).hexdigest())
            manifest["project_files"] = sources
            with (scoped/"runtime_binding.txt").open("xb") as stream:
                stream.write(data)
            self.runtime_binding_manifest = manifest
            (self.directory/"runtime_binding.json").write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
            control = (self.native_options or {}).get("control")
            retain = getattr(control,"retain_artifacts",None)
            if retain is not None:
                retain(files=[str(scoped/"runtime_binding.txt"),str(scoped/"runtime_bound.txt")])
            self._verify_runtime_artifacts()
        self.instrumented = True
        self._prepare_visual_runtime()
        return wrapper

    def _runtime_source_hashes(self):
        sources = {}
        for item in mt5_tools.install_plan(self.robot,self.directory):
            if item.source.suffix.lower() not in (".mq5", ".mqh"):
                continue
            if not item.target.is_file() or item.source.read_bytes() != item.target.read_bytes():
                raise ValueError("Fonte instalada diverge da seleção; preservar sessão e revisar o preset.")
            sources[item.target.relative_to(self.directory/"MQL5").as_posix()] = hashlib.sha256(item.target.read_bytes()).hexdigest()
        if not sources:
            raise ValueError("Vínculo exige o grafo de fontes do Expert instalado.")
        return sources

    def _verify_runtime_artifacts(self):
        manifest = self.runtime_binding_manifest
        wrapper = self.expert_wrapper
        common = mt5_tools.common_files_dir(self.config)
        if manifest is None or wrapper is None or common is None:
            raise ValueError("Artefatos do vínculo incompletos; nenhum lançamento autorizado.")
        data = (common/"mt5x_sessions"/self.id/"runtime_binding.txt").read_bytes()
        if (hashlib.sha256(data).hexdigest() != manifest["manifest_sha256"]
                or hashlib.sha256(wrapper.read_bytes()).hexdigest() != manifest["wrapper_hash"]
                or hashlib.sha256(wrapper.with_suffix(".ex5").read_bytes()).hexdigest() != manifest["binary_hash"]
                or self._runtime_source_hashes() != manifest["project_files"]):
            raise ValueError("Fonte/binário/wrapper/manifesto mudou; preservar sessão e abrir revisão nova.")

    def _verify_input_receipt(self, common):
        from . import native_inputs, store
        self._check_cancel()
        origin = common / self.input_receipt_file if common is not None else None
        if origin is None or not origin.is_file():
            raise ValueError("Recibo de inputs não encontrado; confira OnInit, o .set e os logs desta sessão.")
        target = self.directory / "native_inputs.csv"
        _copy_file(origin, target, check=self._check_cancel)
        receipt = native_inputs.read(target, session_id=self.id, symbol=self.symbol, timeframe=self.timeframe,
                                     fields=self.input_fields, expected=self.expected_inputs,
                                     complete=set(self.input_fields) == {item.name for item in self.robot.inputs})
        if self.runtime_binding_request is not None:
            self._verify_runtime_artifacts()
            bound = common/"mt5x_sessions"/self.id/"runtime_bound.txt"
            copy = self.directory/"native_runtime_binding.txt"
            _copy_file(bound,copy,check=self._check_cancel)
            self.runtime_binding_receipt = native_inputs.read_runtime_receipt(copy,self.runtime_binding_manifest)
            receipt["runtime_binding"] = self.runtime_binding_receipt
            from . import native_journal
            journal = native_journal.capture(common,self.directory,self.runtime_binding_receipt,receipt["values"])
            if journal is not None:
                receipt["portfolio_journal"] = journal
        if self.record is None:
            raise ValueError("Execução nativa ausente; recibo não pode aprovar um resultado inexistente.")
        store.save_native_input_receipt(self.db, self.record["run_id"], receipt,
                                        artifact_directory=self.directory, robot_key=self.robot.key)
        self.record["native_inputs"] = receipt
        self.native_input_receipt = receipt

    def run(self, read_account=None):
        self.state = "preparing"
        native_lease = None
        try:
            self._check_cancel()
            if self.mode != "play":
                self.state = "queued"
                lease = mt5_tools.tester_lease(self._check_cancel)
                lease.__enter__()
                native_lease = lease
                self._check_cancel()
                self.state = "preparing"
                if read_account is not None:
                    self.account = read_account()
                    if not self.account or self.account.get("demo") is not True:
                        raise ValueError("Conecte o MT5 a uma conta DEMO para usar o Strategy Tester.")
            if self.mode == "play":
                if read_account is None:
                    raise ValueError("PLAY exige revalidação da conta conectada.")
                self.robot = catalog.get_robot(catalog.load_catalog(self.config, self.db), self.robot.key)
                current = read_account()
                context = controls.selection(self.robot, self.symbol, self.timeframe, self.preset)
                digest = controls.context_digest(self.robot, self.symbol, self.timeframe, self.preset, current, context["run"])
                if self.consent is None:
                    raise ValueError("Confirmação do PLAY ausente.")
                self.consent.validate(digest, bool(controls.loss_scenario(context["run"])), not current.get("demo", True))
                issues = controls.play_issues(self.config, self.robot, self.symbol, self.timeframe, self.preset, current, self.db)
                if issues:
                    raise ValueError("\n".join(issues))
                self.account = current
            wrapper = self._prepare_expert(allow_binary=self.native_options is not None,
                                           compiled_override=self.native_options.get("compiled_override") if self.native_options else None)
            # Usar o nome próprio: a recompilação automática do MT5 pode regenerar
            # o binário original, sem os observadores, ao abrir uma instalação nova.
            self._check_cancel()
            values = controls.native_values(self.robot, self.preset)
            export = contract.input_name(self.robot, "export_trades") or "InpExportTrades"
            if export in {i.name for i in self.robot.inputs}:
                values[export] = "false"   # não tocar CSV compartilhado de outra sessão
            if self.mode == "play":
                # Revalidar depois da preparação, que pode levar tempo.
                refreshed = catalog.get_robot(catalog.load_catalog(self.config, self.db), self.robot.key)
                current = read_account()
                digest = controls.context_digest(refreshed, self.symbol, self.timeframe, self.preset, current,
                                                 controls.selection(refreshed, self.symbol, self.timeframe, self.preset)["run"])
                self.consent.validate(digest, bool(controls.loss_scenario(context["run"])), not current.get("demo", True))
                issues = controls.play_issues(self.config, refreshed, self.symbol, self.timeframe, self.preset, current, self.db)
                if issues:
                    raise ValueError("\n".join(issues))
                if any(not item.target.is_file() or item.target.read_bytes() != item.source.read_bytes()
                       for item in mt5_tools.install_plan(refreshed, self.directory)
                       if item.source.suffix.lower() in (".mq5", ".mqh")):
                    raise ValueError("O código mudou durante a preparação. Revise e confirme o PLAY novamente.")
                preset = mt5_tools.write_tester_set(self.directory, "session", values)
                folder = self.directory / "MQL5" / "Presets"
                folder.mkdir(parents=True, exist_ok=True)
                shutil.copy2(self.directory / "MQL5" / "Profiles" / "Tester" / preset, folder / preset)
                ini = mt5_tools.startup_ini(mt5_tools.expert_name(wrapper, self.directory), self.symbol,
                                            self.timeframe, current["login"], current["server"], preset,
                                            protect_context=True)
                ini += live.organize_window(self.child_config, self.directory, self.symbol, self.timeframe)
                mt5_tools.start_terminal(self.child_config, self.directory, ini, "session",
                                        spawn=lambda command, cwd, prefix: self._run_command(command, cwd, prefix, None),
                                        is_running=lambda: bool(owned_processes(self.child_config)))
            else:
                import socket
                with socket.socket() as port_socket:
                    port_socket.bind(("127.0.0.1", 0))
                    tester_port = port_socket.getsockname()[1]
                common = mt5_tools.common_files_dir(self.config)
                if common is None and self.native_options is None:
                    raise ValueError("A pasta Common/Files não está disponível para o relatório da sessão.")
                options = self.native_options
                if options is None:
                    self.record = backtest.run_mql5(self.db, self.child_config, self.robot, self.symbol, self.timeframe,
                                                    self.start, self.end, self.preset, values, run=self._run_command,
                                                    model="4", visual=self.mode == "replay", read_csv=False,
                                                    export_trades=False,
                                                    tester_port=tester_port,
                                                    compiled_override=wrapper.with_suffix(".ex5"),
                                                    trades_csv_override=common / self.trades_file,
                                                    is_running=lambda: bool(owned_processes(self.child_config)))
                else:
                    call = dict(options)
                    call.pop("run_uses_session_launcher",None)  # controle da Session, não parâmetro do Tester
                    call.pop("session_control", None)  # canal de encerramento: consumido pelo wrapper
                    call.update(config=self.child_config, timeframe=self.timeframe, start=self.start, end=self.end,
                                run=options.get("run") or self._run_command,
                                export_trades=False,
                                compiled_override=wrapper.with_suffix(".ex5"),
                                tester_port=options.get("tester_port") or tester_port,
                                is_running=lambda: bool(owned_processes(self.child_config)))
                    self.record = backtest.run_mql5(**call)
                # O launcher pode terminar antes dos filhos, inclusive no backtest
                # discreto. Com o relatório importado, encerrar somente processos
                # deste perfil antes de liberar o contexto/lease e publicar o resultado.
                self._stop_owned()
                if self.input_fields is not None:
                    self._verify_input_receipt(common)
            self.state = "completed"
        except (Cancelled, budget.Interrupted) as error:
            if self.child_config is not None:
                self._stop_owned()
            self.exception = error if self.native_options is not None else None
            self.state, self.error = "cancelled", str(error)
        except Exception as error:
            self.exception = error if self.native_options is not None else None
            self.state, self.error = "failed", str(error) or type(error).__name__
            if self.child_config is not None:
                self._stop_owned()
            log.exception("Falha na sessão %s do robô %s", self.mode, self.robot.key)
        finally:
            self.finished = time.time()
            resources_released, resource_error = False, ""
            try:
                if self.visual_runtime is not None:
                    self.visual_runtime.stop()
                if self.child_config is not None:
                    if native_lease is not None:
                        resources_released = mt5_tools.release_native_context(self)
                    else:
                        resources_released = not owned_processes(self.child_config,
                            ("terminal64.exe", "MetaEditor64.exe", "metatester64.exe"), strict=True, launchers=True)
            except Exception as error:
                resource_error = str(error)
                log.exception("Recursos da sessão ainda não puderam ser liberados; preservando seus arquivos.")
            finally:
                if native_lease is not None:
                    native_lease.__exit__(None, None, None)
            if resources_released and self.visual_runtime is not None:
                try:
                    self.visual_runtime.cleanup()
                    self.child_config["MT5"]["wine_prefix"] = str(mt5_tools.wine_prefix(self.config))
                except OSError as error:
                    resource_error = str(error)
                    resources_released = False
                    log.exception("Cópias temporárias da sessão foram preservadas para conferência.")
            if self.directory.exists():
                payload = {"artifact_owner": "mt5x-session", "artifact_version": 1,
                           "owner_store": self.owner_store,
                           "resources_released": resources_released, "resource_error": resource_error,
                           "wine_prefix": str(mt5_tools.wine_prefix(self.child_config or self.config) or ""),
                           "monitor": vars(self.window_monitor) if self.window_monitor is not None else None,
                           "session": self.id, "mode": self.mode, "visible": self.visible,
                           "state": self.state, "error": self.error,
                           "robot": self.robot.key, "symbol": self.symbol, "timeframe": self.timeframe,
                           "preset": self.preset or "", "parameters": controls.effective_values(self.robot, self.preset),
                           "account": self.account if self.mode == "play" else None,
                           "started_at": datetime.fromtimestamp(self.started).isoformat(),
                           "finished_at": datetime.fromtimestamp(self.finished).isoformat(), "elapsed_seconds": self.finished - self.started,
                           "run": self.record, "limitations": ["Histórico não garante resultado futuro.",
                           "Custos e disponibilidade de ticks reais dependem do relatório/diário da corretora.",
                           "STOP desanexa o Expert ao encerrar só esta sessão; posições existentes não são liquidadas."]}
                if self.input_fields is not None:
                    payload["native_inputs"] = self.native_input_receipt
                self.report.write_text(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8")
                if self.mode == "play" and self.account and self.account.get("demo") and self.observed_seconds > 0:
                    from . import store
                    records = store.load_records(self.db)
                    meta = records.get(self.robot.key, {}).get("meta", {})
                    evidence = list(meta.get("demo_sessions", []))
                    evidence.append({"session": self.id, "verified_demo": True, "observed_seconds": self.observed_seconds,
                                     "identity": controls.context_digest(self.robot, self.symbol, self.timeframe, self.preset, {}, None)})
                    store.save_record(self.db, self.robot.key, self.robot.kind, self.robot.name, self.robot.path,
                                      self.robot.stage, dict(meta, demo_sessions=evidence))
                # Não conservar duplicatas do cache cifrado de login após encerrar.
                for folder in ("config", "Config"):
                    for file in (self.directory / folder).glob("*"):
                        if file.suffix.lower() in (".dat", ".srv"):
                            file.unlink()
        return self
