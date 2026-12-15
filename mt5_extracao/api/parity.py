"""Matriz de paridade verificável do MT5 Plus (especificação §17.2 e §18.1.2).

Varre, sem importar nada da interface:

- callbacks da interface Tk (``command=`` e ``add_command`` em ``ui_manager.py`` e ``ui/*.py``);
- ações do painel vivo (``robots/panel_server.py: ACTIONS``);
- subcomandos da CLI (``add_parser`` em ``cli.py`` e nos ``commands.py`` dos pacotes).

Os dados ficam em ``tests/fixtures/mt5_plus_parity.json``: uma linha por ação, com tela de destino no MT5 Plus,
estado e fase. ``python -m mt5_extracao.api.parity --write`` acrescenta linhas novas (sem apagar o que foi
completado à mão); o teste falha quando uma ação existente não tem linha ou uma linha não tem destino.
"""
from __future__ import annotations

import argparse
import ast
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "mt5_extracao"
FIXTURE = ROOT / "tests" / "fixtures" / "mt5_plus_parity.json"
SCREENS = ("Visão geral", "Operar", "Performance", "Calendário", "Dados", "Laboratório", "Backtests", "Robôs",
           "Dossiê", "Atividade", "Configurações", "Barra global", "Componente transversal")
PHASE = {"Dados": "F9", "Laboratório": "F9", "Backtests": "F9", "Robôs": "F8/F9", "Dossiê": "F9",
         "Atividade": "F2", "Configurações": "F2", "Barra global": "F6", "Componente transversal": "F2",
         "Performance": "F4", "Calendário": "F4", "Visão geral": "F2", "Operar": "F6"}
# "verde" = a ação tem caminho equivalente no MT5 Plus com evidência E2E registrada na linha (rota, tela e teste/QA).
STATES = ("pendente", "verde")
# O que já existe em leitura no MT5 Plus para a tela (a ação em si continua pendente até ter teste E2E).
READ_ONLY_NOW = {"Dados": "Inventário da base em leitura", "Robôs": "Catálogo em leitura",
                 "Atividade": "Logs e eventos em leitura", "Configurações": "Configuração em leitura e tema"}
TK_MODULES = {
    "robots": "Robôs", "robot_controls": "Robôs", "robot_detail": "Robôs", "backtest_dialog": "Backtests",
    "backtest_scope": "Backtests", "inventory": "Dados", "journey": "Dados", "resources": "Configurações",
    "drive_panel": "Configurações", "settings": "Configurações", "theme": "Configurações",
    "components": "Componente transversal", "icons": "Componente transversal", "charts": "Laboratório",
}
CLI_SCREENS = {
    "doctor": "Configurações", "symbols": "Dados", "tables": "Dados", "extract": "Dados", "update": "Dados",
    "ticks": "Dados", "book": "Dados", "quality": "Dados", "export": "Dados", "resample": "Dados", "specs": "Dados",
    "schedule": "Dados", "mt5": "Dados", "b3": "Dados", "crypto": "Dados", "strategies": "Backtests",
    "backtest": "Backtests", "validate": "Backtests", "screen": "Backtests", "report": "Backtests",
    "portfolio": "Backtests", "robots": "Robôs", "panel": "Dossiê", "dashboard": "Dossiê", "trades": "Performance",
    "resources": "Configurações", "status": "Atividade", "audit": "Atividade", "commands": "Atividade",
}
PANEL_SCREENS = {"backtest": "Backtests", "update": "Dados", "specs": "Dados", "resample": "Dados",
                 "battery": "Robôs", "stop_all": "Barra global"}


def _const(node):
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def _target(node) -> str:
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Lambda):
        body = node.body
        if isinstance(body, ast.Call):
            return "lambda→" + _target(body.func)
        return "lambda"
    if isinstance(node, ast.Call):
        return "fábrica→" + _target(node.func)
    return type(node).__name__


def _loop_rows(node):
    """``for texto, comando in (("Rótulo", self.metodo), ...)``: uma ligação nome → nó por elemento da tupla literal.

    Botões criados num laço sobre tuplas declaradas no código (ex.: comandos do estudo do Laboratório) são ações
    estáticas e precisam de linha própria na matriz, como os declarados um a um."""
    if not isinstance(node.target, ast.Tuple) or not all(isinstance(t, ast.Name) for t in node.target.elts):
        return None
    if not isinstance(node.iter, (ast.Tuple, ast.List)):
        return None
    names = [t.id for t in node.target.elts]
    rows = []
    for element in node.iter.elts:
        if not isinstance(element, (ast.Tuple, ast.List)) or len(element.elts) != len(names):
            return None
        rows.append(dict(zip(names, element.elts)))
    return rows


class _Scope(ast.NodeVisitor):
    def __init__(self):
        self.stack = []
        self.found = []
        self.loops = []

    def visit_For(self, node):
        rows = _loop_rows(node)
        if rows is None:
            self.generic_visit(node)
            return
        self.loops.append(rows)
        self.generic_visit(node)
        self.loops.pop()

    def _bound(self, name):
        for rows in reversed(self.loops):
            if name in rows[0]:
                return rows
        return None

    def visit_FunctionDef(self, node):
        self.stack.append(node.name)
        self.generic_visit(node)
        self.stack.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_ClassDef(self, node):
        self.stack.append(node.name)
        self.generic_visit(node)
        self.stack.pop()

    def visit_Call(self, node):
        keywords = {kw.arg: kw.value for kw in node.keywords if kw.arg}
        if "command" in keywords:
            where = self.stack[-1] if self.stack else "<módulo>"
            command = keywords["command"]
            rows = self._bound(command.id) if isinstance(command, ast.Name) else None
            if rows is not None:
                for row in rows:
                    text = keywords.get("text", keywords.get("label"))
                    if isinstance(text, ast.Name) and text.id in row:
                        text = row[text.id]
                    self.found.append((where, _target(row[command.id]), _const(text) or ""))
            else:
                label = _const(keywords.get("text")) or _const(keywords.get("label")) or ""
                self.found.append((where, _target(command), label))
        self.generic_visit(node)


def scan_tk(sources: dict) -> list:
    """sources: {nome_do_módulo: texto}. Uma linha por (função, callback, rótulo)."""
    rows = {}
    for module, text in sorted(sources.items()):
        visitor = _Scope()
        visitor.visit(ast.parse(text))
        for function, target, label in visitor.found:
            ident = f"tk:{module}:{function}:{target}" + (f":{label}" if label else "")
            rows[ident] = {"id": ident, "origin": "tk", "module": module, "label": label or target,
                           "target": target, "function": function}
    return list(rows.values())


def scan_panel(text: str) -> list:
    tree = ast.parse(text)
    for node in ast.walk(tree):
        value = None
        if isinstance(node, ast.AnnAssign) and getattr(node.target, "id", "") == "ACTIONS":
            value = node.value
        elif isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "ACTIONS" for t in node.targets):
            value = node.value
        if isinstance(value, ast.Dict):
            out = []
            for key, item in zip(value.keys, value.values):
                name = _const(key)
                label = name
                if isinstance(item, ast.Dict):
                    for k, v in zip(item.keys, item.values):
                        if _const(k) == "label" and _const(v):
                            label = _const(v)
                out.append({"id": f"panel:{name}", "origin": "panel", "module": "robots/panel_server.py",
                            "label": label, "target": name, "function": "ACTIONS"})
            return out
    return []


def _own_nodes(function):
    """Nós da própria função, em ordem de linha, sem descer em funções aninhadas."""
    out, pending = [], list(function.body)
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            continue
        out.append(node)
        pending.extend(ast.iter_child_nodes(node))
    return sorted(out, key=lambda n: (getattr(n, "lineno", 0), getattr(n, "col_offset", 0)))


def scan_cli(sources: dict) -> list:
    rows = {}
    for module, text in sorted(sources.items()):
        tree = ast.parse(text)
        for function in [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]:
            paths = {}
            nodes = _own_nodes(function)
            # `for action in ("protocol-register", "protocol-evaluate"): actions.add_parser(action, ...)`: um
            # comando por nome da tupla literal, como os declarados um a um.
            loops = {node.target.id: [_const(v) for v in node.iter.elts] for node in nodes
                     if isinstance(node, ast.For) and isinstance(node.target, ast.Name)
                     and isinstance(node.iter, (ast.Tuple, ast.List)) and node.iter.elts
                     and all(_const(v) for v in node.iter.elts)}

            def names_of(arg):
                return [_const(arg)] if _const(arg) else loops.get(arg.id, []) if isinstance(arg, ast.Name) else []
            for node in nodes:
                if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) \
                        and isinstance(node.value.func, ast.Attribute):
                    call = node.value
                    owner = getattr(call.func.value, "id", None)
                    names = [t.id for t in node.targets if isinstance(t, ast.Name)]
                    if call.func.attr == "add_subparsers":
                        for name in names:
                            paths[name] = paths.get(owner, [])
                    elif call.func.attr == "add_parser" and call.args and len(names_of(call.args[0])) == 1:
                        for name in names:
                            paths[name] = paths.get(owner, []) + names_of(call.args[0])
                if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                        and node.func.attr == "add_parser" and node.args):
                    owner = getattr(node.func.value, "id", None)
                    for command in names_of(node.args[0]):
                        path = paths.get(owner, []) + [command]
                        ident = "cli:" + " ".join(path)
                        rows[ident] = {"id": ident, "origin": "cli", "module": module, "label": " ".join(path),
                                       "target": path[-1], "function": function.name}
    return list(rows.values())


def collect_sources(root: Path = PACKAGE) -> dict:
    tk = {"ui_manager": (root / "ui_manager.py").read_text(encoding="utf-8")}
    for path in sorted((root / "ui").glob("*.py")):
        if path.name != "__init__.py":
            tk[f"ui/{path.stem}"] = path.read_text(encoding="utf-8")
    cli = {"cli": (root / "cli.py").read_text(encoding="utf-8")}
    for path in sorted(root.rglob("commands.py")):
        cli[str(path.relative_to(root))] = path.read_text(encoding="utf-8")
    panel = (root / "robots" / "panel_server.py").read_text(encoding="utf-8")
    return {"tk": tk, "cli": cli, "panel": panel}


def scan(sources: dict | None = None) -> list:
    sources = collect_sources() if sources is None else sources
    return scan_tk(sources["tk"]) + scan_panel(sources["panel"]) + scan_cli(sources["cli"])


def destination(row: dict) -> str:
    if row["origin"] == "panel":
        return PANEL_SCREENS.get(row["target"], "Backtests")
    if row["origin"] == "cli":
        first = row["label"].split(" ")[0]
        return CLI_SCREENS.get(first, "Laboratório")
    module = row["module"].split("/")[-1]
    if module in TK_MODULES:
        return TK_MODULES[module]
    if module == "ui_manager":
        text = (row["label"] + " " + row["target"]).lower()
        for words, screen in ((("log", "ativid", "notific"), "Atividade"), (("config", "prefer", "tema"), "Configurações"),
                              (("robô", "robo", "expert"), "Robôs"), (("laborat", "estudo", "campanha"), "Laboratório"),
                              (("backtest", "estratég"), "Backtests"), (("recurso", "drive", "backup"), "Configurações")):
            if any(word in text for word in words):
                return screen
        return "Dados"
    return "Laboratório"


def new_row(row: dict) -> dict:
    screen = destination(row)
    return {**row, "screen": screen, "state": "pendente", "phase": PHASE[screen], "service": "", "route": "",
            "mt5_plus_now": READ_ONLY_NOW.get(screen, ""), "e2e": "", "notes": ""}


def load_fixture(path: Path = FIXTURE) -> dict:
    if not path.exists():
        return {"version": 1, "rows": []}
    return json.loads(path.read_text(encoding="utf-8"))


def merge(scanned: list, fixture: dict) -> dict:
    rows = {row["id"]: row for row in fixture.get("rows", [])}
    for item in scanned:
        if item["id"] not in rows:
            rows[item["id"]] = new_row(item)
    return {"version": fixture.get("version", 1),
            "about": "Matriz de paridade do MT5 Plus (§17.2, §18.1.2). Gerada por `python -m mt5_extracao.api.parity "
                     "--write` e completada à mão; linhas de ações ausentes nesta composição são mantidas.",
            "rows": sorted(rows.values(), key=lambda r: r["id"])}


def _duplicates(fixture):
    seen, duplicates = set(), set()
    for row in fixture.get("rows", []):
        if row["id"] in seen:
            duplicates.add(row["id"])
        seen.add(row["id"])
    return [f"ID duplicado na matriz: {key}" for key in sorted(duplicates)]


def problems(scanned: list, fixture: dict) -> list:
    rows = {row["id"]: row for row in fixture.get("rows", [])}
    out = [f"ação sem linha na matriz: {item['id']}" for item in scanned if item["id"] not in rows]
    out.extend(_duplicates(fixture))
    for row in rows.values():
        if row.get("screen") not in SCREENS:
            out.append(f"linha sem destino válido: {row['id']} ({row.get('screen')!r})")
        if not row.get("state") or not row.get("phase"):
            out.append(f"linha sem estado ou fase: {row['id']}")
        elif row["state"] not in STATES:
            out.append(f"estado desconhecido: {row['id']} ({row['state']!r})")
        elif row["state"] == "verde" and not all(row.get(k) for k in ("route", "mt5_plus_now", "e2e")):
            out.append(f"linha verde sem rota, caminho no MT5 Plus ou evidência E2E: {row['id']}")
    return out


def _audit_evidence(fixture, tests_directory):
    named = re.compile(r"\btest_[a-zA-Z0-9_]+\b")
    # Uma referência histórica em comentário, docstring ou função local
    # não demonstra que o caso ainda existe. Não executar módulos no scanner.
    wanted = {name for row in fixture["rows"] if row["state"] == "verde" for name in named.findall(row["e2e"])}
    available = set()
    for path in tests_directory.glob("test_*.py"):
        text = path.read_text(encoding="utf-8-sig")
        if path.stem not in wanted and not wanted.intersection(named.findall(text)):
            continue
        tree = ast.parse(text, filename=str(path))
        nodes = list(tree.body)
        for node in tree.body:
            if isinstance(node, ast.ClassDef) and node.name.startswith("Test"):
                nodes.extend(node.body)
        functions = {n.name for n in nodes if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                     and n.name.startswith("test_")}
        if functions:
            available.add(path.stem)
            available.update(functions)
    missing, unlinked = {}, []
    for row in fixture["rows"]:
        if row["state"] != "verde":
            continue
        references = set(named.findall(row["e2e"]))
        if not references:
            unlinked.append(row["id"])
            continue
        absent = references - available
        if absent:
            missing[row["id"]] = sorted(absent)
    return {"missing_test_references": missing, "without_named_test": sorted(unlinked)}


def _source_actions(legacy_root):
    plus = scan()
    if legacy_root is None:
        return plus, []
    return plus, scan(collect_sources(legacy_root / "mt5_extracao"))


def report(*, legacy_root=None, check_evidence=False) -> dict:
    plus, legacy = _source_actions(legacy_root)
    scanned = {item["id"]: item for item in plus + legacy}
    fixture = load_fixture()
    present = set(scanned)
    present_in_plus = {item["id"] for item in plus}
    by_screen = {}
    for row in fixture.get("rows", []):
        info = by_screen.setdefault(row["screen"], {"screen": row["screen"], "total": 0, "present": 0,
                                                    "states": {}, "phase": row["phase"],
                                                    "now": READ_ONLY_NOW.get(row["screen"], "")})
        info["total"] += 1
        info["present"] += row["id"] in present
        info["states"][row["state"]] = info["states"].get(row["state"], 0) + 1
    result = {"rows": len(fixture["rows"]), "scanned": len(scanned),
              "missing": problems(scanned.values(), fixture),
              "screens": sorted(by_screen.values(), key=lambda screen: -screen["total"]),
              "absent_here": sum(row["id"] not in present for row in fixture["rows"])}
    if legacy_root is not None:
        result["sources"] = {"plus": len(present_in_plus), "extracao": len({item["id"] for item in legacy})}
        result["green_absent_in_plus"] = sorted(row["id"] for row in fixture["rows"]
                                               if row["state"] == "verde" and row["id"] not in present_in_plus)
        result["missing"].extend(f"origem legada ausente nas duas linhas: {row['id']}" for row in fixture["rows"]
                                 if row["state"] == "verde" and row["id"] not in present)
    if check_evidence:
        result["evidence"] = _audit_evidence(fixture, ROOT / "tests")
        for action, tests in result["evidence"]["missing_test_references"].items():
            result["missing"].append(f"teste citado ausente para {action}: {', '.join(tests)}")
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Matriz de paridade do MT5 Plus")
    parser.add_argument("--write", action="store_true", help="acrescenta as ações novas ao arquivo da matriz")
    parser.add_argument("--legacy-root", type=Path, help="raiz da revisão do Extração a conferir junto com o Plus")
    parser.add_argument("--audit", action="store_true", help="confere referências a testes e emite o relatório JSON")
    args = parser.parse_args(argv)
    if args.audit and args.write:
        parser.error("--audit e --write são alternativas")
    if args.legacy_root and not (args.legacy_root / "mt5_extracao" / "ui_manager.py").is_file():
        parser.error("--legacy-root deve apontar à raiz do App na revisão Extração")
    if args.write:
        plus, legacy = _source_actions(args.legacy_root)
        scanned = list({item["id"]: item for item in plus + legacy}.values())
        fixture = load_fixture()
        duplicates = _duplicates(fixture)
        if duplicates:
            print("\n".join(duplicates))
            return 1
        merged = merge(scanned, fixture)
        FIXTURE.parent.mkdir(parents=True, exist_ok=True)
        FIXTURE.write_text(json.dumps(merged, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
        print(f"{len(merged['rows'])} linha(s) na matriz; {len(scanned)} ação(ões) encontradas.")
        return 0
    data = report(legacy_root=args.legacy_root, check_evidence=args.audit)
    found = data["missing"]
    print(json.dumps(data, ensure_ascii=False, indent=2) if args.audit
          else "\n".join(found) or f"Matriz consistente: {data['scanned']} ação(ões).")
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(main())
