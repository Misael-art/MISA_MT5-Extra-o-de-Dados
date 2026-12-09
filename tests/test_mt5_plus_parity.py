"""Matriz de paridade do MT5 Plus (§17.2, §18.1.2): toda ação existente tem linha com destino."""
from mt5_extracao.api import parity


def test_every_existing_action_has_a_row_with_destination():
    scanned = parity.scan()
    assert len(scanned) > 100
    assert parity.problems(scanned, parity.load_fixture()) == []


def test_scan_finds_panel_actions_and_nested_cli_commands():
    sources = {
        "tk": {"ui/robots": "def build(self):\n    Button(text='Rodar', command=self.run)\n"
                            "    menu.add_command(label='Sair', command=lambda: self.close())\n"},
        "cli": {"cli": "def build():\n    sub = parser.add_subparsers()\n    p = sub.add_parser('robots')\n"
                       "    rs = p.add_subparsers()\n    rs.add_parser('list')\n"},
        "panel": "ACTIONS = {'backtest': {'label': 'Backtest'}, 'stop_all': {'label': 'PARAR TUDO'}}\n",
    }
    ids = {row["id"] for row in parity.scan(sources)}
    assert {"tk:ui/robots:build:run:Rodar", "tk:ui/robots:build:lambda→close:Sair", "cli:robots", "cli:robots list",
            "panel:backtest", "panel:stop_all"} <= ids


def test_scan_expands_buttons_declared_in_a_literal_tuple_loop():
    # Ex.: comandos do estudo em ui/laboratory_series (`for text, command in ((...), ...)`): uma linha por botão.
    sources = {"tk": {"ui/lab": "def build(self):\n"
                                "    for text, command in (('Desfazer', self.undo), ('Abrir estudo', self.open_study)):\n"
                                "        Button(frame, text=text, command=command)\n"
                                "    for name in names:\n        Button(text=name, command=self.pick)\n"},
               "cli": {}, "panel": ""}
    ids = {row["id"] for row in parity.scan(sources)}
    assert {"tk:ui/lab:build:undo:Desfazer", "tk:ui/lab:build:open_study:Abrir estudo", "tk:ui/lab:build:pick"} <= ids
    assert not any(":command" in ident for ident in ids)


def test_scan_expands_cli_commands_declared_in_a_literal_tuple_loop():
    # Ex.: laboratory protocol-register/-evaluate em laboratory/commands.py (`for action in (...): add_parser(action)`).
    sources = {"tk": {}, "panel": "",
               "cli": {"cli": "def build(sub):\n    p = sub.add_parser('lab')\n    actions = p.add_subparsers()\n"
                              "    for action in ('protocol-register', 'protocol-evaluate'):\n"
                              "        q = actions.add_parser(action)\n    for x in names:\n        actions.add_parser(x)\n"}}
    ids = {row["id"] for row in parity.scan(sources)}
    assert {"cli:lab", "cli:lab protocol-register", "cli:lab protocol-evaluate"} == ids


def test_new_action_without_row_or_row_without_destination_fails():
    scanned = [{"id": "panel:novo", "origin": "panel", "module": "m", "label": "Novo", "target": "novo", "function": "ACTIONS"}]
    assert parity.problems(scanned, {"rows": []}) == ["ação sem linha na matriz: panel:novo"]
    merged = parity.merge(scanned, {"rows": []})
    assert merged["rows"][0]["screen"] == "Backtests" and merged["rows"][0]["state"] == "pendente"
    merged["rows"][0]["screen"] = ""
    assert parity.problems(scanned, merged) == ["linha sem destino válido: panel:novo ('')"]
    kill = parity.new_row({"id": "panel:stop_all", "origin": "panel", "module": "m", "label": "PARAR TUDO",
                           "target": "stop_all", "function": "ACTIONS"})
    assert kill["screen"] == "Barra global" and kill["phase"] == "F6"


def test_green_rows_need_route_path_and_e2e_evidence():
    fixture = parity.load_fixture()
    green = [row for row in fixture["rows"] if row["state"] == "verde"]
    assert green and all(row["e2e"] and row["route"] and row["mt5_plus_now"] for row in green)
    scanned = [{"id": "panel:x", "origin": "panel", "module": "m", "label": "X", "target": "x", "function": "ACTIONS"}]
    row = {**parity.new_row(scanned[0]), "state": "verde"}
    assert parity.problems(scanned, {"rows": [row]}) == ["linha verde sem rota, caminho no MT5 Plus ou evidência E2E: panel:x"]
    assert parity.problems(scanned, {"rows": [{**row, "state": "quase"}]}) == ["estado desconhecido: panel:x ('quase')"]
