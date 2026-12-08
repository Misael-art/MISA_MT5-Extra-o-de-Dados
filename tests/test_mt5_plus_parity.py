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
