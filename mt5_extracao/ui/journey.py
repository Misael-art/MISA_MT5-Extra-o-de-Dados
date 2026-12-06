"""Cartão "Jornada do ativo" de Minha base: o caminho dados → teste amplo → resultados → decisão.

Cada passo mostra o estado do ativo selecionado e um botão para o fluxo que já existe no aplicativo. O cartão só lê e
navega: extrair, testar e executar continuam nos diálogos próprios, com suas confirmações.
"""
import tkinter as tk
from tkinter import ttk

from mt5_extracao import asset_table
from mt5_extracao.laboratory import asset_journey
from mt5_extracao.ui.theme import Tooltip, fmt_int, fmt_num

STEPS = (("data", "1", "Dados", "Extraia o histórico do ativo no MetaTrader 5."),
         ("test", "2", "Teste amplo", "Todos os timeframes, métodos de entrada e saída e a grade de parâmetros."),
         ("results", "3", "Resultados", "Preset do ativo e carteira de campeões, com o mapa de calor."),
         ("decision", "4", "Decidir", "Rode um Expert pelo preset do ativo ou a carteira de campeões."))
BADGES = {asset_journey.DONE: ("Feito", "Success.Status.TLabel"),
          asset_journey.CURRENT: ("Próximo passo", "Info.Status.TLabel"),
          asset_journey.BLOCKED: ("Aguardando", "Neutral.Status.TLabel")}
DEFAULT_PRESET = "Padrão testado"


def _money(value):
    return ("+" if value > 0 else "") + fmt_num(value)


class AssetJourney:
    def __init__(self, parent, panel):
        self.panel, self.ui = panel, panel.ui
        self.symbol, self.state, self.request = "", None, None   # "" força o primeiro desenho
        self.frame = ttk.Frame(parent, style="Surface.TFrame")
        head = ttk.Frame(self.frame, style="Surface.TFrame")
        head.pack(fill=tk.X, pady=(0, 6))
        self.title = ttk.Label(head, text="Jornada do ativo", style="Heading.TLabel")
        self.title.pack(side=tk.LEFT)
        self.hint = ttk.Label(head, style="Muted.TLabel")
        self.hint.pack(side=tk.LEFT, padx=(10, 0))
        row = ttk.Frame(self.frame, style="Surface.TFrame")
        row.pack(fill=tk.X)
        self.steps = {}
        for column, (key, number, title, help_text) in enumerate(STEPS):
            row.columnconfigure(column, weight=1, uniform="step")
            box = ttk.Frame(row, style="Card.TFrame", padding=10)
            box.grid(row=0, column=column, sticky="nsew", padx=(0 if column == 0 else 8, 0))
            top = ttk.Frame(box, style="Surface.TFrame")
            top.pack(fill=tk.X)
            ttk.Label(top, text=f"{number} · {title}", style="Heading.TLabel").pack(side=tk.LEFT)
            badge = ttk.Label(top)
            badge.pack(side=tk.RIGHT)
            text = ttk.Label(box, style="Surface.TLabel", justify=tk.LEFT, wraplength=240)
            text.pack(fill=tk.X, pady=(6, 6))
            box.bind("<Configure>", lambda event, label=text: label.configure(wraplength=max(140, event.width - 24)))
            actions = ttk.Frame(box, style="Surface.TFrame")
            actions.pack(fill=tk.X, side=tk.BOTTOM)
            Tooltip(box, help_text, self.ui.theme)
            self.steps[key] = dict(box=box, badge=badge, text=text, actions=actions, buttons=[])
        self.show(None)

    # --- estado ---------------------------------------------------------------------------------------------------

    def show(self, symbol, *, reload=False):
        """Mostra a jornada do ativo (`None`: base vazia ou nenhum ativo escolhido)."""
        if symbol == self.symbol and not reload:
            return
        self.symbol, self.state = symbol, None
        if symbol is None:
            self.title.configure(text="Jornada do ativo")
            self.hint.configure(text="comece pelo passo 1: extraia os dados de um ativo")
            self._render(dict(data=dict(state=asset_journey.CURRENT, rows=0, series=[]),
                              test=dict(state=asset_journey.BLOCKED), results=dict(state=asset_journey.BLOCKED),
                              decision=dict(state=asset_journey.BLOCKED)))
            return
        self.title.configure(text=f"Jornada do ativo · {symbol}")
        self.hint.configure(text="lendo testes e resultados…")
        series = list(self.panel.series_by_symbol.get(symbol, ()))
        app = getattr(self.ui, "app", None)
        db = getattr(app, "db_manager", None)
        robots = getattr(getattr(self.ui, "robots_panel", None), "robots", ())
        token = self.request = object()

        def done(state, error):
            if self.request is not token or not self.frame.winfo_exists():
                return
            if error:
                self.hint.configure(text=f"Não foi possível ler a jornada: {error}")
                return
            self.state = state
            self.hint.configure(text="o próximo passo está destacado; passe o mouse em cada passo para a explicação")
            self._render(state)

        if db is None or not db.is_connected():
            done(None, RuntimeError("base de dados indisponível"))
            return
        self.ui.run_bg(lambda: asset_journey.summary(db, app.config, symbol, series, robots), done)

    def _render(self, state):
        offline = bool(getattr(getattr(self.ui, "app", None), "offline", False))
        # Um único "próximo passo": o mais adiantado que pode ser feito agora. Os anteriores ainda abertos
        # (como o teste amplo que segue rodando) aparecem como em andamento.
        focus = [key for key, _, _, _ in STEPS if state[key]["state"] == asset_journey.CURRENT][-1:]
        for key, _, _, _ in STEPS:
            step = state[key]
            label, style = BADGES[step["state"]]
            if step["state"] == asset_journey.CURRENT and key not in focus:
                label = "Em andamento"
            widgets = self.steps[key]
            widgets["badge"].configure(text=label, style=style)
            widgets["box"].configure(style="Selected.Card.TFrame" if key in focus else "Card.TFrame")
            for button in widgets["buttons"]:
                button.destroy()
            widgets["buttons"] = []
            getattr(self, f"_render_{key}")(step, widgets, offline)

    def _button(self, widgets, text, command, *, accent=False, enabled=True, reason=None):
        button = ttk.Button(widgets["actions"], text=text, command=command,
                            style="Accent.TButton" if accent and enabled else "TButton")
        button.pack(fill=tk.X, pady=(4, 0))
        if not enabled:
            button.state(["disabled"])
        if reason:
            Tooltip(button, reason, self.ui.theme)
        widgets["buttons"].append(button)
        return button

    def _render_data(self, step, widgets, offline):
        current = step["state"] == asset_journey.CURRENT
        if step["rows"]:
            periods = ", ".join(f"{item['timeframe']} ({fmt_int(item['rows'])})" for item in step["series"])
            series = [item for item in self.panel.series_by_symbol.get(self.symbol, ()) if item.get("rows")]
            stale = any(item.get("end") is not None and not asset_table.is_fresh(item) for item in series)
            note = (" Precisa de atualização: os testes usam a base gravada; atualize antes de um novo teste amplo."
                    if stale else " Em dia.")
            widgets["text"].configure(text=f"{fmt_int(step['rows'])} barras na base: {periods}.{note}")
        else:
            widgets["text"].configure(text="Sem dados na base. Escolha o ativo na aba Ativos e extraia o histórico.")
        reason = "Reabra o aplicativo sem --offline para extrair do MT5." if offline else None
        self._button(widgets, "Extrair histórico" if current else "Atualizar dados", self.extract,
                     accent=current, enabled=not offline or self.symbol is None, reason=reason)

    def _render_test(self, step, widgets, _offline):
        coverage = step.get("coverage")
        if step["state"] == asset_journey.BLOCKED:
            widgets["text"].configure(text="Disponível depois que o ativo tiver dados na base.")
            return
        if not step.get("source") or step.get("kind") == "campaign":
            prefix = "Há só uma campanha parcial. " if step.get("source") else ""
            widgets["text"].configure(text=prefix + "Teste amplo ainda não preparado: cobre todos os timeframes, "
                                               "entradas, saídas e parâmetros dos Experts elegíveis.")
            self._button(widgets, "Preparar teste amplo", self.prepare_test, accent=True)
            return
        if coverage:
            share = coverage["done"] / coverage["planned"] if coverage["planned"] else 0
            text = (f"{fmt_int(coverage['done'])} de {fmt_int(coverage['planned'])} testes ({fmt_num(share * 100, 0)}%)"
                    f" · {fmt_int(coverage['pending'])} pendentes")
            if coverage["failed"]:
                text += f" (inclui {fmt_int(coverage['failed'])} a repetir)"
            widgets["text"].configure(text=text + ". Os resultados entram nos presets à medida que concluem.")
        else:
            widgets["text"].configure(text=step.get("note", ""))
        self._button(widgets, "Acompanhar e continuar", self.open_test,
                     accent=step["state"] == asset_journey.CURRENT)

    def _render_results(self, step, widgets, _offline):
        if step["state"] == asset_journey.BLOCKED:
            widgets["text"].configure(text=step.get("note") or "Os presets aparecem quando houver testes concluídos.")
            if step.get("source"):
                self._button(widgets, "Mapa de calor", lambda: self.open_results(heatmap=True))
            return
        lines = []
        leader = step["asset"]["leader"]
        if leader:
            holdout = leader["holdout"]
            status = ("validado na reserva" if step["asset"]["status"] == "confirmado_na_reserva"
                      else "reprovado na reserva")
            lines.append(f"Preset do ativo: {self._robot(leader)} {leader['timeframe']} · {leader['preset']} — "
                         f"{status}, {_money(holdout['net'])} em {holdout['n']} trades.")
        else:
            lines.append("Preset do ativo: nenhum preset com amostra e lucro na procura e na validação.")
        portfolio = step["portfolio"]
        if portfolio["members"]:
            holdout = portfolio["measures"]["holdout"]
            names = " + ".join(f"{self._robot(item)} {item['timeframe']}" for item in portfolio["members"])
            label = "parcial" if portfolio["status"] == "carteira_parcial" else portfolio["status"].replace("_", " ")
            lines.append(f"Carteira de campeões ({label}): {names} — reserva {_money(holdout['net'])} em "
                         f"{holdout['n']} trades.")
            tester = portfolio.get("tester")
            if isinstance(tester, dict):
                lines.append(f"Passe nativo no Strategy Tester: {tester['status']}" +
                             (f", {_money(tester['net'])} na janela comum." if tester.get("net") is not None else "."))
        else:
            lines.append("Carteira de campeões: precisa de dois robôs validados.")
        if step["partial"]:
            lines.append("Resultado parcial: o teste amplo ainda não terminou.")
        widgets["text"].configure(text="\n".join(lines))
        self._button(widgets, "Mapa de calor", lambda: self.open_results(heatmap=True), accent=True)
        self._button(widgets, "Resultados e presets", lambda: self.open_results(heatmap=False))

    def _render_decision(self, step, widgets, _offline):
        preset = step.get("preset")
        if not preset:
            widgets["text"].configure(text="Disponível quando houver um preset validado e positivo na reserva.")
            return
        widgets["text"].configure(text=f"Rodar {self._robot(preset)} em {self.symbol} {preset['timeframe']} com "
                                       f"{preset['preset']}, ou a carteira de campeões. A execução abre no robô, "
                                       "com as confirmações de sempre.")
        self._button(widgets, "Usar o preset do ativo", lambda: self.use_preset(preset), accent=True)
        reason = (None if step.get("portfolio_ready") else
                  "A carteira de campeões ainda precisa do passe nativo de carteira no Strategy Tester e da "
                  "cobertura completa do teste amplo.")
        self._button(widgets, "Usar a carteira de campeões", self.open_portfolio, enabled=step.get("portfolio_ready"),
                     reason=reason)

    def _robot(self, item):
        robots = getattr(getattr(self.ui, "robots_panel", None), "robots", ())
        return next((robot.name for robot in robots if robot.key == item["robot"]), item["robot"].split(":", 1)[-1])

    # --- ações: só navegam para os fluxos existentes --------------------------------------------------------------

    def extract(self):
        ui = self.ui
        ui.notebook.select(0)
        if self.symbol is None:
            return
        ui.select_symbols([self.symbol])
        ui.extract_historical_data()

    def prepare_test(self):
        panel = self.panel
        panel.checked = {self.symbol}
        panel._refresh_checks()
        panel.open_campaign()
        dialog = panel.campaign_scope
        if dialog is not None and dialog.window.winfo_exists() and hasattr(dialog, "operational_matrix"):
            dialog.operational_matrix.set(True)
            dialog._update()
            dialog._update()

    def open_test(self):
        from mt5_extracao.ui.campaign_matrix import CampaignMatrixWindow
        source = self.state["test"]["source"]
        CampaignMatrixWindow(self.panel, source[len(asset_journey.MATRIX):])

    def open_results(self, *, heatmap):
        source = (self.state or {}).get("results", {}).get("source") or (self.state or {}).get("test", {}).get("source")
        self.ui.laboratory_panel.open_campaign_presets(source, symbol=self.symbol, heatmap=heatmap)

    def use_preset(self, preset):
        panel = self.ui.robots_panel
        robot = next((item for item in panel.robots if item.key == preset["robot"]), None)
        if robot is None:
            self.hint.configure(text="O Expert do preset não está mais no catálogo de robôs.")
            return
        name = None if preset["preset"] == DEFAULT_PRESET else preset["preset"]
        if name is not None and name not in robot.presets:
            self.hint.configure(text=f"O preset \"{name}\" não está mais salvo neste Expert.")
            return
        panel.controls.chosen[robot.key] = (self.symbol, preset["timeframe"], name)
        self.ui.notebook.select(panel.frame)
        panel.render()
        panel.select(robot.key)

    def open_portfolio(self):
        decision = (self.state or {}).get("decision", {})
        if not decision.get("portfolio_ready"):
            return
        self.ui.laboratory_panel.open_champion_portfolio(decision["portfolio_source"], self.symbol)
