"""Aba "Comparativo" do dashboard: Expert padrão × preset otimizado × Ultra, patrimônio e participações."""
import tkinter as tk
from tkinter import ttk

import matplotlib.dates as mdates
import pandas as pd

from mt5_extracao.laboratory import campaign_comparison as comparison
from mt5_extracao.ui.charts import Chart, money, plain, style_axis
from mt5_extracao.ui.theme import fmt_int, fmt_num, scrolled_tree
from mt5_extracao.ui.visual_tokens import TYPOGRAPHY

NONE = "equity"
MODES = ((NONE, "Só o patrimônio"), *comparison.DIMENSIONS.items())


def _pct(value):
    return "—" if value is None else fmt_num(value * 100, 1, "%")


def _signed(value):
    return ("+" if value > 0 else "") + fmt_num(value)


GROUPS = (("Por Expert", "Escolha o Expert", ("default", "optimized")),
          ("Carteira do ativo", "Todos os Experts na mesma conta", comparison.PORTFOLIOS))
PORTFOLIO_STATES = {"carteira_parcial": "Parcial", "carteira_confirmada_no_estudo": "Confirmada no estudo",
                    "carteira_reprovada": "Reprovada no estudo", "sem_carteira": "Sem carteira"}
# Estilo da curva de cada série no gráfico de patrimônio: a experimental fica tracejada.
DASHES = {"experimental": (0, (5, 3))}


class ComparisonView:
    def __init__(self, parent, ui, names):
        self.ui, self.names, self.profiles = ui, names, {}
        self.group, self.selected, self.robot_keys = None, "optimized", {}
        self.frame = ttk.Frame(parent, padding=8)
        groups = ttk.Frame(self.frame)
        groups.pack(fill=tk.X)
        self.cards = {}
        for index, (title, hint, keys) in enumerate(GROUPS):
            groups.columnconfigure(index, weight=1, uniform="group")
            block = ttk.Frame(groups)
            block.grid(row=0, column=index, sticky="nsew", padx=(0 if index == 0 else 12, 0))
            head = ttk.Frame(block)
            head.pack(fill=tk.X, pady=(0, 4))
            ttk.Label(head, text=title, font=ui.theme.font_section).pack(side=tk.LEFT)
            if index == 0:
                self.robot = ttk.Combobox(head, state="readonly", width=22)
                self.robot.pack(side=tk.LEFT, padx=(10, 0))
                self.robot.bind("<<ComboboxSelected>>", lambda event: self._render())
                self.note = ttk.Label(head, style="Page.Muted.TLabel")
                self.note.pack(side=tk.LEFT, padx=(10, 0))
            else:
                ttk.Label(head, text=hint, style="Page.Muted.TLabel").pack(side=tk.LEFT, padx=(10, 0))
            row = ttk.Frame(block)
            row.pack(fill=tk.BOTH, expand=True)
            for column, key in enumerate(keys):
                row.columnconfigure(column, weight=1, uniform="series")
                self.cards[key] = self._card(row, key, column)
        controls = ttk.Frame(self.frame)
        controls.pack(fill=tk.X, pady=(8, 0))
        ttk.Label(controls, text="Participação no crescimento:").pack(side=tk.LEFT, padx=(0, 6))
        self.mode = tk.StringVar(value=NONE)
        for key, label in MODES:
            ttk.Radiobutton(controls, text=label, value=key, variable=self.mode,
                            command=self._render).pack(side=tk.LEFT, padx=(0, 10))
        # Gráfico em cima e abertura qualitativa embaixo, com divisória arrastável entre os dois.
        panes = ttk.Panedwindow(self.frame, orient=tk.VERTICAL)
        panes.pack(fill=tk.BOTH, expand=True, pady=(4, 0))
        holder = ttk.Frame(panes, style="Surface.TFrame")
        bottom = ttk.Frame(panes)
        panes.add(holder, weight=3)
        panes.add(bottom, weight=2)
        # A divisória dá 55% ao gráfico; nos modos de entrada e saída a tabela do pilar ganha espaço (45%).
        # Depois que a pessoa arrasta a divisória, a posição dela é mantida.
        self.panes, self.dragged = panes, False
        panes.bind("<ButtonRelease-1>", lambda event: setattr(self, "dragged", True), add="+")
        panes.bind("<Configure>", lambda event: self._split(), add="+")
        self.highlight = ttk.Label(bottom, justify=tk.LEFT)
        self.highlight.pack(fill=tk.X, pady=(2, 4))
        self.frame.bind("<Configure>", lambda event: self.highlight.configure(wraplength=max(300, event.width - 20)))
        self.table_title = ttk.Label(bottom, style="Page.Muted.TLabel")
        self.table_title.pack(anchor="w")
        frame, self.table = scrolled_tree(bottom, ("Categoria", "Trades", "Acerto", "Resultado", "Fator de lucro",
                                                   "Peso no resultado", "Reserva", "Situação"),
                                          (275, 55, 60, 100, 95, 125, 95, 280), height=3)
        # Item do pilar sem operação registrada: aparece, mas em tom apagado.
        self.table.tag_configure("empty", foreground=ui.theme.colors["muted"])
        frame.pack(fill=tk.BOTH, expand=True)
        self.chart = Chart(holder, ui.theme, height=1.8)
        self.chart.widget.pack(fill=tk.BOTH, expand=True)
        self.set_group(None)

    def _card(self, parent, key, column):
        box = ttk.Frame(parent, style="Card.TFrame", padding=10)
        box.grid(row=0, column=column, sticky="nsew", padx=(0 if column == 0 else 8, 0))
        head = ttk.Frame(box, style="Surface.TFrame")
        head.pack(fill=tk.X)
        title = ttk.Label(head, text=comparison.LABELS[key], style="Heading.TLabel")
        title.pack(side=tk.LEFT)
        # Em cartão largo a etiqueta fica ao lado do título; em cartão estreito desce para a linha de baixo.
        tag = ttk.Label(box, style="Neutral.Status.TLabel")
        tag.pack(in_=head, side=tk.RIGHT)
        narrow = [False]
        # Largura pedida fixa: assim a quebra de linha não altera a largura da grade (evita laço de geometria).
        concept = ttk.Label(box, text=comparison.CONCEPTS[key], style="Muted.TLabel", justify=tk.LEFT, width=20)
        concept.pack(anchor="w", fill=tk.X)
        value = ttk.Label(box, style="Value.TLabel")
        value.pack(anchor="w", pady=(4, 0))
        detail = ttk.Label(box, style="Muted.TLabel", justify=tk.LEFT, width=20)
        detail.pack(anchor="w", fill=tk.X)

        def wrap(event):
            if narrow[0] != (event.width < (300 if narrow[0] else 290)):
                narrow[0] = not narrow[0]
                tag.pack_forget()
                if narrow[0]:
                    tag.pack(in_=box, after=head, anchor="w")
                else:
                    tag.pack(in_=head, side=tk.RIGHT)
            size = max(120, event.width - 24)
            for label in (concept, detail):
                if abs(int(str(label.cget("wraplength") or 0)) - size) > 2:
                    label.configure(wraplength=size)
        box.bind("<Configure>", wrap)
        for widget in (box, head, title, tag, concept, value, detail):
            widget.bind("<Button-1>", lambda event, series=key: self.select(series))
        return dict(box=box, tag=tag, value=value, detail=detail)

    # --- dados ------------------------------------------------------------------------------------------------------

    def set_group(self, group):
        self.group = group
        data = (group or {}).get("comparison")
        if not data:
            self.robot.configure(values=[])
            self.robot.set("")
            self.note.configure(text="Aguardando testes concluídos.")
            for card in self.cards.values():
                card["value"].configure(text="—")
                card["detail"].configure(text="")
                card["tag"].configure(text="", style="Neutral.Status.TLabel")
            self.chart.message("Sem testes conciliados neste grupo.")
            self.table.delete(*self.table.get_children())
            self.highlight.configure(text="")
            return
        self.robot_keys = {self._name(key): key for key in data["robots"]}
        self.robot.configure(values=list(self.robot_keys))
        self.robot.set(self._name(data["default_robot"]) if data["default_robot"] else next(iter(self.robot_keys), ""))
        self._render()

    def _name(self, key):
        return self.names.get(key, key.split(":", 1)[-1])

    def _rows(self, series):
        data = self.group["comparison"]
        rows = comparison.rows(data, series, self.robot_keys.get(self.robot.get()))
        if series in comparison.PORTFOLIOS:
            # Na carteira o mesmo método pode vir de Experts diferentes: o nome do Expert separa as linhas.
            for row in rows:
                row["method"] = f"{self._name(row['robot'])} · {row['method']}"
        return rows

    def select(self, series):
        self.selected = series
        self._render()

    # --- desenho ----------------------------------------------------------------------------------------------------

    def _tag(self, key, data, choice, trades):
        if key == "default":
            return "Referência", "Neutral"
        if key == "optimized":
            return ("Com amostra", "Success") if choice.get("optimized") else ("Sem preset", "Neutral")
        book = data.get(key) or {}
        if key == "experimental":
            return ("Maior risco", "Warning") if book.get("status") == "experimental" else ("Igual ao Ultra", "Neutral")
        state = PORTFOLIO_STATES.get(book.get("status"), "Sem carteira")
        return state, {"Confirmada no estudo": "Success", "Reprovada no estudo": "Error", "Parcial": "Info"}.get(
            state, "Neutral")

    def _notes(self, key, data, choice):
        if key == "optimized" and choice.get("optimized") and choice.get("optimized") == choice.get("default"):
            return ["Igual ao padrão neste Expert."]
        if key == "ultra":
            tester = str(data["ultra"].get("tester") or "pendente")
            return ["Tester nativo pendente." if tester.startswith("pendente") else f"Tester: {tester}"]
        if key == "experimental":
            book = data.get("experimental") or {}
            names = [self._name(robot) for robot in book.get("undersampled", [])]
            if not names:
                return ["Todos os Experts com preset têm amostra mínima."]
            return [f"Sem amostra: {', '.join(names)}."]
        return []

    def _render(self):
        if not self.group or not self.group.get("comparison"):
            return
        data, capital = self.group["comparison"], self.group["initial_equity"]
        robot = self.robot_keys.get(self.robot.get())
        choice = data["robots"].get(robot, {})
        series = {key: self._rows(key) for key in comparison.SERIES}
        for key, trades in series.items():
            card = self.cards[key]
            card["box"].configure(style="Selected.Card.TFrame" if key == self.selected else "Card.TFrame")
            text, tone = self._tag(key, data, choice, trades)
            card["tag"].configure(text=text, style=f"{tone}.Status.TLabel")
            if not trades:
                card["value"].configure(text="—")
                card["detail"].configure(text=(choice.get("reason") if key == "optimized" else None)
                                         or "Sem operações conciliadas.")
                continue
            stats = comparison.summary(trades, capital)
            pf = "—" if stats["profit_factor"] is None else fmt_num(stats["profit_factor"])
            lines = [f"{fmt_int(stats['n'])} trades · acerto {_pct(stats['win_rate'])} · FL {pf}",
                     f"Queda {_pct(stats['max_drawdown_pct'])} · reserva {_signed(stats['holdout_net'])} "
                     f"({stats['holdout_n']})",
                     *self._notes(key, data, choice)]
            card["value"].configure(text=_signed(stats["net"]))
            card["detail"].configure(text="\n".join(lines))
        mode = self.mode.get()
        trades = series[self.selected]
        self.note.configure(text="Clique num cartão para ver a curva")
        self._draw(series, trades, capital, mode)
        self._fill_table(trades, mode)
        self._split()

    def _draw(self, series, trades, capital, mode):
        chart, c = self.chart, self.ui.theme.colors
        if not trades:
            chart.message("A série escolhida não tem operações conciliadas.")
            return
        chart.clear()
        ax = chart.figure.add_subplot(111)
        palette = list(c["series"]) + [c["ink2"], c["warn"], c["good"], c["muted"]]
        if mode == NONE:
            style_axis(ax, self.ui.theme, None, grid_axis="y")
            for index, key in enumerate(comparison.SERIES):
                curve = comparison.equity(series[key], capital)["equity"]
                if not curve:
                    continue
                times, values = zip(*curve)
                chosen = key == self.selected
                ax.plot(pd.to_datetime(list(times)), values, color=palette[index], linewidth=2.2 if chosen else 1.1,
                        alpha=1.0 if chosen else 0.55, linestyle=DASHES.get(key, "-"),
                        label=plain(f"{comparison.LABELS[key]} ({money(values[-1])})"))
            ax.axhline(capital, color=c["axis"], linewidth=0.8)
            ax.set_ylabel("Patrimônio", color=c["muted"], fontsize=TYPOGRAPHY["chart_label"])
        else:
            curves = comparison.equity(trades, capital, by=mode)
            style_axis(ax, self.ui.theme, None, grid_axis="y")
            times, values = zip(*curves["equity"])
            ax.plot(pd.to_datetime(list(times)), [value - capital for value in values], color=c["ink"], linewidth=2.2,
                    label=plain(f"Total ({money(values[-1] - capital)})"))
            ordered = sorted(curves["parts"].items(), key=lambda item: -item[1][-1][1])
            for index, (label, points) in enumerate(ordered[:7]):
                when, amount = zip(*points)
                name = self._name(label) if mode == "robot" else label
                ax.plot(pd.to_datetime(list(when)), amount, color=palette[index % len(palette)], linewidth=1.3,
                        label=plain(f"{name} ({money(amount[-1])})"))
            ax.axhline(0, color=c["axis"], linewidth=0.8)
            ax.set_ylabel("Resultado", color=c["muted"], fontsize=TYPOGRAPHY["chart_label"])
        # A legenda fica numa faixa acima do gráfico e faz as vezes de título: não cobre as curvas.
        handles = len(ax.get_lines()) - 1  # a linha de referência não entra na legenda
        legend = ax.legend(fontsize=TYPOGRAPHY["chart_tick"], frameon=False, loc="lower left",
                           bbox_to_anchor=(0, 1.0), ncol=min(4, max(1, handles)), borderaxespad=0.2,
                           handlelength=1.4, columnspacing=1.2)
        for text in legend.get_texts():
            text.set_color(c["ink2"])
        locator = mdates.AutoDateLocator(maxticks=8)
        ax.xaxis.set_major_locator(locator)
        ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(
            locator, formats=["%Y", "%m/%Y", "%d/%m", "%H:%M", "%H:%M", "%S"],
            zero_formats=["", "%Y", "%m/%Y", "%d/%m", "%H:%M", "%H:%M"], offset_formats=[""] * 6))
        chart.draw()

    def _split(self):
        height = self.panes.winfo_height()
        target = int(height * (.45 if self.mode.get() in comparison.PILLAR else .55))
        if not self.dragged and height > 40 and abs(self.panes.sashpos(0) - target) > 4:
            self.panes.sashpos(0, target)

    def _setups(self, trades):
        """Situação do pilar operacional em cada preset da série, lida do perfil do Expert e dos parâmetros."""
        from mt5_extracao.robots import operational_methods

        robots = {getattr(item, "key", None): item for item in
                  getattr(getattr(self.ui, "robots_panel", None), "robots", None) or ()}
        options = {item["run_id"]: item for item in self.group.get("candidates", ())}
        result = {}
        for run_id in {row["run_id"] for row in trades}:
            item, robot = options.get(run_id), robots.get(options.get(run_id, {}).get("robot"))
            if item is None or not hasattr(robot, "inputs"):
                continue  # sem o Expert instalado, a situação fica "Sem registro"
            if robot.key not in self.profiles:
                self.profiles[robot.key] = operational_methods.profile(robot)
            result[run_id] = comparison.setup(self.profiles[robot.key], item["parameters"])
        return result

    def _fill_table(self, trades, mode):
        dimension = "entry" if mode == NONE else mode
        self.table.delete(*self.table.get_children())
        title = f"Abertura qualitativa por {comparison.DIMENSIONS[dimension].lower()} · {comparison.LABELS[self.selected]}"
        if dimension in comparison.PILLAR:
            rows = comparison.pillar(trades, dimension, self._setups(trades))
            seen = comparison.evidence(trades)
            fields = (("order", "ordem"), ("gradient", "gradiente"), ("trailing", "trailing")) if dimension == "entry" \
                else (("reason", "motivo"), ("trailing", "trailing"))
            title += " · registro por operação: " + ", ".join(f"{name} {_pct(seen[key])}" for key, name in fields)
        else:
            rows = comparison.breakdown(trades, dimension)
        self.table_title.configure(text=title)
        gross = sum(abs(item["net"]) for item in rows) or 1.0
        loose = set((self.group["comparison"].get("experimental") or {}).get("undersampled", []))
        for item in rows:
            label = self._name(item["label"]) if dimension == "robot" else item["label"]
            state = item.get("state", "")
            if dimension == "robot" and self.selected in comparison.PORTFOLIOS:
                state = "Sem amostra mínima" if item["label"] in loose else "Com amostra mínima"
            if item.get("empty"):
                self.table.insert("", tk.END, tags=("empty",), values=(label, "0", "—", "—", "—", "—", "—", state))
                continue
            pf = "—" if item["profit_factor"] is None else fmt_num(item["profit_factor"])
            self.table.insert("", tk.END, values=(label, fmt_int(item["n"]), _pct(item["win_rate"]),
                                                  _signed(item["net"]), pf,
                                                  ("+" if item["net"] >= 0 else "−") + _pct(abs(item["net"]) / gross),
                                                  _signed(item["holdout"]), state))
        best = comparison.highlights(trades)
        parts = []
        if best["entry"]:
            parts.append(f"Entrada que mais contribuiu: {best['entry']['label']} ({_signed(best['entry']['net'])}, "
                         f"{fmt_int(best['entry']['n'])} trades).")
        if best["exit"]:
            parts.append(f"Saída de maior impacto: {best['exit']['label']} ({_signed(best['exit']['net'])}, "
                         f"{_pct(best['exit']['impact'])} do movimento bruto).")
        self.highlight.configure(text="  ".join(parts))
