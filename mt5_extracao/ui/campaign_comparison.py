"""Aba "Comparativo" do dashboard: Expert padrão × preset otimizado × Ultra, patrimônio e participações."""
import tkinter as tk
from tkinter import ttk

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


class ComparisonView:
    def __init__(self, parent, ui, names):
        self.ui, self.names = ui, names
        self.group, self.selected, self.robot_keys = None, "optimized", {}
        self.frame = ttk.Frame(parent, padding=8)
        top = ttk.Frame(self.frame)
        top.pack(fill=tk.X)
        ttk.Label(top, text="Expert").pack(side=tk.LEFT, padx=(0, 6))
        self.robot = ttk.Combobox(top, state="readonly", width=24)
        self.robot.pack(side=tk.LEFT)
        self.robot.bind("<<ComboboxSelected>>", lambda event: self._render())
        self.note = ttk.Label(top, style="Muted.TLabel")
        self.note.pack(side=tk.LEFT, padx=(12, 0))
        cards = ttk.Frame(self.frame)
        cards.pack(fill=tk.X, pady=(8, 8))
        self.cards = {}
        for column, key in enumerate(comparison.SERIES):
            cards.columnconfigure(column, weight=1, uniform="series")
            box = ttk.Frame(cards, style="Card.TFrame", padding=10)
            box.grid(row=0, column=column, sticky="nsew", padx=(0 if column == 0 else 8, 0))
            title = ttk.Label(box, text=comparison.LABELS[key], style="Heading.TLabel")
            title.pack(anchor="w")
            value = ttk.Label(box, style="Value.TLabel")
            value.pack(anchor="w", pady=(4, 0))
            detail = ttk.Label(box, style="Muted.TLabel", justify=tk.LEFT)
            detail.pack(anchor="w", fill=tk.X)
            box.bind("<Configure>", lambda event, label=detail: label.configure(wraplength=max(120, event.width - 24)))
            for widget in (box, title, value, detail):
                widget.bind("<Button-1>", lambda event, series=key: self.select(series))
            self.cards[key] = dict(box=box, value=value, detail=detail)
        controls = ttk.Frame(self.frame)
        controls.pack(fill=tk.X)
        ttk.Label(controls, text="Participação no crescimento:").pack(side=tk.LEFT, padx=(0, 6))
        self.mode = tk.StringVar(value=NONE)
        for key, label in MODES:
            ttk.Radiobutton(controls, text=label, value=key, variable=self.mode,
                            command=self._render).pack(side=tk.LEFT, padx=(0, 10))
        # A abertura qualitativa é reservada embaixo; o gráfico ocupa o espaço que sobra.
        bottom = ttk.Frame(self.frame)
        bottom.pack(side=tk.BOTTOM, fill=tk.X)
        self.highlight = ttk.Label(bottom, justify=tk.LEFT)
        self.highlight.pack(fill=tk.X, pady=(2, 4))
        self.frame.bind("<Configure>", lambda event: self.highlight.configure(wraplength=max(300, event.width - 20)))
        self.table_title = ttk.Label(bottom, style="Muted.TLabel")
        self.table_title.pack(anchor="w")
        frame, self.table = scrolled_tree(bottom, ("Categoria", "Trades", "Acerto", "Resultado", "Fator de lucro",
                                                   "Peso no resultado", "Reserva"),
                                          (260, 70, 70, 110, 100, 130, 100), height=3)
        frame.pack(fill=tk.X)
        holder = ttk.Frame(self.frame, style="Surface.TFrame")
        holder.pack(fill=tk.BOTH, expand=True, pady=(6, 4))
        self.chart = Chart(holder, ui.theme, height=2.4)
        self.chart.widget.pack(fill=tk.BOTH, expand=True)
        self.set_group(None)

    # --- dados ------------------------------------------------------------------------------------------------------

    def set_group(self, group):
        self.group = group
        data = (group or {}).get("comparison")
        if not data:
            self.robot.configure(values=[])
            self.robot.set("")
            self.note.configure(text="O comparativo aparece quando a campanha tiver testes concluídos.")
            for card in self.cards.values():
                card["value"].configure(text="—")
                card["detail"].configure(text="")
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
        return comparison.rows(data, series, self.robot_keys.get(self.robot.get()))

    def select(self, series):
        self.selected = series
        self._render()

    # --- desenho ----------------------------------------------------------------------------------------------------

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
            if not trades:
                card["value"].configure(text="—")
                card["detail"].configure(text=choice.get("reason") or "Sem operações conciliadas.")
                continue
            stats = comparison.summary(trades, capital)
            pf = "—" if stats["profit_factor"] is None else fmt_num(stats["profit_factor"])
            lines = [f"Fator de lucro {pf} · queda {_pct(stats['max_drawdown_pct'])} · {fmt_int(stats['n'])} trades",
                     f"Reserva {_signed(stats['holdout_net'])} em {stats['holdout_n']} trades"]
            if key == "optimized" and choice.get("optimized") and choice.get("optimized") == choice.get("default"):
                lines.append("O preset otimizado deste Expert é o próprio padrão.")
            if key == "ultra":
                state = "parcial" if data["ultra"]["status"] == "carteira_parcial" else str(data["ultra"]["status"])
                tester = str(data["ultra"]["tester"] or "pendente")
                tester = "passe nativo no Tester pendente" if tester.startswith("pendente") else f"Tester: {tester}"
                lines.append(f"Carteira {state.replace('_', ' ')} · {tester}")
            card["value"].configure(text=_signed(stats["net"]))
            card["detail"].configure(text="\n".join(lines))
        mode = self.mode.get()
        trades = series[self.selected]
        self.note.configure(text=f"Clique num cartão para ver a curva · {comparison.LABELS[self.selected]}")
        self._draw(series, trades, capital, mode)
        self._fill_table(trades, mode)

    def _draw(self, series, trades, capital, mode):
        chart, c = self.chart, self.ui.theme.colors
        if not trades:
            chart.message("A série escolhida não tem operações conciliadas.")
            return
        chart.clear()
        ax = chart.figure.add_subplot(111)
        palette = list(c["series"]) + [c["ink2"], c["warn"], c["good"], c["muted"]]
        if mode == NONE:
            style_axis(ax, self.ui.theme, "Crescimento do patrimônio", grid_axis="y")
            for index, key in enumerate(comparison.SERIES):
                curve = comparison.equity(series[key], capital)["equity"]
                if not curve:
                    continue
                times, values = zip(*curve)
                chosen = key == self.selected
                ax.plot(pd.to_datetime(list(times)), values, color=palette[index], linewidth=2.2 if chosen else 1.1,
                        alpha=1.0 if chosen else 0.55, label=plain(f"{comparison.LABELS[key]} ({money(values[-1])})"))
            ax.axhline(capital, color=c["axis"], linewidth=0.8)
            ax.set_ylabel("Patrimônio", color=c["muted"], fontsize=TYPOGRAPHY["chart_label"])
        else:
            curves = comparison.equity(trades, capital, by=mode)
            style_axis(ax, self.ui.theme, f"Participação por {comparison.DIMENSIONS[mode].lower()} no crescimento",
                       grid_axis="y")
            times, values = zip(*curves["equity"])
            ax.plot(pd.to_datetime(list(times)), [value - capital for value in values], color=c["ink"], linewidth=2.2,
                    label=plain(f"Total ({money(values[-1] - capital)})"))
            ordered = sorted(curves["parts"].items(), key=lambda item: -item[1][-1][1])
            for index, (label, points) in enumerate(ordered[:8]):
                when, amount = zip(*points)
                name = self._name(label) if mode == "robot" else label
                ax.plot(pd.to_datetime(list(when)), amount, color=palette[index % len(palette)], linewidth=1.3,
                        label=plain(f"{name} ({money(amount[-1])})"))
            ax.axhline(0, color=c["axis"], linewidth=0.8)
            ax.set_ylabel("Resultado", color=c["muted"], fontsize=TYPOGRAPHY["chart_label"])
        legend = ax.legend(fontsize=TYPOGRAPHY["chart_tick"], frameon=False, loc="upper left",
                           bbox_to_anchor=(1.01, 1.0), borderaxespad=0)
        for text in legend.get_texts():
            text.set_color(c["ink2"])
        chart.figure.autofmt_xdate()
        chart.draw()

    def _fill_table(self, trades, mode):
        dimension = "entry" if mode == NONE else mode
        self.table.delete(*self.table.get_children())
        self.table_title.configure(text=f"Abertura qualitativa por {comparison.DIMENSIONS[dimension].lower()} · "
                                        f"{comparison.LABELS[self.selected]}")
        rows = comparison.breakdown(trades, dimension)
        gross = sum(abs(item["net"]) for item in rows) or 1.0
        for item in rows:
            pf = "—" if item["profit_factor"] is None else fmt_num(item["profit_factor"])
            label = self._name(item["label"]) if dimension == "robot" else item["label"]
            self.table.insert("", tk.END, values=(label, fmt_int(item["n"]), _pct(item["win_rate"]),
                                                  _signed(item["net"]), pf,
                                                  ("+" if item["net"] >= 0 else "−") + _pct(abs(item["net"]) / gross),
                                                  _signed(item["holdout"])))
        best = comparison.highlights(trades)
        parts = []
        if best["entry"]:
            parts.append(f"Entrada que mais contribuiu: {best['entry']['label']} ({_signed(best['entry']['net'])}, "
                         f"{fmt_int(best['entry']['n'])} trades).")
        if best["exit"]:
            parts.append(f"Saída de maior impacto: {best['exit']['label']} ({_signed(best['exit']['net'])}, "
                         f"{_pct(best['exit']['impact'])} do movimento bruto).")
        self.highlight.configure(text="  ".join(parts))
